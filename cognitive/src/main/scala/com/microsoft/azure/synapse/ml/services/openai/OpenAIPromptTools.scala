// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.io.http.ErrorUtils
import org.apache.spark.ml.param.Param
import org.apache.spark.sql.api.java.UDF4
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.{Column, DataFrame, Encoders, Row, functions => F}
import org.apache.spark.sql.types.{ArrayType, DataType, StringType, StructField, StructType}
import spray.json.{JsObject, JsString}

import scala.util.{Failure, Success, Try}

private[openai] case class OpenAIChatCustomCall(name: String, input: String)

private[openai] case class OpenAIPromptChatToolCall(
    id: String,
    `type`: String,
    function: Option[OpenAIChatFunctionCall],
    custom: Option[OpenAIChatCustomCall])

/** A rebuilt Chat Completions message: prompt history, the assistant's tool calls, or a tool result. */
private[openai] case class OpenAIPromptChatMessage(
    role: String,
    content: Seq[Map[String, String]],
    name: Option[String] = None,
    tool_calls: Option[Seq[OpenAIPromptChatToolCall]] = None,
    tool_call_id: Option[String] = None)

/** One OpenAIPrompt pass: the first turn, or a continuation pass that sends tool results. */
private[openai] final class PromptToolTurn(
    val input: DataFrame,
    prepareMessages: DataFrame => DataFrame,
    restore: DataFrame => DataFrame) {
  def messages(df: DataFrame): DataFrame = prepareMessages(df)

  def finish(result: DataFrame): DataFrame = restore(result)
}

/** Tool calling for OpenAIPrompt: tools on the first pass, then the same stage with toolResultsCol answers. */
trait HasOpenAIPromptToolOutput extends HasOpenAIToolParams with HasOpenAIToolCallOutput {
  this: OpenAIPrompt =>

  val toolResultsCol: Param[String] = new Param[String](
    this,
    "toolResultsCol",
    "Column of tool results that continues the turn: an array of structs with call_id and output. " +
      "Outputs may be strings, structs, maps, arrays or other values; non-strings are sent as JSON. " +
      "An optional status field is forwarded and other fields are ignored. Rows without results send no " +
      "request and keep their existing output values. With apiType='responses', also set " +
      "previousResponseIdCol; with 'chat_completions', the stage rebuilds only the latest tool round from " +
      "the prompt and toolCallsCol.")

  def getToolResultsCol: String = $(toolResultsCol)

  def setToolResultsCol(value: String): this.type = set(toolResultsCol, value)

  /** Prompt params that the unified AIPrompt request adapter does not translate. */
  private[services] def promptToolParams: Seq[Param[_]] = toolParams ++ Seq(toolCallsCol, toolResultsCol)

  /** Tool columns that must not collide with this stage's other columns; empty without tool calling. */
  private[openai] def promptToolColumns: Seq[(String, String)] = {
    val toolColumns = toolCallsOutput.map("toolCallsCol" -> _).toSeq ++ get(toolResultsCol).map("toolResultsCol" -> _)
    if (toolColumns.isEmpty) {
      toolColumns
    } else {
      toolColumns ++ get(usageCol).map("usageCol" -> _) ++
        (if (storesResponses) Seq("responseIdCol" -> getResponseIdCol) else Seq.empty)
    }
  }

  override protected def toolCallsExpr(outputCol: String): Column =
    if (getApiType == "responses") OpenAIToolColumns.responsesToolCalls(outputCol)
    else OpenAIToolColumns.chatToolCalls(outputCol)

  /** Responses tool calls continue stored responses, so storing is the default when tools are set. */
  private[openai] def effectiveStore: Option[Either[Boolean, String]] =
    get(store).orElse(if (toolsConfigured && getApiType == "responses") Some(Left(true)) else getDefault(store))

  private[openai] def storesResponses: Boolean = effectiveStore.exists {
    case Left(value) => value
    case Right(_) => true
  }

  private[openai] def configureToolService(service: OpenAIServicesBase): Unit =
    if (!isSet(store) && toolsConfigured && service.isInstanceOf[OpenAIResponses]) {
      service.set(service.getParam(store.name), Left(true))
    }

  private def isContinuation: Boolean = isSet(toolResultsCol)

  private[openai] def validatePromptToolSetup(schema: StructType, apiType: String): Unit = {
    if (hasAIFoundryModel && promptToolParams.exists(param => isSet(param))) {
      throw new IllegalArgumentException(
        "OpenAIPrompt tool calling is not supported for AI Foundry chat endpoints. " +
          "Use an OpenAI chat_completions or responses endpoint.")
    }
    if (apiType != "responses" && isSet(maxToolCalls)) {
      throw new IllegalArgumentException(
        s"""${maxToolCalls.name} requires apiType='responses'. Use .setApiType("responses")""")
    }
    validateToolSetup()
    validateToolColumnTypes(schema)
    if (isContinuation) validateContinuation(schema, apiType)
  }

  private def validateContinuation(schema: StructType, apiType: String): Unit = {
    require(toolsConfigured, "toolResultsCol needs the tools from the first pass; tools are not remembered " +
      "between requests")
    OpenAIToolColumns.toolResultsElement(toolResultsCol.name, columnType(schema, getToolResultsCol))
    if (apiType == "responses") {
      require(get(previousResponseId).orElse(getDefault(previousResponseId)).isDefined,
        "toolResultsCol with apiType='responses' continues a stored response: set previousResponseIdCol, " +
          "usually to responseIdCol")
      require(!get(store).contains(Left(false)),
        "toolResultsCol with apiType='responses' continues stored responses; do not set store=False")
    } else {
      require(OpenAIColumnUtils.hasColumn(schema, getToolCallsCol),
        s"toolResultsCol with apiType='chat_completions' rebuilds the conversation from toolCallsCol " +
          s"'$getToolCallsCol', which is not in the input DataFrame")
      OpenAIToolColumns.toolCallsElement(toolCallsCol.name, columnType(schema, getToolCallsCol))
    }
  }

  private def columnType(schema: StructType, column: String): DataType =
    OpenAIColumnUtils.findField(schema, column).map(_.dataType).getOrElse(
      throw new IllegalArgumentException(s"Column '$column' was not found in the input DataFrame"))

  /** Message type of this pass; a Chat continuation adds assistant tool calls and tool results. */
  private[openai] def toolTurnMessagesType(promptMessagesType: DataType): DataType =
    if (isContinuation && getApiType != "responses") {
      ArrayType(Encoders.product[OpenAIPromptChatMessage].schema, containsNull = true)
    } else {
      promptMessagesType
    }

  /** Columns this stage writes; a continuation pass updates them in place. */
  private def promptOutputColumns: Seq[String] =
    Seq(getOutputCol, getErrorCol) ++ toolCallsOutput ++ get(usageCol) ++
      (if (storesResponses) Seq(getResponseIdCol) else Seq.empty)

  /** Output column order: tool calls follow the answer, and the error column comes last. */
  private[openai] def promptColumnOrder(names: Seq[String]): Seq[String] = {
    val withoutError = names.filter(_ != getErrorCol)
    val ordered = toolCallsOutput.filter(withoutError.contains).map { calls =>
      val others = withoutError.filter(_ != calls)
      val position = others.indexOf(getOutputCol) + 1
      (others.take(position) :+ calls) ++ others.drop(position)
    }.getOrElse(withoutError)
    ordered ++ names.filter(_ == getErrorCol)
  }

  private[openai] def toolTurn(df: DataFrame): PromptToolTurn = {
    if (!isContinuation) {
      new PromptToolTurn(df, identity, identity)
    } else {
      val resultsCol = F.col(OpenAIColumnUtils.resolvedColumnName(df, getToolResultsCol))
      val element = OpenAIToolColumns.toolResultsElement(toolResultsCol.name, columnType(df.schema, getToolResultsCol))
      // The flag and copies below must also avoid the messages column, which is written after they are named.
      val taken = df.columns.toSet ++ promptOutputColumns + getMessagesCol
      val flag = OpenAIColumnUtils.findUnusedColumnName(s"${uid}_hasToolResults")(taken)
      // Existing output values are restored on rows without tool results, each from its own copy.
      val saved = promptOutputColumns.flatMap(name => OpenAIColumnUtils.findField(df.schema, name))
        .foldLeft(Vector.empty[(StructField, String)]) { (copies, field) =>
          val copy = OpenAIColumnUtils.findUnusedColumnName(s"${uid}_previous_${field.name}")(
            taken + flag ++ copies.map(_._2))
          copies :+ (field -> copy)
        }
      val prepared = saved.foldLeft(df.withColumn(flag, OpenAIToolColumns.hasToolResults(resultsCol))) {
        case (frame, (field, copy)) => frame.withColumn(copy, F.col(field.name))
      }
      val withoutErrors = OpenAIColumnUtils.findField(prepared.schema, getErrorCol).map { field =>
        prepared.withColumn(field.name, F.lit(null).cast(ErrorUtils.ErrorSchema)) //scalastyle:ignore null
      }.getOrElse(prepared)
      val results = OpenAIToolColumns.normalizedToolResults(resultsCol, element)
      new PromptToolTurn(withoutErrors, continuationMessages(_, results, flag), restoreOutputs(_, flag, saved))
    }
  }

  private def continuationMessages(df: DataFrame, results: Column, flag: String): DataFrame =
    if (getApiType == "responses") {
      // Only the tool results are sent; previous_response_id carries the conversation.
      df.withColumn(getMessagesCol, F.typedLit(Seq.empty[OpenAICompositeMessage]))
        .withColumn(getErrorCol, F.lit(null).cast(ErrorUtils.ErrorSchema)) //scalastyle:ignore null
    } else {
      val built = OpenAIColumnUtils.findUnusedColumnName(s"${uid}_toolTurn")(df.columns.toSet)
      val calls = F.col(OpenAIColumnUtils.resolvedColumnName(df, getToolCallsCol))
      val toolsJson = get(tools).map {
        case Left(json) => F.lit(json)
        case Right(column) => F.col(column)
      }.getOrElse(F.lit(null).cast(StringType)) //scalastyle:ignore null
      val chatTurn = OpenAIPromptTools.ChatTurnUdf
      val turnError = F.col(built).getField("_2")
      val error = F.when(turnError.isNotNull, F.struct(turnError.as("response"),
        F.lit(null).cast(ErrorUtils.ErrorSchema("status").dataType).as("status"))) //scalastyle:ignore null
      df.withColumn(built, F.when(F.col(flag), chatTurn(F.col(getMessagesCol), calls, results, toolsJson)))
        .withColumn(getMessagesCol, F.col(built).getField("_1"))
        .withColumn(getErrorCol, F.coalesce(F.col(getErrorCol), error))
        .drop(built)
    }

  private def restoreOutputs(result: DataFrame, flag: String, saved: Seq[(StructField, String)]): DataFrame = {
    val restored = saved.foldLeft(result) { case (frame, (field, copy)) =>
      // The stage writes its configured name, which may differ in case from the input's spelling.
      val current = OpenAIColumnUtils.findField(frame.schema, field.name).getOrElse(frame.schema(field.name))
      require(DataType.equalsStructurally(current.dataType, field.dataType, ignoreNullability = true),
        s"Column '${field.name}' already exists with type ${field.dataType.simpleString}; a toolResultsCol pass " +
          "keeps existing values for rows without results, so it must match the output type " +
          current.dataType.simpleString)
      frame.withColumn(current.name, F.when(F.col(flag), F.col(current.name)).otherwise(F.col(copy)))
    }
    restored.drop(flag +: saved.map(_._2): _*)
  }
}

private[openai] object OpenAIPromptTools {
  private def callId(call: Row): String = Option(call.getAs[String]("call_id")).map(_.trim).getOrElse("")

  /** Names of custom (free-form) tools, in either the Responses or the Chat Completions tool shape. */
  private def customToolNames(toolsJson: String): Set[String] =
    Option(toolsJson).map(_.trim).filter(_.nonEmpty).toSeq
      .flatMap(json => OpenAIToolUtils.parseTools(json).elements)
      .collect { case tool: JsObject if tool.fields.get("type").contains(JsString(OpenAIToolColumns.CustomType)) =>
        tool.fields.get("custom").collect { case custom: JsObject => custom }.getOrElse(tool).fields.get("name")
      }
      .collect { case Some(JsString(name)) => name }
      .toSet

  private def chatToolCall(call: Row, customTools: Set[String]): OpenAIPromptChatToolCall = {
    val name = call.getAs[String]("name")
    val arguments = call.getAs[String]("arguments")
    if (customTools.contains(name)) {
      OpenAIPromptChatToolCall(callId(call), OpenAIToolColumns.CustomType, None,
        Some(OpenAIChatCustomCall(name, arguments)))
    } else {
      OpenAIPromptChatToolCall(callId(call), "function", Some(OpenAIChatFunctionCall(name, arguments)), None)
    }
  }

  /** [[chatTurn]] as a UDF.
    *
    * Uses the untyped Java UDF API: Spark 4.0 cannot build a typed-UDF input encoder for an
    * unbound Row nested inside an array, and fails with
    * `scala.MatchError: AgnosticEncoders$UnboundRowEncoder$`.
    */
  private[openai] lazy val ChatTurnUdf: UserDefinedFunction = {
    type RowSeq = scala.collection.Seq[Row]
    F.udf(new UDF4[RowSeq, RowSeq, RowSeq, String, (Seq[OpenAIPromptChatMessage], String)] {
      override def call(messages: RowSeq, toolCalls: RowSeq, toolResults: RowSeq,
                        toolsJson: String): (Seq[OpenAIPromptChatMessage], String) =
        chatTurn(immutableRows(messages), immutableRows(toolCalls), immutableRows(toolResults), toolsJson)
    }, Encoders.product[(Seq[OpenAIPromptChatMessage], String)].schema)
  }

  private[openai] def immutableRows(rows: scala.collection.Seq[Row]): Seq[Row] =
    Option(rows).map(_.toSeq).orNull //scalastyle:ignore null

  /** Rebuilt Chat messages for one row, or the row error; null messages mean no request. */
  def chatTurn(messages: Seq[Row], toolCalls: Seq[Row], toolResults: Seq[Row],
               toolsJson: String): (Seq[OpenAIPromptChatMessage], String) =
    if (messages == null) { //scalastyle:ignore null
      (null, null) //scalastyle:ignore null
    } else {
      Try(chatTurnMessages(messages, toolCalls, toolResults, toolsJson)) match {
        case Success(rebuilt) => (rebuilt, null) //scalastyle:ignore null
        case Failure(error) => (null, OpenAIToolValidation.messageOf(error)) //scalastyle:ignore null
      }
    }

  /** Rebuilds the Chat conversation: prompt messages, the assistant's tool calls, then one tool message each. */
  def chatTurnMessages(messages: Seq[Row], toolCalls: Seq[Row], toolResults: Seq[Row],
                       toolsJson: String): Seq[OpenAIPromptChatMessage] = {
    val calls = Option(toolCalls).getOrElse(Seq.empty).filter(_ != null) //scalastyle:ignore null
    require(calls.nonEmpty, "toolResultsCol has results, but toolCallsCol has no tool calls in this row")
    val outputs = OpenAIToolColumns.toFunctionCallOutputs(toolResults)
      .map(item => item("call_id").toString -> item("output").toString).toMap
    val callIds = calls.map(callId)
    require(callIds.forall(_.nonEmpty), "toolCallsCol has a tool call without a call_id")
    val missing = callIds.filterNot(outputs.contains)
    val unknown = outputs.keys.filterNot(callIds.contains).toSeq.sorted
    require(missing.isEmpty && unknown.isEmpty,
      "tool results must answer every tool call exactly once; " +
        s"missing: ${missing.mkString(", ")}; unknown: ${unknown.mkString(", ")}")
    val history = messages.map { message =>
      // Spark 4.1 Rows can carry mutable collections; the case class needs immutable ones.
      val content = Option(message.getAs[scala.collection.Seq[scala.collection.Map[String, String]]]("content"))
        .map(_.map(_.toMap).toSeq).orNull
      OpenAIPromptChatMessage(message.getAs[String]("role"), content)
    }
    val customTools = customToolNames(toolsJson)
    val assistant = OpenAIPromptChatMessage("assistant", null, //scalastyle:ignore null
      tool_calls = Some(calls.map(chatToolCall(_, customTools))))
    val results = callIds.map { id =>
      OpenAIPromptChatMessage("tool", Seq(Map("type" -> "text", "text" -> outputs(id))), tool_call_id = Some(id))
    }
    history ++ (assistant +: results)
  }
}
