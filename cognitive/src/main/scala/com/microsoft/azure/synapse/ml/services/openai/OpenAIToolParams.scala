// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.codegen.Wrappable
import com.microsoft.azure.synapse.ml.param.ServiceParam
import com.microsoft.azure.synapse.ml.services.HasServiceParams
import org.apache.spark.ml.param.{Param, Params}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, Row, functions => F}
import spray.json.DefaultJsonProtocol._
import spray.json._

/** Tool and function-calling configuration shared by OpenAI service wrappers.
  *
  * Tool definitions are trusted configuration. In particular, a tools column must not be
  * populated from untrusted row data because hosted and MCP tools can cause provider-side
  * execution, network access, and cost. SynapseML transports tool declarations and model
  * calls but never executes user functions or resolves calls automatically.
  *
  * Spark HTTP execution is at-least-once. Materialize paid turns before branching, disable
  * speculation, deduplicate by response id, and make external side effects idempotent by call id.
  */
trait HasOpenAICommonToolParams extends HasServiceParams with Wrappable {
  val tools: ServiceParam[String] = new ServiceParam[String](
    this,
    "tools",
    "Trusted OpenAI tool definitions as a JSON array. Function tools may use the flat " +
      "Responses shape or the nested Chat Completions shape; hosted and future types pass through.",
    isRequired = false) {
    override val payloadName: String = "tools"
  }

  val toolChoice: ServiceParam[String] = new ServiceParam[String](
    this,
    "toolChoice",
    "How the model selects tools: a free-form string or a JSON object with a type field.",
    isRequired = false) {
    override val payloadName: String = "tool_choice"
  }

  val parallelToolCalls: ServiceParam[Boolean] = new ServiceParam[Boolean](
    this,
    "parallelToolCalls",
    "Whether the model may emit multiple tool calls in one turn. The API default is true. " +
      "Azure OpenAI strict function schemas currently require this to be false.",
    isRequired = false) {
    override val payloadName: String = "parallel_tool_calls"
  }

  def getTools: String = getScalarParam(tools)

  /** True when tools are set as a value or bound to a column. */
  private[openai] def toolsConfigured: Boolean = get(tools).orElse(getDefault(tools)).isDefined

  private[openai] def getToolsParamMode: String =
    get(tools).orElse(getDefault(tools)) match {
      case Some(Left(_)) => "scalar"
      case Some(Right(_)) => "column"
      case None => "unset"
    }

  def setTools(value: String): this.type = {
    require(
      Option(value).exists(_.trim.nonEmpty),
      "tools must be a non-blank JSON array string")
    setScalarParam(tools, OpenAIToolUtils.parseTools(value).compactPrint)
  }

  def setTools(value: Seq[Map[String, Any]]): this.type =
    setScalarParam(tools, OpenAIToolUtils.toolsToJson(value))

  def setTools(value: java.util.List[java.util.Map[String, Object]]): this.type =
    setScalarParam(tools, OpenAIToolUtils.toolsToJson(value))

  def getToolsCol: String = getVectorParam(tools)

  def setToolsCol(value: String): this.type = setVectorParam(tools, value)

  def addFunctionTool(name: String, description: String, parameters: Map[String, Any]): this.type =
    addFunctionTool(name, description, parameters, strict = true)

  def addFunctionTool(
      name: String,
      description: String,
      parameters: Map[String, Any],
      strict: Boolean): this.type = {
    if (getToolsParamMode == "column") {
      throw new IllegalArgumentException(
        s"addFunctionTool requires scalar tools; tools is column-bound to '$getToolsCol'")
    }
    val existing = get(tools).flatMap(_.left.toOption)
      .map(OpenAIToolUtils.parseTools(_).elements)
      .getOrElse(Vector.empty)
    val added = OpenAIToolUtils.toJsValue(
      OpenAIToolUtils.functionTool(name, description, parameters, strict))
    setTools(JsArray(existing :+ added).compactPrint)
  }

  def clearTools(): this.type = {
    clear(tools)
    this
  }

  def getToolChoice: String = getScalarParam(toolChoice)

  def setToolChoice(value: String): this.type = {
    require(
      OpenAIToolUtils.parseToolChoice(value).isDefined,
      "toolChoice must be a non-empty string or a JSON object")
    setScalarParam(toolChoice, value.trim)
  }

  def setToolChoice(value: Map[String, Any]): this.type =
    setToolChoice(OpenAIToolUtils.toJsValue(value).compactPrint)

  def setToolChoice(value: java.util.Map[String, Object]): this.type =
    setToolChoice(OpenAIToolUtils.toJsValue(value).compactPrint)

  def setToolChoiceFunction(name: String): this.type =
    setToolChoice(JsObject(
      "type" -> JsString("function"),
      "name" -> JsString(name)
    ).compactPrint)

  def getToolChoiceCol: String = getVectorParam(toolChoice)

  def setToolChoiceCol(value: String): this.type = setVectorParam(toolChoice, value)

  def getParallelToolCalls: Boolean = getScalarParam(parallelToolCalls)

  def setParallelToolCalls(value: Boolean): this.type =
    setScalarParam(parallelToolCalls, value)

  def getParallelToolCallsCol: String = getVectorParam(parallelToolCalls)

  def setParallelToolCallsCol(value: String): this.type =
    setVectorParam(parallelToolCalls, value)

  /** Tool params sent by name; tools and toolChoice need API-specific conversion instead. */
  private[openai] def toolPayloadParams: Seq[ServiceParam[_]] =
    Seq(parallelToolCalls)

  private[openai] def toolParams: Seq[Param[_]] =
    Seq(tools, toolChoice, parallelToolCalls)

  private[openai] def strictToolsNeedSequentialCalls: Boolean = {
    val hasStrictScalarTool = get(tools).flatMap(_.left.toOption)
      .exists(value => OpenAIToolUtils.hasStrictFunctionTool(OpenAIToolUtils.parseTools(value)))
    // Column-bound values can only be checked per row, so only an unset or scalar true value warns.
    val parallelCallsAllowed = get(parallelToolCalls).forall(_.left.toOption.contains(true))
    hasStrictScalarTool && parallelCallsAllowed
  }

  private[openai] def strictParallelWarning(configuredUrl: Option[String]): Option[String] =
    if (configuredUrl.exists(_.toLowerCase.contains("azure.com")) && strictToolsNeedSequentialCalls) {
      Some("Azure OpenAI strict function schemas require parallel_tool_calls=false; " +
        "set parallelToolCalls to false to avoid HTTP 400")
    } else {
      None
    }

  @transient @volatile private var toolsMemo: (String, JsArray) = _

  private[openai] def mergeToolPayload(
      params: Map[String, Any],
      row: Row): Map[String, Any] = {
    val withTools = getValueOpt(row, tools).map(_.trim).filter(_.nonEmpty) match {
      case Some(text) => params.updated("tools", memoTools(text))
      case None => params - "tools"
    }
    getValueOpt(row, toolChoice).flatMap(OpenAIToolUtils.parseToolChoice) match {
      case Some(choice) =>
        withTools.updated("tool_choice", OpenAIToolUtils.toResponsesToolChoice(choice))
      case None => withTools - "tool_choice"
    }
  }

  private[openai] def mergeChatToolPayload(
      params: Map[String, Any],
      row: Row): Map[String, Any] = {
    val withTools = getValueOpt(row, tools).map(_.trim).filter(_.nonEmpty) match {
      case Some(text) =>
        params.updated("tools", OpenAIToolUtils.toChatCompletionsTools(memoTools(text)))
      case None => params - "tools"
    }
    val withChoice = getValueOpt(row, toolChoice).flatMap(OpenAIToolUtils.parseToolChoice) match {
      case Some(choice) =>
        withTools.updated("tool_choice", OpenAIToolUtils.toChatCompletionsToolChoice(choice))
      case None => withTools - "tool_choice"
    }
    getValueOpt(row, parallelToolCalls) match {
      case Some(value) => withChoice.updated("parallel_tool_calls", value)
      case None => withChoice - "parallel_tool_calls"
    }
  }

  private def memoTools(text: String): JsArray = {
    val cached = toolsMemo
    if (cached != null && cached._1 == text) { //scalastyle:ignore null
      cached._2
    } else {
      val parsed = OpenAIToolUtils.parseTools(text)
      toolsMemo = text -> parsed
      parsed
    }
  }

  private[openai] def validateResolvedToolSetup(
      toolsOpt: Option[JsArray],
      choiceOpt: Option[JsValue],
      toolsConfigured: Boolean): Unit = {
    choiceOpt match {
      case Some(choice) if choice != JsString("none") && !toolsConfigured =>
        throw new IllegalArgumentException("toolChoice requires tools to be set")
      case Some(choice) =>
        toolsOpt.foreach { declared =>
          require(declared.elements.nonEmpty || !OpenAIToolUtils.choiceRequiresTool(choice),
            s"toolChoice ${choice.compactPrint} requires at least one tool; tools is an empty array")
          OpenAIToolUtils.validateToolChoiceAgainst(declared, choice)
        }
      case None =>
    }
  }

  private[openai] def validateToolSetup(): Unit = {
    val scalarTools = get(tools).flatMap(_.left.toOption).map(OpenAIToolUtils.parseTools)
    val scalarChoice = get(toolChoice).flatMap(_.left.toOption)
      .flatMap(OpenAIToolUtils.parseToolChoice)
    validateResolvedToolSetup(
      scalarTools,
      scalarChoice,
      get(tools).orElse(getDefault(tools)).isDefined)
  }

  private def hasColumnBoundToolDefinitions: Boolean =
    Seq(tools, toolChoice).exists(param => get(param).orElse(getDefault(param)).exists(_.isRight))

  /** Expected Spark types of column-bound tool settings, checked before any row is read. */
  protected def toolColumnTypes: Seq[(ServiceParam[_], String, DataType => Boolean)] = Seq(
    (tools, "string", (dataType: DataType) => dataType == StringType),
    (toolChoice, "string", (dataType: DataType) => dataType == StringType),
    (parallelToolCalls, "boolean", (dataType: DataType) => dataType == BooleanType))

  private[openai] def validateToolColumnTypes(schema: StructType): Unit =
    toolColumnTypes.foreach { case (param, expected, accepts) =>
      get(param).flatMap(_.right.toOption).foreach(column =>
        OpenAIToolValidation.requireColumnType(schema, param.name, column, expected, accepts))
    }

  /** Row errors for column-bound values that the scalar setters reject eagerly. */
  protected def toolValueErrorColumns: Seq[Column] = Seq.empty

  /** Per-row tool setting errors, or null for rows whose tool configuration is valid. */
  private[openai] def toolValidationErrorColumn: Option[Column] = {
    val definitionErrors = if (!hasColumnBoundToolDefinitions) {
      None
    } else {
      val scalarTools = get(tools).flatMap(_.left.toOption).map(OpenAIToolUtils.parseTools)
      val scalarChoice = get(toolChoice).flatMap(_.left.toOption).flatMap(OpenAIToolUtils.parseToolChoice)
      def column(param: ServiceParam[String]): Column =
        get(param).flatMap(_.right.toOption).map(F.col).getOrElse(F.lit(null).cast("string")) //scalastyle:ignore null
      val validate = F.udf((toolsValue: String, choiceValue: String) => {
        OpenAIToolValidation.errorMessage {
          val effectiveTools = Option(toolsValue).map(_.trim).filter(_.nonEmpty)
            .map(OpenAIToolUtils.parseTools)
            .orElse(scalarTools)
          val effectiveChoice = OpenAIToolUtils.parseToolChoice(choiceValue).orElse(scalarChoice)
          validateResolvedToolSetup(effectiveTools, effectiveChoice, effectiveTools.isDefined)
        }
      })
      Some(validate(column(tools), column(toolChoice)))
    }
    (definitionErrors.toSeq ++ toolValueErrorColumns) match {
      case Seq() => None
      case Seq(single) => Some(single)
      case errors => Some(F.coalesce(errors: _*))
    }
  }

  override protected def pyParamInputType(p: Param[_]): Option[String] = p.name match {
    case "tools" => Some("Union[str, Dict[str, Any], List[Dict[str, Any]]]")
    case "toolChoice" => Some("Union[str, Dict[str, Any]]")
    case _ => super.pyParamInputType(p)
  }

  override protected def pyParamSetter(p: Param[_]): String =
    if (p.name == tools.name || p.name == toolChoice.name) {
      OpenAIToolPythonOverrides.jsonSetter(super.pyParamSetter(p), p.name)
    } else {
      super.pyParamSetter(p)
    }

  override def pyAdditionalMethods: String =
    super.pyAdditionalMethods + OpenAIToolPythonOverrides.CommonMethods
}

trait HasOpenAIToolParams extends HasOpenAICommonToolParams {
  val maxToolCalls: ServiceParam[Int] = new ServiceParam[Int](
    this,
    "maxToolCalls",
    "Maximum number of built-in or hosted tool calls. This does not cap function calls.",
    isRequired = false) {
    override val payloadName: String = "max_tool_calls"
  }

  def getMaxToolCalls: Int = getScalarParam(maxToolCalls)

  def setMaxToolCalls(value: Int): this.type = {
    require(value > 0, "maxToolCalls must be a positive integer")
    setScalarParam(maxToolCalls, value)
  }

  def getMaxToolCallsCol: String = getVectorParam(maxToolCalls)

  def setMaxToolCallsCol(value: String): this.type =
    setVectorParam(maxToolCalls, value)

  override protected def toolColumnTypes: Seq[(ServiceParam[_], String, DataType => Boolean)] =
    super.toolColumnTypes :+ ((maxToolCalls, "integer", (dataType: DataType) => dataType match {
      case ByteType | ShortType | IntegerType | LongType => true
      case _ => false
    }))

  override protected def toolValueErrorColumns: Seq[Column] =
    super.toolValueErrorColumns ++ get(maxToolCalls).flatMap(_.right.toOption).map { column =>
      F.when(F.col(column) <= 0, F.lit("maxToolCalls must be a positive integer"))
    }

  override private[openai] def toolPayloadParams: Seq[ServiceParam[_]] =
    super.toolPayloadParams :+ maxToolCalls

  override private[openai] def toolParams: Seq[Param[_]] =
    super.toolParams :+ maxToolCalls
}

/** Inputs that continue a Responses turn after the application runs the requested tools. */
trait HasResponsesInputParams extends HasServiceParams {
  val conversation: ServiceParam[String] = new ServiceParam[String](
    this,
    "conversation",
    "Server-side conversation id. Concurrent partitions sharing one id are non-deterministic.",
    isRequired = false) {
    override val payloadName: String = "conversation"
  }

  def getConversation: String = getScalarParam(conversation)

  def setConversation(value: String): this.type = {
    require(Option(value).exists(_.trim.nonEmpty), "conversation must be non-blank")
    setScalarParam(conversation, value)
  }

  def getConversationCol: String = getVectorParam(conversation)

  def setConversationCol(value: String): this.type = setVectorParam(conversation, value)

  val toolResultsCol: Param[String] = new Param[String](
    this,
    "toolResultsCol",
    "Column of tool results sent as function_call_output items: an array of structs with call_id and " +
      "output. Outputs may be strings, structs, maps, arrays or other values; non-strings are sent as JSON. " +
      "An optional status field is forwarded and other fields are ignored.")

  def getToolResultsCol: String = $(toolResultsCol)

  def setToolResultsCol(value: String): this.type = set(toolResultsCol, value)

  val inputItemsCol: Param[String] = new Param[String](
    this,
    "inputItemsCol",
    "Trusted STRING column containing a JSON array of raw Responses input items.")

  def getInputItemsCol: String = $(inputItemsCol)

  def setInputItemsCol(value: String): this.type = set(inputItemsCol, value)

  val replayItemsCol: Param[String] = new Param[String](
    this,
    "replayItemsCol",
    "Optional output column with each response's replayable output items as a JSON array, for a " +
      "stateless continuation through inputItemsCol.")

  def getReplayItemsCol: String = $(replayItemsCol)

  def setReplayItemsCol(value: String): this.type = set(replayItemsCol, value)

  private[openai] def hasContinuationInput: Boolean =
    isSet(toolResultsCol) || isSet(inputItemsCol)
}

/** Adds the model's tool calls as a column whenever tools are set. */
trait HasOpenAIToolCallOutput extends HasOpenAICommonToolParams {
  val toolCallsCol: Param[String] = new Param[String](
    this,
    "toolCallsCol",
    "Column for the model's tool calls, added whenever tools are set: an array of structs with call_id, " +
      "name and arguments, or null when the model answered without calling a tool.")
  setDefault(toolCallsCol -> (uid + "_toolCalls"))

  def getToolCallsCol: String = $(toolCallsCol)

  def setToolCallsCol(value: String): this.type = set(toolCallsCol, value)

  /** Extracts tool calls from this stage's parsed response struct. */
  protected def toolCallsExpr(outputCol: String): Column

  private[openai] def toolCallsOutput: Option[String] = if (toolsConfigured) Some(getToolCallsCol) else None

  private[openai] def withToolCallsSchema(schema: StructType): StructType =
    toolCallsOutput.map { name =>
      OpenAIColumnUtils.replaceOrAppendField(schema, StructField(name, OpenAIToolColumns.ToolCallStructType))
    }.getOrElse(schema)

  private[openai] def withToolCalls(result: DataFrame, outputCol: String): DataFrame =
    toolCallsOutput.map(result.withColumn(_, toolCallsExpr(outputCol))).getOrElse(result)
}

private[openai] object OpenAIToolValidation {
  private val RequirementPrefix = "requirement failed: "

  /** Checks a column-bound service setting; like other service columns, it must use the input's exact name. */
  def requireColumnType(schema: StructType, paramName: String, column: String, expected: String,
                        accepts: DataType => Boolean): Unit =
    OpenAIColumnUtils.findField(schema, column).foreach { field =>
      require(field.name == column, s"$paramName column '$column' must use the input column's exact name " +
        s"'${field.name}'")
      require(accepts(field.dataType),
        s"$paramName column '${field.name}' must have type $expected; got ${field.dataType.simpleString}")
    }

  def messageOf(error: Throwable): String =
    Option(error.getMessage).map(_.stripPrefix(RequirementPrefix)).getOrElse(error.getClass.getSimpleName)

  /** Row-level validation result: null when valid, otherwise the error message. */
  def errorMessage(validate: => Unit): String =
    try {
      validate
      null //scalastyle:ignore null
    } catch {
      case scala.util.control.NonFatal(error) => messageOf(error)
    }

  /** Adds row-validation errors to errorCol without overwriting service or upstream errors. */
  def mergeErrors(transformed: DataFrame, errorCol: String, validationErrorCol: String): DataFrame = {
    val errorType = transformed.schema(errorCol).dataType.asInstanceOf[StructType]
    val validationError = F.when(
      F.col(validationErrorCol).isNotNull,
      F.struct(
        F.col(validationErrorCol).as("response"),
        F.lit(null).cast(errorType("status").dataType).as("status") //scalastyle:ignore null
      ))
    transformed.withColumn(errorCol, F.coalesce(F.col(errorCol), validationError))
  }
}
