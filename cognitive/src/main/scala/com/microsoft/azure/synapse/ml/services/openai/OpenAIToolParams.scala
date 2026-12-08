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
      get(param).flatMap(_.right.toOption).flatMap(OpenAIColumnUtils.findField(schema, _)).foreach { field =>
        require(accepts(field.dataType),
          s"${param.name} column '${field.name}' must have type $expected; got ${field.dataType.simpleString}")
      }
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

/** Inputs that continue a Responses turn after the application resolves function calls. */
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

  val functionCallOutputsCol: Param[String] = new Param[String](
    this,
    "functionCallOutputsCol",
    "ARRAY<STRUCT<call_id,output,status>> column serialized as function_call_output items.")

  def getFunctionCallOutputsCol: String = $(functionCallOutputsCol)

  def setFunctionCallOutputsCol(value: String): this.type =
    set(functionCallOutputsCol, value)

  val inputItemsCol: Param[String] = new Param[String](
    this,
    "inputItemsCol",
    "Trusted STRING column containing a JSON array of raw Responses input items.")

  def getInputItemsCol: String = $(inputItemsCol)

  def setInputItemsCol(value: String): this.type = set(inputItemsCol, value)

  private[openai] def hasContinuationInput: Boolean =
    isSet(functionCallOutputsCol) || isSet(inputItemsCol)
}

trait HasOpenAIToolCallOutput extends Params {
  val toolCallsCol: Param[String] = new Param[String](
    this,
    "toolCallsCol",
    "Optional ARRAY<STRUCT<call_id,item_id,type,name,arguments,status,index>> output column.")

  def getToolCallsCol: String = $(toolCallsCol)

  def setToolCallsCol(value: String): this.type = set(toolCallsCol, value)

  def toolCallsColumn(structColName: String): Column =
    OpenAIToolColumns.toolCallsColumn(structColName)

  def replayItemsColumn(structColName: String): Column =
    OpenAIToolColumns.replayItemsColumn(structColName)

  private[openai] def requireNewToolCallsColumn(schema: StructType): Unit =
    get(toolCallsCol).foreach(OpenAIToolValidation.requireNewColumn(schema, _))

  private[openai] def withToolCallsSchema(schema: StructType): StructType =
    get(toolCallsCol).map(schema.add(_, OpenAIToolColumns.ToolCallStructType)).getOrElse(schema)

  private[openai] def withToolCalls(result: DataFrame, outputCol: String): DataFrame =
    get(toolCallsCol).map(result.withColumn(_, toolCallsColumn(outputCol))).getOrElse(result)
}

/** Tool settings and opt-in tool outputs for OpenAIPrompt's Chat Completions and Responses modes. */
trait HasOpenAIPromptToolOutput extends HasOpenAIToolParams with HasOpenAIToolCallOutput {
  def getApiType: String

  private[openai] def hasAIFoundryModel: Boolean

  val responseStructCol: Param[String] = new Param[String](
    this,
    "responseStructCol",
    "Optional column retaining the parsed service response struct, not the raw HTTP body.")

  def getResponseStructCol: String = $(responseStructCol)

  def setResponseStructCol(value: String): this.type = set(responseStructCol, value)

  /** Prompt params that the unified AIPrompt request adapter does not translate. */
  private[services] def promptToolParams: Seq[Param[_]] =
    toolParams ++ Seq(toolCallsCol, responseStructCol)

  private[openai] def promptToolColumns: Seq[(String, String)] =
    get(toolCallsCol).map("toolCallsCol" -> _).toSeq ++ get(responseStructCol).map("responseStructCol" -> _)

  override def toolCallsColumn(structColName: String): Column =
    if (getApiType == "responses") {
      super.toolCallsColumn(structColName)
    } else {
      OpenAIToolColumns.chatToolCallsColumn(structColName)
    }

  override def replayItemsColumn(structColName: String): Column = {
    require(
      getApiType == "responses",
      "replayItemsColumn is only available with apiType='responses'")
    super.replayItemsColumn(structColName)
  }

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
    promptToolColumns.foreach { case (_, columnName) => OpenAIToolValidation.requireNewColumn(schema, columnName) }
  }

  private[openai] def addPromptToolColumns(result: DataFrame, serviceOutputCol: String): DataFrame = {
    val withResponse = get(responseStructCol)
      .map(withToolCalls(result, serviceOutputCol).withColumn(_, F.col(serviceOutputCol)))
      .getOrElse(withToolCalls(result, serviceOutputCol))
    withResponse.drop(serviceOutputCol)
  }

  /** Adds opt-in tool columns before errorCol, which remains the last column. */
  private[openai] def addPromptToolSchema(schema: StructType, responseType: DataType, errorCol: String): StructType = {
    val added = get(toolCallsCol).map(StructField(_, OpenAIToolColumns.ToolCallStructType)).toSeq ++
      get(responseStructCol).map(StructField(_, responseType))
    val (errors, others) = schema.fields.partition(_.name == errorCol)
    StructType(others ++ added ++ errors)
  }

  override def pyAdditionalMethods: String =
    super.pyAdditionalMethods + OpenAIToolPythonOverrides.PromptColumnMethods
}

private[openai] object OpenAIToolValidation {
  private val RequirementPrefix = "requirement failed: "

  /** Row-level validation result: null when valid, otherwise the error message. */
  def errorMessage(validate: => Unit): String =
    try {
      validate
      null //scalastyle:ignore null
    } catch {
      case scala.util.control.NonFatal(error) =>
        Option(error.getMessage).map(_.stripPrefix(RequirementPrefix)).getOrElse(error.getClass.getSimpleName)
    }

  def requireNewColumn(schema: StructType, columnName: String): Unit =
    require(!OpenAIColumnUtils.hasColumn(schema, columnName),
      s"Column '$columnName' already exists in the input DataFrame")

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
