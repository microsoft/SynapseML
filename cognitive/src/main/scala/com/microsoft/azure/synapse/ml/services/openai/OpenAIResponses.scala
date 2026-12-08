// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.io.http.ErrorUtils
import com.microsoft.azure.synapse.ml.logging.{FeatureNames, SynapseMLLogging}
import com.microsoft.azure.synapse.ml.param.AnyJsonFormat.anyFormat
import com.microsoft.azure.synapse.ml.param.ServiceParam
import com.microsoft.azure.synapse.ml.services.{HasCognitiveServiceInput, HasInternalJsonOutputParser}
import org.apache.http.entity.{AbstractHttpEntity, ContentType, StringEntity}
import org.apache.spark.injections.UDFUtils
import org.apache.spark.ml.ComplexParamsReadable
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.util._
import org.apache.spark.sql.{Column, DataFrame, Dataset, Row, functions => F}
import org.apache.spark.sql.types._
import spray.json.DefaultJsonProtocol._
import spray.json._

import scala.collection.JavaConverters._
import scala.collection.{Seq => CollectionSeq}
import scala.language.existentials
import com.microsoft.azure.synapse.ml.services.HasCustomHeaders

object OpenAIResponseFormat extends Enumeration {
  case class ResponseFormat(paylodName: String) extends super.Val(paylodName)

  val TEXT: ResponseFormat = ResponseFormat("text")
  val JSON: ResponseFormat = ResponseFormat("json_object")

  def asStringSet: Set[String] = OpenAIResponseFormat.values.map(
    _.asInstanceOf[OpenAIResponseFormat.ResponseFormat].paylodName)

  def fromResponseFormatString(format: String): OpenAIResponseFormat.ResponseFormat = {
    if (TEXT.paylodName == format) TEXT
    else if (JSON.paylodName == format) JSON
    else throw new IllegalArgumentException("Response format must be one of: " + asStringSet.mkString(", "))
  }
}

trait HasOpenAITextParamsResponses extends HasOpenAIModelParams with HasOpenAIResponseSchema
  with HasOpenAIToolParams with HasResponsesInputParams {
  val responseFormat: ServiceParam[Map[String, Any]] = new ServiceParam[Map[String, Any]](
    this,
    "responseFormat",
    "Response format. One of 'text', 'json_object', 'json_schema'.",
    isRequired = false) {
    override val payloadName: String = "text"
  }

  def getResponseFormat: Map[String, Any] = getScalarParam(responseFormat)

  def setResponseFormat(value: Map[String, Any]): this.type = {
    val normalized = ResponseFormatUtils.normalize(value)
    val formatted = Map("format" -> normalized)
    setScalarParam(responseFormat, formatted)
  }

  // Validation helpers moved into ResponseFormatUtils

  def setResponseFormat(value: String): this.type = {
    if (value == null || value.trim.isEmpty) {
      this
    } else {
      val trimmed = value.trim.toLowerCase
      if (trimmed == "json_schema") {
        throw new IllegalArgumentException("Use a Map with required fields for 'json_schema'.")
      }
      setResponseFormat(Map("type" -> trimmed))
    }
  }

  def setResponseFormat(value: OpenAIResponseFormat.ResponseFormat): this.type = {
    setResponseFormat(Map("type" -> value.paylodName))
  }

  val store: ServiceParam[Boolean] = new ServiceParam[Boolean](
    this,
    "store",
    "Whether to store the generated model response for later retrieval via API. " +
      "Unset values and null storage-column values default to false.",
    isRequired = false)

  def getStore: Boolean = getScalarParam(store)

  def setStore(v: Boolean): this.type = setScalarParam(store, v)

  def getStoreCol: String = getVectorParam(store)

  def setStoreCol(v: String): this.type = setVectorParam(store, v)

  val previousResponseId: ServiceParam[String] = new ServiceParam[String](
    this,
    "previousResponseId",
    "The ID of a previous response to use as context for chaining requests. " +
      "Use this for multi-turn conversations or follow-up requests.",
    isRequired = false) {
    override val payloadName: String = "previous_response_id"
  }

  def getPreviousResponseId: String = getScalarParam(previousResponseId)

  def setPreviousResponseId(v: String): this.type = setScalarParam(previousResponseId, v)

  def getPreviousResponseIdCol: String = getVectorParam(previousResponseId)

  def setPreviousResponseIdCol(v: String): this.type = setVectorParam(previousResponseId, v)

  override private[openai] val sharedTextParams: Seq[ServiceParam[_]] = Seq(
    maxTokens,
    maxCompletionTokens,
    temperature,
    topP,
    user,
    n,
    echo,
    stop,
    cacheLevel,
    promptCacheOptions,
    presencePenalty,
    frequencyPenalty,
    bestOf,
    logProbs,
    responseFormat,
    store,
    previousResponseId
  ) ++ toolPayloadParams :+ conversation
}

class OpenAIResponses(override val uid: String) extends OpenAIServicesBase(uid)
  with HasOpenAITextParamsResponses with HasMessagesInput with HasCognitiveServiceInput
  with HasOpenAIFabricHeaders with HasInternalJsonOutputParser with SynapseMLLogging with HasCustomHeaders
  with HasRAIContentFilter with HasTextOutput with HasOpenAIToolCallOutput {
  import OpenAIResponses._

  logClass(FeatureNames.AiServices.OpenAI)

  def this() = this(Identifiable.randomUID("OpenAIResponses"))

  private[openai] def generatedPythonClass: String = pythonClass()

  @transient private lazy val requestBody = new OpenAIRequestBodyCache(OpenAIRequestBody.responses)

  def urlPath: String = ""

  override private[ml] def internalServiceType: String = "openai"

  setDefault(
    apiVersion -> Left("2025-04-01-preview"),
    deploymentName -> Left(OpenAIDefaults.DefaultTextDeploymentName),
    store -> Left(false)
  )

  override def setCustomServiceName(v: String): this.type = {
    setUrl(s"https://$v.openai.azure.com/" + urlPath.stripPrefix("/"))
  }

  override protected def prepareUrlRoot: Row => String = { row =>
    if (isOpenAIV1BaseUrl) {
      endpointUrl("responses")
    } else {
      endpointUrl("openai/responses")
    }
  }

  override protected[openai] def prepareEntity: Row => Option[AbstractHttpEntity] = {
    r =>
      lazy val optionalParams: Map[String, Any] = getOptionalParams(r)
      val messages = rowValue[Seq[Row]](r, get(messagesCol)).getOrElse(Seq.empty)
      Some(getStringEntity(messages, optionalParams))
  }

  override private[ml] def getOptionalParams(r: Row): Map[String, Any] = {
    rejectUnsupportedParams(r, "Responses", n, echo, stop, stopSequences, cacheLevel,
      presencePenalty, frequencyPenalty, bestOf, seed, logitBias)
    val base = (Map("store" -> false) ++ super.getOptionalParams(r)) - "reasoning_effort"
    val withTokens = resolveMaxTokens(base, "max_output_tokens")
    val withModel = mergeModel(withTokens, r)
    val withText = mergeTextVerbosity(withModel, r)
    val withLogProbs = resolveLogProbParams(mergeReasoning(withText, r), responses = true)
    mergeContinuationInput(mergeToolPayload(withLogProbs, r), r)
  }

  private def rowValue[T](row: Row, column: Option[String]): Option[T] =
    column.filter(row.schema.fieldNames.contains(_)).flatMap(name => Option(row.getAs[T](name)))

  /** Stores continuation items under "input"; getStringEntity appends them after encoded messages. */
  private def mergeContinuationInput(params: Map[String, Any], row: Row): Map[String, Any] = {
    val inputItems = rowValue[String](row, get(inputItemsCol)).toSeq.flatMap(OpenAIToolUtils.parseInputItems)
    val functionOutputs = rowValue[CollectionSeq[Row]](row, get(functionCallOutputsCol))
      .map(outputs => OpenAIToolColumns.toFunctionCallOutputs(outputs.toSeq)).getOrElse(Vector.empty)
    val continuation: Seq[Any] = inputItems ++ functionOutputs
    if (continuation.isEmpty) params - "input" else params.updated("input", continuation)
  }

  private def mergeModel(params: Map[String, Any], r: Row): Map[String, Any] = {
    getValueOpt(r, deploymentName) match {
      case Some(m) if m != null && m.nonEmpty => params.updated("model", m)
      case _ if isOpenAIV1BaseUrl && !params.contains("model") =>
        throw new IllegalArgumentException(
          "No deployment/model name provided for OpenAI v1 endpoint. Set the 'deploymentName' param.")
      case _ => params
    }
  }

  private def mergeTextVerbosity(params: Map[String, Any], r: Row): Map[String, Any] = {
    getValueOpt(r, verbosity) match {
      case Some(v) =>
        params.get("text") match {
          case Some(t: Map[_, _]) =>
            params.updated("text", t.asInstanceOf[Map[String, Any]].updated("verbosity", v))
          case _ =>
            params.updated("text", Map("verbosity" -> v))
        }
      case _ => params
    }
  }

  private def mergeReasoning(params: Map[String, Any], r: Row): Map[String, Any] = {
    val existing = params.get("reasoning") match {
      case Some(value: Map[_, _]) => value.asInstanceOf[Map[String, Any]]
      case Some(_) => throw new IllegalArgumentException("reasoning must be an object.")
      case None => Map.empty[String, Any]
    }
    getValueOpt(r, reasoningEffort) match {
      case Some(effort) =>
        require(existing.get("effort").flatMap(Option(_)).forall(_ == effort),
          "reasoningEffort conflicts with reasoning.effort. Configure only one effort value.")
        params.updated("reasoning", existing.updated("effort", effort))
      case _ => params
    }
  }

  override val subscriptionKeyHeaderName: String = "api-key"

  override def shouldSkip(row: Row): Boolean = {
    // A row is sent when it has messages or continuation input; validation nulls rejected inputs.
    def absent[T](column: Option[String])(empty: T => Boolean): Boolean =
      rowValue[T](row, column).forall(empty)
    super.shouldSkip(row) ||
      (absent[CollectionSeq[Row]](get(messagesCol))(_.isEmpty) &&
        absent[String](get(inputItemsCol))(_.trim.isEmpty) &&
        absent[CollectionSeq[Row]](get(functionCallOutputsCol))(_.isEmpty))
  }

  override protected def getVectorParamMap: Map[String, String] = super.getVectorParamMap ++
    get(messagesCol).map("input" -> _) ++ get(inputItemsCol).map("input_items" -> _) ++
    get(functionCallOutputsCol).map("function_call_outputs" -> _)

  override def responseDataType: DataType = OpenAIResponseSchemas.Responses

  private def validatePublicColumnNames(): Unit =
    OpenAIColumnUtils.validateDistinctColumns((get(messagesCol).map("messagesCol" -> _).toSeq ++ Seq(
      "outputCol" -> getOutputCol,
      "errorCol" -> getErrorCol
    ) ++ get(toolCallsCol).map("toolCallsCol" -> _) ++ get(inputItemsCol).map("inputItemsCol" -> _) ++
      get(functionCallOutputsCol).map("functionCallOutputsCol" -> _)): _*)

  override def transform(dataset: Dataset[_]): DataFrame = {
    transferGlobalParamsToParamMap()
    validatePublicColumnNames()
    validateResponsesSetup(dataset.schema)
    withToolCalls(transformWithRowValidation(dataset.toDF()), getOutputCol)
  }

  private def transformMessages(df: DataFrame): DataFrame = {
    logTransform[DataFrame]({
      val colsToAvoid = df.schema.fieldNames.toSet ++ Set(getErrorCol, getOutputCol)
      val originalMessagesCol = OpenAIColumnUtils.findUnusedColumnName("originalMessages")(colsToAvoid)
      val validationErrorCol = OpenAIColumnUtils.findUnusedColumnName(
        "responsesMessageValidationError")(colsToAvoid + originalMessagesCol)
      val resolvedMessagesCol = OpenAIColumnUtils.resolvedColumnName(df, getMessagesCol)
      val messagesDataType = df.schema(resolvedMessagesCol).dataType
      // Continuation rows may carry only function outputs or replay items; shouldSkip handles empty rows.
      val allowEmptyMessages = hasContinuationInput

      val validationErrorUDF = UDFUtils.oldUdf(
        (messages: CollectionSeq[Row]) => {
          if (allowEmptyMessages && Option(messages).exists(_.isEmpty)) None
          else structuredMessageValidationError(messages)
        }.map(message =>
          Row(message, null) //scalastyle:ignore null
        ).orNull,
        ErrorUtils.ErrorSchema
      )

      val validatedMessages = df
        .withColumn(originalMessagesCol, F.col(resolvedMessagesCol))
        .withColumn(validationErrorCol, validationErrorUDF(F.col(originalMessagesCol)))
        .withColumn(
          getMessagesCol,
          F.when(F.col(validationErrorCol).isNotNull, F.lit(null).cast(messagesDataType)) //scalastyle:ignore null
            .otherwise(F.col(originalMessagesCol))
        )
      // Continuation columns here are the worker's temporary copies; null them too so a row whose
      // messages fail validation cannot send its continuation items alone.
      val withoutRejectedContinuation = (get(inputItemsCol) ++ get(functionCallOutputsCol))
        .foldLeft(validatedMessages) { (frame, column) =>
          val nullValue = F.lit(null).cast(frame.schema(column).dataType) //scalastyle:ignore null
          frame.withColumn(column, F.when(F.col(validationErrorCol).isNull, F.col(column)).otherwise(nullValue))
        }

      val validatedWithErrors =
        OpenAIColumnUtils.existingColumnOfType(df, getErrorCol, ErrorUtils.ErrorSchema) match {
          case Some(existingErrorCol) =>
            withoutRejectedContinuation.withColumn(
              getErrorCol,
              F.coalesce(F.col(existingErrorCol), F.col(validationErrorCol))
            )
          case None =>
            withoutRejectedContinuation.withColumn(getErrorCol, F.col(validationErrorCol))
        }

      getInternalTransformer(validatedWithErrors.schema).transform(validatedWithErrors)
        .drop(validationErrorCol)
        .withColumn(getMessagesCol, F.col(originalMessagesCol))
        .drop(originalMessagesCol)
    }, df.columns.length)
  }

  /** Validates row-bound tools and continuation inputs, and skips invalid rows before HTTP execution. */
  private def transformWithRowValidation(df: DataFrame): DataFrame = {
    val validationError = continuationValidationErrorColumn
    if (validationError.isEmpty && isSet(messagesCol)) {
      transformMessages(df)
    } else {
      val reserved = df.columns.toSet ++ Set(getErrorCol, getOutputCol) ++ get(toolCallsCol)
      val errorCol = OpenAIColumnUtils.findUnusedColumnName("openaiRowValidationError")(reserved)
      val rowError = validationError.getOrElse(F.lit(null).cast(StringType)) //scalastyle:ignore null
      var prepared = df.withColumn(errorCol, rowError)
      var temporaryColumns = Seq(errorCol)
      val worker = copy(ParamMap.empty).asInstanceOf[OpenAIResponses]

      // The worker reads null instead of an invalid row's inputs, so shouldSkip prevents its request.
      def shadow(name: String, value: Column, setWorker: String => Unit): Unit = {
        val shadowName = OpenAIColumnUtils.findUnusedColumnName(name)(prepared.columns.toSet ++ reserved)
        prepared = prepared.withColumn(shadowName, value)
        temporaryColumns :+= shadowName
        setWorker(shadowName)
      }
      def validated(column: String): Column = {
        val resolved = OpenAIColumnUtils.resolvedColumnName(prepared, column)
        val nullValue = F.lit(null).cast(prepared.schema(resolved).dataType) //scalastyle:ignore null
        F.when(F.col(errorCol).isNull, F.col(resolved)).otherwise(nullValue)
      }

      shadow(get(messagesCol).map(_ + "_validated").getOrElse("openaiEmptyMessages"),
        get(messagesCol).map(validated).getOrElse(F.typedLit(Seq.empty[OpenAIMessage])), worker.setMessagesCol)
      get(inputItemsCol).foreach(column => shadow(column + "_validated", validated(column), worker.setInputItemsCol))
      get(functionCallOutputsCol).foreach(column =>
        shadow(column + "_validated", validated(column), worker.setFunctionCallOutputsCol))

      OpenAIToolValidation.mergeErrors(worker.transformMessages(prepared), getErrorCol, errorCol)
        .drop(temporaryColumns: _*)
    }
  }

  /** Per-row validation for row-bound tool settings and continuation inputs. */
  private def continuationValidationErrorColumn: Option[Column] = {
    val toolErrors = toolValidationErrorColumn
    if (!hasContinuationInput) {
      toolErrors
    } else {
      val items = get(inputItemsCol).map(F.col).getOrElse(F.lit(null).cast(StringType)) //scalastyle:ignore null
      val outputs = get(functionCallOutputsCol).map(F.col)
        .getOrElse(F.lit(null).cast(OpenAIToolColumns.FunctionCallOutputStructType)) //scalastyle:ignore null
      val validate = F.udf((itemsValue: String, outputRows: Seq[Row], hasStoredContext: Boolean) =>
        OpenAIToolValidation.errorMessage {
          val replayItems = OpenAIToolUtils.parseInputItems(itemsValue)
          val functionOutputs = OpenAIToolColumns.toFunctionCallOutputs(outputRows)
          require(functionOutputs.isEmpty || replayItems.nonEmpty || hasStoredContext,
            "function_call_output items need a previous_response_id, a conversation, or inputItemsCol " +
              "replay items in the same row")
        })
      Some(F.coalesce(toolErrors.toSeq :+ validate(items, outputs, storedContextColumn): _*))
    }
  }

  /** True when the row has a non-blank previous_response_id or conversation. */
  private def storedContextColumn: Column = {
    val contextParams = Seq(previousResponseId, conversation)
    if (contextParams.exists(param => get(param).orElse(getDefault(param)).exists(_.isLeft))) {
      F.lit(true)
    } else {
      contextParams.flatMap(param => get(param).flatMap(_.right.toOption))
        .map(column => F.coalesce(F.trim(F.col(column)) =!= "", F.lit(false)))
        .reduceOption(_ || _)
        .getOrElse(F.lit(false))
    }
  }

  override def transformSchema(schema: StructType): StructType = {
    validatePublicColumnNames()
    validateResponsesSetup(schema)
    withToolCallsSchema(super.transformSchema(schema))
  }

  private def validateResponsesSetup(schema: StructType): Unit = {
    validateToolSetup()
    validateToolColumnTypes(schema)
    require(isSet(messagesCol) || hasContinuationInput,
      "Set at least one of messagesCol, inputItemsCol or functionCallOutputsCol")
    require(!(isSet(conversation) && isSet(previousResponseId)),
      "conversation and previousResponseId are mutually exclusive")
    validateContinuation(schema)
    requireNewToolCallsColumn(schema)
    strictParallelWarning(get(url).orElse(getDefault(url))).foreach(message => logWarning(message))
    if (isSet(conversation)) {
      logWarning("conversation is server-side mutable state; concurrent Spark partitions appending " +
        "to one conversation are non-deterministic")
    }
  }

  private def columnType(schema: StructType, column: String): DataType =
    OpenAIColumnUtils.findField(schema, column).map(_.dataType).getOrElse(
      throw new IllegalArgumentException(s"Column '$column' was not found in the input DataFrame"))

  private def validateContinuation(schema: StructType): Unit = {
    val hasStoredContext = isSet(previousResponseId) || isSet(conversation)
    get(inputItemsCol).foreach { column =>
      val dataType = columnType(schema, column)
      require(dataType == StringType, s"inputItemsCol must have type string; got ${dataType.simpleString}")
    }
    get(functionCallOutputsCol).foreach { column =>
      require(hasStoredContext || isSet(inputItemsCol),
        "functionCallOutputsCol requires previousResponseId, conversation, or inputItemsCol")
      require(get(tools).orElse(getDefault(tools)).isDefined,
        "Tools are not carried across turns; resend tools on the continuation transform")
      val dataType = columnType(schema, column)
      require(OpenAIToolColumns.isFunctionCallOutputType(dataType),
        s"functionCallOutputsCol must have type ${OpenAIToolColumns.FunctionCallOutputStructType.simpleString}; " +
          s"got ${dataType.simpleString}")
      if (isSet(inputItemsCol) && !hasStoredContext) {
        require(isSet(messagesCol), "stateless replay must resend the originating user message: set messagesCol " +
          "(or use previousResponseId or conversation instead)")
      }
    }
    if (isSet(inputItemsCol) && !hasStoredContext && get(store).flatMap(_.left.toOption).contains(true)) {
      logWarning("stateless replay with store=true drops reasoning items without encrypted_content; " +
        "use store=false or previousResponseId")
    }
    if (isSet(previousResponseId) && get(store).flatMap(_.left.toOption).contains(false)) {
      logWarning("previous_response_id requires the turn that produced it to have been sent with store=true; " +
        "this stage has store=false")
    }
  }

  private[openai] def getStringEntity(messages: Seq[Row], optionalParams: Map[String, Any]): StringEntity = {
    val continuation = optionalParams.get("input").collect { case items: CollectionSeq[_] => items.toSeq }
    val input = requestMessages(Option(messages).getOrElse(Seq.empty)) ++ continuation.getOrElse(Seq.empty)
    val fullPayload = optionalParams.updated("input", input)
    val encoded = requestBody.encode(fullPayload, get(responseFormat).orElse(getDefault(responseFormat)))
    new StringEntity(encoded, ContentType.APPLICATION_JSON)
  }

  override private[openai] def getOutputMessageText(outputColName: String): org.apache.spark.sql.Column = {
    val outputEntries = F.col(outputColName).getField("output")
    val lastOutputEntry = F.when(F.size(outputEntries) > 0, F.element_at(outputEntries, -1))
    val textValues = F.transform(lastOutputEntry.getField("content"), part => part.getField("text"))
    val definedTextValues = F.filter(textValues, text => text.isNotNull)
    F.when(F.size(definedTextValues) > 0, F.element_at(definedTextValues, 1))
  }

  private def outputEntries(outputRow: Row): Seq[Row] = {
    Option(outputRow).flatMap(r => Option(r.getAs[Seq[Row]]("output"))).getOrElse(Seq.empty)
  }

  private def lastOutputEntry(outputRow: Row): Option[Row] = {
    outputEntries(outputRow).lastOption
  }

  private def firstDefinedText(contentParts: Seq[Row]): Option[String] = {
    contentParts.iterator
      .flatMap(part => Option(part.getAs[String]("text")))
      .toSeq
      .headOption
  }

  private def lastOutputText(outputRow: Row): Option[String] = {
    lastOutputEntry(outputRow).flatMap { outputEntry =>
      firstDefinedText(Option(outputEntry.getAs[Seq[Row]]("content")).getOrElse(Seq.empty))
    }
  }

  override private[openai] def isContentFiltered(outputRow: Row): Boolean = {
    val completedEmpty = Option(outputRow).exists { row =>
      row.schema.fieldNames.contains("status") &&
        Option(row.getAs[String]("status")).contains("completed") &&
        Option(row.getAs[Seq[Row]]("output")).exists(_.isEmpty)
    }
    // A function call is a complete answer even when the response carries no message text.
    !completedEmpty && !OpenAIToolColumns.hasFunctionCall(outputRow) && lastOutputText(outputRow).isEmpty
  }

  override private[openai] def getFilterReason(outputRow: Row): String = {
    val incompleteReason = if (outputRow.schema.fieldNames.contains("incomplete_details")) {
      Option(outputRow.getAs[Row]("incomplete_details")).flatMap(row => Option(row.getAs[String]("reason")))
    } else {
      None
    }
    incompleteReason.orElse(lastOutputEntry(outputRow).iterator
      .flatMap(outputEntry => Option(outputEntry.getAs[String]("status")))
      .find(_.nonEmpty))
      .getOrElse("content_filtered_or_empty")
  }

  override def pyAdditionalMethods: String =
    super.pyAdditionalMethods + OpenAIToolPythonOverrides.ResponsesColumnMethods
}

object OpenAIResponses extends ComplexParamsReadable[OpenAIResponses] {
  private def runtimeType(value: Any): String = {
    Option(value).map(_.getClass.getSimpleName).getOrElse("null")
  }

  private def encodeStruct(value: Any, structType: StructType): Map[String, Any] = {
    value match {
      case row: Row =>
        if (row.length != structType.length) {
          throw new IllegalArgumentException("Struct content part does not match its declared schema")
        }
        structType.fields.zipWithIndex.flatMap { case (field, index) =>
          if (row.isNullAt(index)) {
            None
          } else {
            Some(field.name -> encodeStructuredValue(row.get(index), field.dataType))
          }
        }.toMap
      case other =>
        throw new IllegalArgumentException(
          s"Expected struct content part but found ${runtimeType(other)}")
    }
  }

  private def encodeArray(value: Any, elementType: DataType): Seq[Any] = {
    value match {
      case values: CollectionSeq[_] => values.map(encodeStructuredValue(_, elementType)).toSeq
      case values: Array[_] => values.toSeq.map(encodeStructuredValue(_, elementType))
      case other =>
        throw new IllegalArgumentException(
          s"Expected array content but found ${runtimeType(other)}")
    }
  }

  private def encodeMap(value: Any, valueType: DataType): Map[String, Any] = {
    value match {
      case values: scala.collection.Map[_, _] =>
        values.iterator.map {
          case (key: String, entryValue) => key -> encodeStructuredValue(entryValue, valueType)
          case _ => throw new IllegalArgumentException("Content part map keys must be strings")
        }.filter { case (_, entryValue) => entryValue != null }.toMap
      case other =>
        throw new IllegalArgumentException(
          s"Expected map content part but found ${runtimeType(other)}")
    }
  }

  private def encodeStructuredValue(value: Any, dataType: DataType): Any = {
    if (value == null) {
      null // scalastyle:ignore null
    } else {
      dataType match {
        case structType: StructType => encodeStruct(value, structType)
        case ArrayType(elementType, _) => encodeArray(value, elementType)
        case MapType(StringType, valueType, _) => encodeMap(value, valueType)
        case _: MapType =>
          throw new IllegalArgumentException("Content part map keys must have string type")
        case _ => value
      }
    }
  }

  private def invalidRoleError(messageIndex: Int): IllegalArgumentException = {
    new IllegalArgumentException(s"messages[$messageIndex].role must be a non-empty string")
  }

  private def validatedRole(message: Row, messageIndex: Int): String = {
    val roleIndex = message.schema.fieldNames.indexOf("role")
    if (roleIndex < 0 || roleIndex >= message.length ||
        message.schema.fields(roleIndex).dataType != StringType || message.isNullAt(roleIndex)) {
      throw invalidRoleError(messageIndex)
    }
    message.get(roleIndex) match {
      case role: String if role.trim.nonEmpty => role
      case _ => throw invalidRoleError(messageIndex)
    }
  }

  private def encodedMessageContent(message: Row, messageIndex: Int): Any = {
    val contentIndex = message.schema.fieldNames.indexOf("content")
    if (contentIndex < 0 || contentIndex >= message.length) {
      throw new IllegalArgumentException(
        s"messages[$messageIndex].content must be a string or an array of content part objects")
    }

    message.schema.fields(contentIndex).dataType match {
      case StringType =>
        if (message.isNullAt(contentIndex)) {
          null // scalastyle:ignore null
        } else {
          message.get(contentIndex) match {
            case text: String => text
            case _ =>
              throw new IllegalArgumentException(s"messages[$messageIndex].content must be a string")
          }
        }
      case arrayType: ArrayType =>
        if (message.isNullAt(contentIndex)) {
          throw new IllegalArgumentException(
            s"messages[$messageIndex].content must be an array of content part objects")
        }
        encodeStructuredValue(message.get(contentIndex), arrayType)
      case other =>
        throw new IllegalArgumentException(
          s"messages[$messageIndex].content has unsupported type ${other.typeName}")
    }
  }

  private def encodeResponseMessage(message: Row, messageIndex: Int): Map[String, Any] = {
    if (message == null) {
      throw new IllegalArgumentException(s"messages[$messageIndex] must be an object")
    }
    Map(
      "role" -> validatedRole(message, messageIndex),
      "content" -> encodedMessageContent(message, messageIndex)
    )
  }

  private def encodeResponsesMessages(messages: Seq[Row]): Seq[Map[String, Any]] = {
    messages.zipWithIndex.map { case (message, messageIndex) =>
      encodeResponseMessage(message, messageIndex)
    }
  }

  private def requireOnlyFields(part: Map[String, Any], allowed: Set[String], location: String): Unit = {
    if ((part.keySet -- allowed).nonEmpty) {
      throw new IllegalArgumentException(s"$location contains unsupported fields")
    }
  }

  private def requireNonEmptyString(value: Any, errorMessage: String): Unit = {
    value match {
      case text: String if text.trim.nonEmpty =>
      case _ => throw new IllegalArgumentException(errorMessage)
    }
  }

  private def validateInputTextPart(part: Map[String, Any], location: String): Unit = {
    requireOnlyFields(part, Set("type", "text", "prompt_cache_breakpoint"), location)
    part.get("text") match {
      case Some(_: String) =>
      case _ => throw new IllegalArgumentException(s"$location requires a string 'text' field")
    }
  }

  private def validateInputImagePart(part: Map[String, Any], location: String): Unit = {
    requireOnlyFields(part, Set("type", "image_url", "file_id", "detail", "prompt_cache_breakpoint"), location)
    val imageUrlDefined = part.get("image_url").exists { value =>
      requireNonEmptyString(value, s"$location requires a non-empty string 'image_url' or 'file_id' field")
      true
    }
    val fileIdDefined = part.get("file_id").exists { value =>
      requireNonEmptyString(value, s"$location requires a non-empty string 'image_url' or 'file_id' field")
      true
    }
    if (!imageUrlDefined && !fileIdDefined) {
      throw new IllegalArgumentException(
        s"$location requires a non-empty string 'image_url' or 'file_id' field")
    }
    part.get("detail").foreach(value =>
      requireNonEmptyString(value, s"$location 'detail' must be a non-empty string when provided"))
  }

  private def validateInputFilePart(part: Map[String, Any], location: String): Unit = {
    requireOnlyFields(part, Set("type", "file_data", "file_id", "filename", "prompt_cache_breakpoint"), location)
    val fileDataDefined = part.get("file_data").exists { value =>
      requireNonEmptyString(value, s"$location requires a non-empty string 'file_data' or 'file_id' field")
      true
    }
    val fileIdDefined = part.get("file_id").exists { value =>
      requireNonEmptyString(value, s"$location requires a non-empty string 'file_data' or 'file_id' field")
      true
    }
    if (!fileDataDefined && !fileIdDefined) {
      throw new IllegalArgumentException(
        s"$location requires a non-empty string 'file_data' or 'file_id' field")
    }
    part.get("filename").foreach(value =>
      requireNonEmptyString(value, s"$location 'filename' must be a non-empty string when provided"))
  }

  private def validateContentPart(part: Any, messageIndex: Int, partIndex: Int): Unit = {
    val location = s"messages[$messageIndex].content[$partIndex]"
    val fields = part match {
      case values: scala.collection.Map[_, _] =>
        values.asInstanceOf[scala.collection.Map[String, Any]].toMap
      case _ => throw new IllegalArgumentException(s"$location must be an object")
    }

    OpenAIJsonUtils.validatePromptCacheBreakpoint(fields, location)
    fields.get("type") match {
      case Some("input_text") => validateInputTextPart(fields, location)
      case Some("input_image") => validateInputImagePart(fields, location)
      case Some("input_file") => validateInputFilePart(fields, location)
      case Some(value: String) if value.trim.nonEmpty =>
        throw new IllegalArgumentException(
          s"$location has an unsupported type; supported types are 'input_text', 'input_image', and 'input_file'")
      case _ => throw new IllegalArgumentException(s"$location requires a non-empty string 'type' field")
    }
  }

  private def contentItems(value: Any, messageIndex: Int): CollectionSeq[Any] = {
    val items = value match {
      case values: CollectionSeq[_] => values
      case values: Array[_] => values.toSeq
      case _ =>
        throw new IllegalArgumentException(
          s"messages[$messageIndex].content must be an array of content part objects")
    }
    if (items.isEmpty) {
      throw new IllegalArgumentException(s"messages[$messageIndex].content must not be empty")
    }
    items
  }

  private def validateEncodedMessage(message: Map[String, Any], messageIndex: Int): Unit = {
    message.get("role") match {
      case Some(role: String) if role.trim.nonEmpty =>
      case _ =>
        throw new IllegalArgumentException(s"messages[$messageIndex].role must be a non-empty string")
    }

    message.get("content") match {
      case Some(_: String) =>
      case Some(null) => // scalastyle:ignore null
        throw new IllegalArgumentException(
          s"messages[$messageIndex].content must be a string or an array of content part objects")
      case Some(content) =>
        contentItems(content, messageIndex).zipWithIndex.foreach {
          case (part, partIndex) => validateContentPart(part, messageIndex, partIndex)
        }
      case _ =>
        throw new IllegalArgumentException(
          s"messages[$messageIndex].content must be a string or an array of content part objects")
    }
  }

  private def validateMessages(messages: CollectionSeq[Row]): Unit = {
    if (messages.isEmpty) {
      throw new IllegalArgumentException("messages must not be empty")
    }
    messages.zipWithIndex.foreach { case (message, messageIndex) =>
      if (message == null) {
        throw new IllegalArgumentException(s"messages[$messageIndex] must be an object")
      }
      val encoded = encodeResponseMessage(message, messageIndex)
      validateEncodedMessage(encoded, messageIndex)
    }
  }

  private def structuredMessageValidationError(messages: CollectionSeq[Row]): Option[String] = {
    Option(messages).flatMap { messageRows =>
      try {
        validateMessages(messageRows)
        None
      } catch {
        case e: IllegalArgumentException => Some(e.getMessage)
      }
    }
  }

  private[services] def requestMessages(messages: Seq[Row]): Seq[Map[String, Any]] = {
    encodeResponsesMessages(messages)
      .zipWithIndex
      .map { case (message, messageIndex) =>
        validateEncodedMessage(message, messageIndex)
        message
      }
      .map(_.filter { case (_, value) => value != null })
      .map { m =>
        // Responses accepts string content as typed parts; replayed assistant text must be output_text.
        m.get("content") match {
          case Some(s: String) =>
            val partType = if (m.get("role").contains("assistant")) "output_text" else "input_text"
            m.updated("content", Seq(Map("type" -> partType, "text" -> s)))
          case _ => m
        }
      }
  }

}
