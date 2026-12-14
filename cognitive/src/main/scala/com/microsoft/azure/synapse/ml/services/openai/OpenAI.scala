// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.codegen.GenerationUtils
import com.microsoft.azure.synapse.ml.fabric.{FabricClient, OpenAIFabricSetting}
import com.microsoft.azure.synapse.ml.logging.common.PlatformDetails
import com.microsoft.azure.synapse.ml.param.AnyJsonFormat.anyFormat
import com.microsoft.azure.synapse.ml.param.{GlobalKey, GlobalParams, ServiceParam}
import com.microsoft.azure.synapse.ml.services._
import org.apache.spark.ml.{ComplexParamsWritable, PipelineModel}
import org.apache.spark.ml.param.{Param, Params}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import spray.json.DefaultJsonProtocol._
import spray.json._

import java.util.Locale
import scala.collection.immutable.ListMap
import scala.language.existentials

trait HasMessagesInput extends Params {
  val messagesCol: Param[String] = new Param[String](
    this, "messagesCol", "The column of messages to send to the OpenAI service. " +
      "The column should have type Array(Struct(role: String, content: String or Array of content parts)). " +
      "Chat Completions structured parts match either {\"type\":\"text\",\"text\":\"...\"} or " +
      "{\"type\":\"image_url\",\"image_url\":{\"url\":\"...\",\"detail\":\"...\"}}; image detail is optional. " +
      "Responses structured parts match {\"type\":\"input_text\",\"text\":\"...\"}, " +
      "{\"type\":\"input_image\",\"image_url\":\"...\",\"detail\":\"...\"} (or use file_id), or " +
      "{\"type\":\"input_file\",\"file_data\":\"...\",\"filename\":\"...\"} (or use file_id instead of file_data); " +
      "image detail and filename are optional. " +
      "Non-null prompt_cache_breakpoint values must be objects in a nested struct content schema. " +
      "Breakpoint contents must be JSON-compatible: numbers must be finite, and dates, timestamps " +
      "and binary values are unsupported. Invalid breakpoint contents produce local per-row errors " +
      "without sending HTTP requests.")

  def getMessagesCol: String = $(messagesCol)

  def setMessagesCol(v: String): this.type = set(messagesCol, v)

  protected def validatePromptCacheBreakpoint(part: Map[String, Any], location: String): Unit =
    OpenAIJsonUtils.validatePromptCacheBreakpoint(part, location)
}

private[openai] object OpenAIJsonUtils {
  def validatePromptCacheBreakpoint(part: Map[String, Any], location: String): Unit = {
    part.get("prompt_cache_breakpoint").foreach {
      case marker: scala.collection.Map[_, _] =>
        val markerLocation = s"$location.prompt_cache_breakpoint"
        val normalized = OpenAIJsonUtils.normalizeValue(marker, markerLocation)
        try {
          anyFormat.write(normalized)
        } catch {
          case e: IllegalArgumentException =>
            throw new IllegalArgumentException(
              s"$markerLocation must contain only JSON-compatible values: ${e.getMessage}", e)
        }
      case _ =>
        throw new IllegalArgumentException(
          s"$location.prompt_cache_breakpoint must be an object; use a nested struct content schema")
    }
  }

  def normalizeValue(value: Any, paramName: String): Any = value match {
    case number: Double =>
      require(java.lang.Double.isFinite(number), s"$paramName numbers must be finite.")
      number
    case number: Float =>
      require(java.lang.Float.isFinite(number), s"$paramName numbers must be finite.")
      number
    case row: Row =>
      ListMap(row.schema.fieldNames.zip(row.toSeq.map(normalizeValue(_, paramName))): _*)
    case values: scala.collection.Map[_, _] =>
      ListMap(values.iterator.map { case (key, entry) => key -> normalizeValue(entry, paramName) }.toSeq: _*)
    case values: scala.collection.Seq[_] => values.map(normalizeValue(_, paramName)).toSeq
    case other => other
  }
}

case object OpenAIDeploymentNameKey extends GlobalKey[Either[String, String]]
case object OpenAIEmbeddingDeploymentNameKey extends GlobalKey[Either[String, String]]

private[services] object OpenAIEndpointUtils {
  def stripTrailingSlashes(value: String): String = value.replaceAll("/+$", "")

  private def withoutQueryOrFragment(value: String): String = {
    val stopAt = Seq(value.indexOf("?"), value.indexOf("#")).filter(_ >= 0) match {
      case Seq() => value.length
      case indexes => indexes.min
    }
    value.take(stopAt)
  }

  def appendPath(baseUrl: String, path: String): String = {
    val separator = if (baseUrl.endsWith("/")) "" else "/"
    baseUrl + separator + path.stripPrefix("/")
  }

  def isV1BaseUrl(baseUrl: String): Boolean = {
    stripTrailingSlashes(withoutQueryOrFragment(baseUrl))
      .toLowerCase(Locale.ROOT)
      .endsWith("/v1")
  }
}

private[openai] object OpenAIColumnUtils {
  private def namesMatch(left: String, right: String): Boolean =
    SQLConf.get.resolver(left, right)

  def validateDistinctColumns(columns: (String, String)*): Unit = {
    columns.combinations(2).foreach { pair =>
      val (leftParam, leftName) = pair.head
      val (rightParam, rightName) = pair(1)
      require(
        !namesMatch(leftName, rightName),
        s"$leftParam '$leftName' must be different from $rightParam '$rightName'"
      )
    }
  }

  private def existingColumn(df: DataFrame, configuredName: String): Option[String] =
    df.columns.find(columnName => namesMatch(columnName, configuredName))

  def findField(schema: StructType, configuredName: String): Option[StructField] =
    schema.fields.find(field => namesMatch(field.name, configuredName))

  def hasColumn(schema: StructType, configuredName: String): Boolean =
    findField(schema, configuredName).isDefined

  def resolvedColumnName(df: DataFrame, configuredName: String): String =
    existingColumn(df, configuredName).getOrElse(configuredName)

  def existingColumnOfType(
      df: DataFrame,
      configuredName: String,
      expectedType: DataType
  ): Option[String] =
    existingColumn(df, configuredName)
      .filter(columnName => df.schema(columnName).dataType == expectedType)

  def replaceOrAppendField(schema: StructType, replacement: StructField): StructType = {
    if (schema.fields.exists(field => namesMatch(field.name, replacement.name))) {
      StructType(schema.fields.map { field =>
        if (namesMatch(field.name, replacement.name)) replacement else field
      })
    } else {
      StructType(schema.fields :+ replacement)
    }
  }

  def findUnusedColumnName(prefix: String)(columnNames: Set[String]): String = {
    val candidates = Iterator(prefix) ++ Iterator.from(1).map(index => s"${prefix}_$index")
    candidates.dropWhile(candidate => columnNames.exists(namesMatch(_, candidate))).next()
  }
}

trait HasOpenAISharedParams extends HasServiceParams with HasAPIVersion {

  val deploymentName = new ServiceParam[String](
    this, "deploymentName", "The name of the deployment", isRequired = false)

  GlobalParams.registerParam(deploymentName, OpenAIDeploymentNameKey)

  def getDeploymentName: String = getScalarParam(deploymentName)

  def setDeploymentName(v: String): this.type = setScalarParam(deploymentName, v)

  def getDeploymentNameCol: String = getVectorParam(deploymentName)

  def setDeploymentNameCol(v: String): this.type = setVectorParam(deploymentName, v)

  val user: ServiceParam[String] = new ServiceParam[String](
    this, "user",
    "The ID of the end-user, for use in tracking and rate-limiting.",
    isRequired = false)

  def getUser: String = getScalarParam(user)

  def setUser(v: String): this.type = setScalarParam(user, v)

  def getUserCol: String = getVectorParam(user)

  def setUserCol(v: String): this.type = setVectorParam(user, v)

}

trait HasOpenAIEmbeddingParams extends HasOpenAISharedParams with HasAPIVersion {

  val dimensions: ServiceParam[Int] = new ServiceParam[Int](
    this, "dimensions", "Number of dimensions for output embeddings.", isRequired = false)

  def getDimensions: Int = getScalarParam(dimensions)

  def setDimensions(value: Int): this.type = setScalarParam(dimensions, value)

  private[ml] def getOptionalParams(r: Row): Map[String, Any] = {
    Seq(
      dimensions
    ).flatMap(param =>
      getValueOpt(r, param).map(v => (GenerationUtils.camelToSnake(param.name), v))
    ).toMap
  }
}

case object OpenAITemperatureKey extends GlobalKey[Either[Double, String]]
case object OpenAISeedKey extends GlobalKey[Either[Int, String]]
case object OpenAITopPKey extends GlobalKey[Either[Double, String]]
case object OpenAIVerbosityKey extends GlobalKey[Either[String, String]]
case object OpenAIReasoningEffortKey extends GlobalKey[Either[String, String]]
case object OpenAIApiTypeKey extends GlobalKey[String]

// scalastyle:off number.of.methods
trait HasOpenAITextParams extends HasOpenAISharedParams with ComplexParamsWritable {
  override def paramsWithImplicitDefaults: Set[Param[_]] = super.paramsWithImplicitDefaults + deploymentName

  @deprecated("Use maxCompletionTokens instead - max_tokens is rejected by reasoning models", "1.0.16")
  val maxTokens: ServiceParam[Int] = new ServiceParam[Int](
    this, "maxTokens",
    "The maximum number of tokens to generate. Has minimum of 0." +
      " Deprecated: use maxCompletionTokens for compatibility with reasoning models.",
    isRequired = false) {
    override val payloadName: String = "max_tokens"
  }

  @deprecated("Use setMaxCompletionTokens instead", "1.0.16")
  def getMaxTokens: Int = getScalarParam(maxTokens)

  @deprecated("Use setMaxCompletionTokens instead", "1.0.16")
  def setMaxTokens(v: Int): this.type = setScalarParam(maxTokens, v)

  @deprecated("Use setMaxCompletionTokensCol instead", "1.0.16")
  def getMaxTokensCol: String = getVectorParam(maxTokens)

  @deprecated("Use setMaxCompletionTokensCol instead", "1.0.16")
  def setMaxTokensCol(v: String): this.type = setVectorParam(maxTokens, v)

  val maxCompletionTokens: ServiceParam[Int] = new ServiceParam[Int](
    this, "maxCompletionTokens",
    "The maximum number of completion tokens to generate. Has minimum of 0." +
      " Works with both reasoning and non-reasoning models." +
      " Sent as max_completion_tokens for chat completions," +
      " and max_output_tokens for responses API.",
    isRequired = false) {
    override val payloadName: String = "max_completion_tokens"
  }

  def getMaxCompletionTokens: Int = getScalarParam(maxCompletionTokens)

  def setMaxCompletionTokens(v: Int): this.type = setScalarParam(maxCompletionTokens, v)

  def getMaxCompletionTokensCol: String = getVectorParam(maxCompletionTokens)

  def setMaxCompletionTokensCol(v: String): this.type = setVectorParam(maxCompletionTokens, v)

  val temperature: ServiceParam[Double] = new ServiceParam[Double](
    this, "temperature",
    "What sampling temperature to use. Higher values means the model will take more risks." +
      " Try 0.9 for more creative applications, and 0 (argmax sampling) for ones with a well-defined answer." +
      " We generally recommend using this or `top_p` but not both. Minimum of 0 and maximum of 2 allowed.",
    isRequired = false)

  GlobalParams.registerParam(temperature, OpenAITemperatureKey)

  def getTemperature: Double = getScalarParam(temperature)

  def setTemperature(v: Double): this.type = setScalarParam(temperature, v)

  def getTemperatureCol: String = getVectorParam(temperature)

  def setTemperatureCol(v: String): this.type = setVectorParam(temperature, v)

  val stop: ServiceParam[String] = new ServiceParam[String](
    this, "stop",
    "A sequence which indicates the end of the current document.",
    isRequired = false)

  def getStop: String = getScalarParam(stop)

  def setStop(v: String): this.type = setScalarParam(stop, v)

  def getStopCol: String = getVectorParam(stop)

  def setStopCol(v: String): this.type = setVectorParam(stop, v)

  val topP: ServiceParam[Double] = new ServiceParam[Double](
    this, "topP",
    "An alternative to sampling with temperature, called nucleus sampling, where the model considers the" +
      " results of the tokens with top_p probability mass." +
      " So 0.1 means only the tokens comprising the top 10 percent probability mass are considered." +
      " We generally recommend using this or `temperature` but not both." +
      " Minimum of 0 and maximum of 1 allowed.",
    isRequired = false) {
    override val payloadName: String = "top_p"
  }

  GlobalParams.registerParam(topP, OpenAITopPKey)

  def getTopP: Double = getScalarParam(topP)

  def setTopP(v: Double): this.type = setScalarParam(topP, v)

  def getTopPCol: String = getVectorParam(topP)

  def setTopPCol(v: String): this.type = setVectorParam(topP, v)

  val n: ServiceParam[Int] = new ServiceParam[Int](
    this, "n",
    "How many snippets to generate for each prompt. Minimum of 1 and maximum of 128 allowed.",
    isRequired = false)

  def getN: Int = getScalarParam(n)

  def setN(v: Int): this.type = setScalarParam(n, v)

  def getNCol: String = getVectorParam(n)

  def setNCol(v: String): this.type = setVectorParam(n, v)

  val logProbs: ServiceParam[Int] = new ServiceParam[Int](
    this, "logProbs",
    "Include the log probabilities on the `logprobs` most likely tokens, as well the chosen tokens." +
      " So for example, if `logprobs` is 10, the API will return a list of the 10 most likely tokens." +
      " If `logprobs` is 0, only the chosen tokens will have logprobs returned." +
      " For Chat and Responses, this legacy count enables log probabilities and is sent as top_logprobs." +
      " Prefer logProbsEnabled and topLogProbs on those APIs. Model-specific limits are provider-validated.",
    isRequired = false) {
    override val payloadName: String = "logprobs"
  }

  def getLogProbs: Int = getScalarParam(logProbs)

  def setLogProbs(v: Int): this.type = setScalarParam(logProbs, v)

  def getLogProbsCol: String = getVectorParam(logProbs)

  def setLogProbsCol(v: String): this.type = setVectorParam(logProbs, v)

  val echo: ServiceParam[Boolean] = new ServiceParam[Boolean](
    this, "echo",
    "Echo back the prompt in addition to the completion",
    isRequired = false)

  def getEcho: Boolean = getScalarParam(echo)

  def setEcho(v: Boolean): this.type = setScalarParam(echo, v)

  def getEchoCol: String = getVectorParam(echo)

  def setEchoCol(v: String): this.type = setVectorParam(echo, v)

  val cacheLevel: ServiceParam[Int] = new ServiceParam[Int](
    this, "cacheLevel",
    "can be used to disable any server-side caching, 0=no cache, 1=prompt prefix enabled, 2=full cache",
    isRequired = false) {
    override val payloadName: String = "cache_level"
  }

  def getCacheLevel: Int = getScalarParam(cacheLevel)

  def setCacheLevel(v: Int): this.type = setScalarParam(cacheLevel, v)

  def getCacheLevelCol: String = getVectorParam(cacheLevel)

  def setCacheLevelCol(v: String): this.type = setVectorParam(cacheLevel, v)

  val promptCacheOptions: ServiceParam[Map[String, Any]] = new ServiceParam[Map[String, Any]](
    this, "promptCacheOptions",
    "Optional prompt_cache_options request object. Values are forwarded to the service, which determines " +
      "supported modes, lifetimes and model availability. Unset options preserve service defaults. " +
      "Values must be JSON-compatible; non-finite numbers, dates, timestamps, binary and non-string " +
      "object keys are not supported. " +
      "Explicit mode requires prompt_cache_breakpoint markers in message content to use caching.",
    isValid = {
      case Left(value) => normalizeCacheOptionValue(value); true
      case Right(_) => true
    },
    isRequired = false) {
    override val payloadName: String = "prompt_cache_options"
  }

  def getPromptCacheOptions: Map[String, Any] = getScalarParam(promptCacheOptions)

  def setPromptCacheOptions(v: Map[String, Any]): this.type = setScalarParam(promptCacheOptions, v)

  def getPromptCacheOptionsCol: String = getVectorParam(promptCacheOptions)

  def setPromptCacheOptionsCol(v: String): this.type = setVectorParam(promptCacheOptions, v)

  protected def normalizeCacheOptionValue(value: Any): Any =
    normalizeCacheOptionValue(value, "promptCacheOptions")

  protected def normalizeCacheOptionValue(value: Any, paramName: String): Any =
    OpenAIJsonUtils.normalizeValue(value, paramName)

  val presencePenalty: ServiceParam[Double] = new ServiceParam[Double](
    this, "presencePenalty",
    "How much to penalize new tokens based on their existing frequency in the text so far." +
      " Decreases the likelihood of the model to repeat the same line verbatim. Has minimum of -2 and maximum of 2.",
    isRequired = false) {
    override val payloadName: String = "presence_penalty"
  }

  def getPresencePenalty: Double = getScalarParam(presencePenalty)

  def setPresencePenalty(v: Double): this.type = setScalarParam(presencePenalty, v)

  def getPresencePenaltyCol: String = getVectorParam(presencePenalty)

  def setPresencePenaltyCol(v: String): this.type = setVectorParam(presencePenalty, v)

  val frequencyPenalty: ServiceParam[Double] = new ServiceParam[Double](
    this, "frequencyPenalty",
    "How much to penalize new tokens based on whether they appear in the text so far." +
      " Increases the likelihood of the model to talk about new topics.",
    isRequired = false) {
    override val payloadName: String = "frequency_penalty"
  }

  def getFrequencyPenalty: Double = getScalarParam(frequencyPenalty)

  def setFrequencyPenalty(v: Double): this.type = setScalarParam(frequencyPenalty, v)

  def getFrequencyPenaltyCol: String = getVectorParam(frequencyPenalty)

  def setFrequencyPenaltyCol(v: String): this.type = setVectorParam(frequencyPenalty, v)

  val bestOf: ServiceParam[Int] = new ServiceParam[Int](
    this, "bestOf",
    "How many generations to create server side, and display only the best." +
      " Will not stream intermediate progress if best_of > 1. Has maximum value of 128.",
    isRequired = false) {
    override val payloadName: String = "best_of"
  }

  def getBestOf: Int = getScalarParam(bestOf)

  def setBestOf(v: Int): this.type = setScalarParam(bestOf, v)

  def getBestOfCol: String = getVectorParam(bestOf)

  def setBestOfCol(v: String): this.type = setVectorParam(bestOf, v)

  val seed: ServiceParam[Int] = new ServiceParam[Int](
    this, "seed",
    "If specified, OpenAI will make a best effort to sample deterministically," +
      " such that repeated requests with the same seed and parameters should return the same result." +
      " Determinism is not guaranteed, and you should refer to the system_fingerprint response parameter" +
      " to monitor changes in the backend.",
    isRequired = false)

  GlobalParams.registerParam(seed, OpenAISeedKey)

  def getSeed: Int = getScalarParam(seed)
  def setSeed(v: Int): this.type = setScalarParam(seed, v)
  def getSeedCol: String = getVectorParam(seed)
  def setSeedCol(v: String): this.type = setVectorParam(seed, v)

  val verbosity: ServiceParam[String] = new ServiceParam[String](
    this, "verbosity",
    "Verbosity level hint for the model. Accepts 'low','medium','high' or any user-provided string.",
    isRequired = false) {
    override val payloadName: String = "verbosity"
  }

  GlobalParams.registerParam(verbosity, OpenAIVerbosityKey)

  def getVerbosity: String = getScalarParam(verbosity)
  def setVerbosity(v: String): this.type = setScalarParam(verbosity, v)
  def getVerbosityCol: String = getVectorParam(verbosity)
  def setVerbosityCol(v: String): this.type = setVectorParam(verbosity, v)

  val reasoningEffort: ServiceParam[String] = new ServiceParam[String](
    this, "reasoningEffort",
    "Reasoning effort hint for the model. Accepts 'none','minimal','low','medium','high','xhigh' or any user string.",
    isRequired = false) {
    override val payloadName: String = "reasoning_effort"
  }

  GlobalParams.registerParam(reasoningEffort, OpenAIReasoningEffortKey)

  def getReasoningEffort: String = getScalarParam(reasoningEffort)
  def setReasoningEffort(v: String): this.type = setScalarParam(reasoningEffort, v)
  def getReasoningEffortCol: String = getVectorParam(reasoningEffort)
  def setReasoningEffortCol(v: String): this.type = setVectorParam(reasoningEffort, v)

  private[openai] val sharedTextParams: Seq[ServiceParam[_]] = Seq(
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
    seed,
    verbosity,
    reasoningEffort
  )

  private[ml] def getOptionalParams(r: Row): Map[String, Any] = {
    sharedTextParams.flatMap { param =>
      getValueOpt(r, param).map { value =>
        param.payloadName -> (if (param == promptCacheOptions) normalizeCacheOptionValue(value) else value)
      }
    }.toMap
  }

  /** Resolve maxTokens / maxCompletionTokens into a single (wireKey -> value) entry.
   *  Errors if both are set. Returns an empty map if neither is set. */
  protected def resolveMaxTokens(params: Map[String, Any],
                                 wireKey: String): Map[String, Any] = {
    val hasLegacy = params.contains("max_tokens")
    val hasModern = params.contains("max_completion_tokens")
    require(!(hasLegacy && hasModern),
      "Cannot set both maxTokens (deprecated) and maxCompletionTokens. Use maxCompletionTokens only.")
    if (hasModern) {
      (params - "max_completion_tokens").updated(wireKey, params("max_completion_tokens"))
    } else if (hasLegacy) {
      (params - "max_tokens").updated(wireKey, params("max_tokens"))
    } else {
      params
    }
  }
}
// scalastyle:on number.of.methods

trait HasRAIContentFilter {
  /**
   * Determines if the content in the output row was filtered by content safety
   * @param outputRow The output row from the API response
   * @return true if content was filtered, false otherwise
   */
  private[openai] def isContentFiltered(outputRow: Row): Boolean

  /**
   * Extracts the error/status reason from a filtered output row
   * @param outputRow The output row from the API response
   * @return The error reason (e.g., finish_reason or status)
   */
  private[openai] def getFilterReason(outputRow: Row): String
}

trait HasTextOutput {
  /**
   * Extract the text content from the output column for this specific API type
   */
  private[openai] def getOutputMessageText(outputColName: String): org.apache.spark.sql.Column

  /**
    * This one is used to convert messages from Rows
    * in both format of OpenAIMessage or OpenAICompositeMessage
    * to the format required by OpenAI API as a Map.
    *
    * @param messages
    * @return
    */
  private[openai] def encodeMessagesToMap(messages: Seq[Row]): Seq[Map[String, Any]] = {
    messages.map { row =>
      val role = row.getAs[String]("role")
      val contentField = row.schema.fieldIndex("content")
      val contentType = row.schema.fields(contentField).dataType

      val content = contentType.typeName match {
        case "string" =>
          // OpenAIMessage: content is a String
          row.getAs[String]("content")
        case "array" =>
          // OpenAICompositeMessage: content is Seq[Map[String, Any]]
          val rawContent = row.getAs[scala.collection.Seq[Map[String, Any]]]("content")
          rawContent.map(_.map { case (k, v) => k.toString -> v })
        case other =>
          throw new IllegalArgumentException(s"Unsupported content type: $other")
      }

      Map(
        "role" -> role,
        "content" -> content
      )
    }
  }
}


abstract class OpenAIServicesBase(override val uid: String) extends CognitiveServicesBase(uid: String)
  with HasOpenAISharedParams with OpenAIFabricSetting {
  override def paramsWithImplicitDefaults: Set[Param[_]] = super.paramsWithImplicitDefaults + handler

  setDefault(timeout -> 360.0)

  override def setUrl(value: String): this.type = set(url, value)

  protected[openai] def isOpenAIV1BaseUrl: Boolean =
    get(url).orElse(getDefault(url)).exists(OpenAIEndpointUtils.isV1BaseUrl)

  protected[openai] def endpointUrl(path: String): String = OpenAIEndpointUtils.appendPath(getUrl, path)

  protected[openai] def withV1DeploymentModel(params: Map[String, Any], row: Row): Map[String, Any] = {
    if (isOpenAIV1BaseUrl && !params.contains("model")) {
      params.updated("model", getValue(row, deploymentName))
    } else {
      params
    }
  }

  private def warnIfV1ApiVersionConfigured(): Unit = {
    if (isOpenAIV1BaseUrl && (get(apiVersion).nonEmpty || GlobalParams.getParam(apiVersion).nonEmpty)) {
      logWarning(
        "apiVersion is ignored when the OpenAI URL is a v1 base URL. " +
          "Remove apiVersion or use a non-v1 endpoint.")
    }
  }

  override protected def getUrlParams: Array[ServiceParam[_]] = {
    val params = super.getUrlParams
    if (isOpenAIV1BaseUrl) {
      warnIfV1ApiVersionConfigured()
      params.filterNot(_.name == apiVersion.name)
    } else {
      params
    }
  }

  protected[openai] def usingDefaultOpenAIEndpoint: Boolean = {
    getUrl == FabricClient.MLWorkloadEndpointML + "/cognitive/openai/"
  }

  protected[openai] def runningOnFabric: Boolean = PlatformDetails.runningOnFabric()

  override protected def getInternalTransformer(schema: StructType): PipelineModel = {
    if (runningOnFabric && usingDefaultOpenAIEndpoint) {
      assertModelStatus(getDeploymentName)
    }
    super.getInternalTransformer(schema)
  }
}

private[services] object OpenAIFabricModelStatus extends OpenAIFabricSetting

private[services] object OpenAIFabricHeaders {
  lazy val Values: Map[String, String] = build(PlatformDetails.FabricRuntime)

  def merge(headers: Option[Map[String, String]]): Map[String, String] = {
    val remaining = headers.map(ServiceAuthHeaders.sanitizeHeaderMap).getOrElse(Map.empty)
      .filterNot { case (name, _) => Values.keys.exists(_.equalsIgnoreCase(name)) }
    remaining ++ Values
  }

  private[openai] def build(runtime: String): Map[String, String] = Map(
    "X-Taxonomy-TrafficType" -> "Background",
    "X-Llm-Service-Tier" -> "flex",
    "X-Taxonomy-ExtendedProperties" ->
      Map(
        "feature" -> "synapseml",
        "runtime" -> runtime
      ).toJson.compactPrint
  )
}

trait HasOpenAIFabricHeaders extends HasCognitiveServiceInput {
  self: OpenAIServicesBase =>

  private def usingImplicitFabricEndpoint: Boolean = {
    val hasCustomUrlRoot = get(customUrlRoot).nonEmpty
    runningOnFabric && usingDefaultOpenAIEndpoint && !hasCustomUrlRoot
  }

  override protected def supportsImplicitFabricAuthRetry: Boolean = usingImplicitFabricEndpoint

  abstract override protected def getFabricFallbackAuthHeader(row: Row): Option[String] = {
    if (usingImplicitFabricEndpoint) {
      super.getFabricFallbackAuthHeader(row)
    } else {
      None
    }
  }

  abstract override protected def getCustomHeaders(row: Row): Option[Map[String, String]] = {
    val headers = super.getCustomHeaders(row)
    if (usingImplicitFabricEndpoint) {
      // SynapseML owns the complete workload classification on its implicit Fabric endpoint.
      Some(OpenAIFabricHeaders.merge(headers))
    } else {
      headers
    }
  }
}
