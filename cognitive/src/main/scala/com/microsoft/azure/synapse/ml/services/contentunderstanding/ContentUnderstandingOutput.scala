// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.build.BuildInfo
import com.microsoft.azure.synapse.ml.core.schema.DatasetExtensions
import com.microsoft.azure.synapse.ml.io.http.ErrorUtils
import com.microsoft.azure.synapse.ml.param.ServiceParam
import com.microsoft.azure.synapse.ml.services.ServiceAuthHeaders
import com.microsoft.azure.synapse.ml.services.ai.AIPromptStorageCodec
import com.microsoft.azure.synapse.ml.services.durable.{
  DurableLedger, DurableRunManifest, DurableRunSpec, DurableRunStore, DurableSchemaCodec}
import org.apache.spark.SparkConf
import org.apache.spark.ml.PipelineStage
import org.apache.spark.ml.param.{IntParam, Param, ParamValidators}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.monotonically_increasing_id
import org.apache.spark.sql.types.{DataType, LongType, StructField, StructType}
import spray.json._

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.{Locale, UUID}

/** Counts for a durable ContentUnderstanding run, read without service calls.
  *
  * `submittedCount` counts documents with a saved submission (an operation handle or a final response) and
  * `committedCount` counts documents with a saved final result. `isComplete` means every document has a saved
  * result; `allSucceeded` also requires no row errors. Both are count-based: the last result can be saved while
  * `state` is still `running` and an owner remains. Neither flag proves that a stopped application has quiesced.
  */
case class ContentUnderstandingOutputStatus(formatVersion: Int,
                                            runId: String,
                                            state: String,
                                            inputCount: Long,
                                            submittedCount: Long,
                                            committedCount: Long,
                                            pendingCount: Long,
                                            rowErrorCount: Long,
                                            ownerToken: Option[String],
                                            resultsVersion: Long) {
  def isComplete: Boolean = pendingCount == 0L
  def allSucceeded: Boolean = isComplete && rowErrorCount == 0L

  def toJson: String = JsObject(
    "formatVersion" -> JsNumber(formatVersion), "runId" -> JsString(runId), "state" -> JsString(state),
    "inputCount" -> JsNumber(inputCount), "submittedCount" -> JsNumber(submittedCount),
    "committedCount" -> JsNumber(committedCount), "pendingCount" -> JsNumber(pendingCount),
    "rowErrorCount" -> JsNumber(rowErrorCount), "ownerToken" -> ownerToken.map(JsString(_)).getOrElse(JsNull),
    "resultsVersion" -> JsNumber(resultsVersion), "isComplete" -> JsBoolean(isComplete),
    "allSucceeded" -> JsBoolean(allSucceeded)).compactPrint

  override def toString: String = toJson
}

/** Resumable Delta output. Setting outputPath makes transform eager; see ContentUnderstandingOutput. */
trait HasContentUnderstandingOutput extends PipelineStage {
  self: ContentUnderstanding =>

  private val maximumOutputBatchSize = 100000
  private val defaultOutputBatchSize = 100

  val outputPath: Param[String] = new Param[String](this, "outputPath",
    "New or empty caller-owned Delta run directory. Makes transform eager and saves inputs, operation handles " +
      "and results so resume can continue without resubmitting saved operations. Requires analyze mode.")

  def setOutputPath(value: String): this.type = set(outputPath, value)

  def getOutputPath: String = $(outputPath)

  val outputBatchSize: IntParam = new IntParam(this, "outputBatchSize",
    "Maximum documents per durable Delta batch. Also bounds the operations in flight.",
    ParamValidators.inRange(1, maximumOutputBatchSize, lowerInclusive = true, upperInclusive = true))

  def setOutputBatchSize(value: Int): this.type = set(outputBatchSize, value)

  def getOutputBatchSize: Int = $(outputBatchSize)

  setDefault(outputBatchSize -> defaultOutputBatchSize)

  /** Continues the unowned durable run at outputPath and returns its output. Documents with a saved submission
    * are never submitted again; saved operation handles are polled with this stage's credentials.
    */
  def resume(spark: SparkSession): DataFrame = logVerb("resume", ContentUnderstandingOutput.resume(this, spark))

  /** With outputPath, the schema that transform, resume and loadOutput return: storage makes every field
    * nullable and drops source-only column metadata.
    */
  abstract override def transformSchema(schema: StructType): StructType = {
    val planned = super.transformSchema(schema)
    if (isDefined(outputPath)) ContentUnderstandingStorage.storageSchema(planned) else planned
  }

  private[contentunderstanding] def restoreOutputBindings(bindings: Map[String, String]): Unit =
    Seq(outputCol, errorCol).foreach { param =>
      val saved = bindings(param.name)
      if (isSet(param)) {
        require($(param) == saved, s"Explicit ${param.name} does not match the saved output binding.")
      } else {
        setDefault(param -> saved)
      }
    }
}

/** AIPrompt's stage-independent stored schema format, with diagnostics labeled for this stage. */
private[contentunderstanding] object ContentUnderstandingStorage extends DurableSchemaCodec {
  private def labeled[T](body: => T): T = try body catch {
    case error: IllegalArgumentException => throw new IllegalArgumentException(
      Option(error.getMessage).map(_.replace("AIPrompt", "ContentUnderstanding")).orNull, error)
  }

  def readSchema(json: String): StructType = labeled(AIPromptStorageCodec.readSchema(json))

  def nullable(dataType: DataType): DataType = AIPromptStorageCodec.nullable(dataType)

  def physical(dataType: DataType): DataType = AIPromptStorageCodec.physical(dataType)

  def schemaJson(schema: StructType): String = labeled(AIPromptStorageCodec.schemaJson(schema))

  def encode(frame: DataFrame, schema: StructType): DataFrame = labeled(AIPromptStorageCodec.encode(frame, schema))

  def decode(frame: DataFrame, schema: StructType): DataFrame = labeled(AIPromptStorageCodec.decode(frame, schema))

  def storageSchema(schema: StructType): StructType = labeled {
    AIPromptStorageCodec.validate(schema)
    AIPromptStorageCodec.validateFieldResolution(schema)
    AIPromptStorageCodec.durable(schema).asInstanceOf[StructType]
  }
}

/** ContentUnderstanding durable runs: the shared run format keyed by generated LONG row identifiers. */
private[contentunderstanding] object ContentUnderstandingDelta extends DurableRunStore(DurableRunSpec(
  label = "ContentUnderstanding", pathName = "outputPath", keyType = LongType,
  lockFile = ".contentunderstanding-control.lock", codec = ContentUnderstandingStorage))

/**
  * Durable output layout: `_input` holds the keyed input snapshot; `handles` holds one saved submission per
  * document and `results` one final response per document. Both outcome tables hold only the key, outputCol and
  * errorCol, so output joins the input snapshot with `results` and inputs are stored once.
  */
private[contentunderstanding] object ContentUnderstandingOutput {
  val Handles: String = "handles"
  val Results: String = "results"
  private val Bindings = Seq("outputCol", "errorCol")
  // Tuning knobs can change on resume so a stuck run can be retuned; request-shaping settings cannot.
  // aiDefaultsFrozen only records where settings came from, so it is ignored too.
  private val UnfingerprintedParams = Set("outputPath", "outputBatchSize", "operationMode", "concurrency", "timeout",
    "pollingDelay", "maxPollAttempts", "maxOperationDuration", "retryThrottledRequests", "maxResponseBytes",
    "aiDefaultsFrozen")
  private val CredentialParams = Set("subscriptionKey", "AADToken", "CustomAuthHeader")
  private val HeaderParams = Set("customHeaders", "telemHeaders")
  private val AuthHeaders = Set("authorization", "ocp-apim-subscription-key", "api-key")
  private val IgnoreEvent: String => Unit = _ => ()

  private def withSession[T](spark: SparkSession)(action: => T): T = {
    val previous = SparkSession.getActiveSession
    SparkSession.setActiveSession(spark)
    try action finally {
      previous match {
        case Some(session) => SparkSession.setActiveSession(session)
        case None => SparkSession.clearActiveSession()
      }
    }
  }

  // Row credentials would be saved in the input snapshot, so durable runs take only scalar credentials.
  private def rejectCredentialColumns(stage: ContentUnderstanding): Unit =
    Seq(stage.subscriptionKey, stage.AADToken, stage.CustomAuthHeader, stage.customHeaders, stage.telemHeaders)
      .foreach { param =>
        require(!stage.get(param).orElse(stage.getDefault(param)).exists(_.isRight),
          s"Durable mode rejects ${param.name}Col; rebind scalar credentials on resume")
      }

  /** Schema-time checks for a stage with outputPath; transform repeats them before creating a run. */
  def validateSettings(stage: ContentUnderstanding, schema: StructType): Unit = {
    rejectCredentialColumns(stage)
    require(stage.getOperationMode == "analyze",
      "outputPath requires operationMode analyze: durable output submits and polls on its own. " +
        "Clear outputPath to use submit or poll mode.")
    ContentUnderstandingDelta.validatePath(stage.getOutputPath)
    batchSize(stage)
    ContentUnderstandingStorage.storageSchema(schema)
    ContentUnderstandingStorage.storageSchema(StructType(Seq(
      StructField(stage.getOutputCol, ContentUnderstandingOutputParser.ResponseSchema),
      StructField(stage.getErrorCol, ErrorUtils.ErrorSchema))))
  }

  def batchSize(stage: ContentUnderstanding): Int = {
    val size = stage.getOutputBatchSize
    require(stage.outputBatchSize.isValid(size), "ContentUnderstanding outputBatchSize must be between 1 and 100000.")
    size
  }

  def warnSpeculation(conf: SparkConf): Unit =
    if (conf.getBoolean("spark.speculation", defaultValue = false)) ContentUnderstandingLogging.speculation()

  // Planning validates configuration and bindings against the input and yields errorCol and outputCol in the order
  // of the non-durable output, which appends them after the input columns.
  private def plannedOutputs(stage: ContentUnderstanding, input: StructType,
                             resolver: (String, String) => Boolean): StructType = {
    val planned = stage.buildInternalTransformer(input, resolver).transformSchema(input)
    val outputs = planned.fields.filter(field => Set(stage.getOutputCol, stage.getErrorCol)(field.name))
    require(planned.fieldNames.toSeq == input.fieldNames.toSeq ++ outputs.map(_.name) && outputs.length == 2,
      "ContentUnderstanding durable output requires outputCol and errorCol after the input columns.")
    ContentUnderstandingStorage.storageSchema(StructType(outputs))
  }

  private def bindings(stage: ContentUnderstanding): String =
    JsObject("outputCol" -> JsString(stage.getOutputCol), "errorCol" -> JsString(stage.getErrorCol)).compactPrint

  def readBindings(manifest: DurableRunManifest): Map[String, String] = {
    val fields = ContentUnderstandingResponseParsing.asObject(manifest.bindings).map(_.fields).getOrElse(Map.empty)
    val bindings = fields.collect { case (role, JsString(column)) if column.nonEmpty => role -> column }
    require(bindings.size == fields.size && bindings.keySet == Bindings.toSet &&
      manifest.outputType.fieldNames.toSet == bindings.values.toSet && manifest.outputType.length == Bindings.size,
      "Corrupt ContentUnderstanding stored output bindings.")
    bindings
  }

  // Escape code units before UTF-8 hashing, which would otherwise replace unpaired surrogates with '?'.
  private def quoted(value: String): String = JsString(value).compactPrint.flatMap {
    case character if Character.isSurrogate(character) => f"\\u${character.toInt}%04x"
    case character => character.toString
  }

  private def canonical(json: JsValue): String = json match {
    case JsObject(fields) => fields.toSeq.sortBy(_._1)
      .map { case (name, value) => quoted(name) + ":" + canonical(value) }.mkString("{", ",", "}")
    case JsArray(values) => values.map(canonical).mkString("[", ",", "]")
    case JsString(text) => quoted(text)
    case other => other.compactPrint
  }

  private def scalar[T](stage: ContentUnderstanding, param: ServiceParam[T]): Option[T] =
    stage.get(param).orElse(stage.getDefault(param)).flatMap(_.left.toOption)

  private def authenticationConfigured(stage: ContentUnderstanding): Boolean =
    Seq(stage.subscriptionKey, stage.AADToken, stage.CustomAuthHeader)
      .exists(param => scalar(stage, param).exists(ServiceAuthHeaders.nonBlank)) ||
      scalar(stage, stage.customHeaders).exists(_.exists { case (name, value) =>
        AuthHeaders(name.toLowerCase(Locale.ROOT)) && ServiceAuthHeaders.nonBlank(value)
      })

  // Credentials are omitted so they can rotate; non-credential headers still count.
  private def paramValue(param: Param[Any], value: Any): Option[JsValue] = param.name match {
    case name if CredentialParams(name) => None
    case name if HeaderParams(name) => headerValue(param, value)
    case _ => Some(param.jsonEncode(value).parseJson)
  }

  private def headerValue(param: Param[Any], value: Any): Option[JsValue] = value match {
    case Left(headers: scala.collection.Map[_, _]) =>
      val kept = headers.toSeq.collect {
        case (header: String, text: String) if !AuthHeaders(header.toLowerCase(Locale.ROOT)) =>
          header -> JsString(text)
      }
      if (kept.isEmpty) None else Some(JsObject("left" -> JsObject(kept.toMap)))
    case _ => Some(param.jsonEncode(value).parseJson)
  }

  /** Identity of the defaults-resolved stage. Settings count whether they come from the stage or AIDefaults. */
  def fingerprint(stage: ContentUnderstanding, input: StructType, output: StructType, spark: SparkSession): String = {
    val params = stage.extractParamMap().toSeq.filterNot(pair => UnfingerprintedParams(pair.param.name))
      .flatMap(pair => paramValue(pair.param.asInstanceOf[Param[Any]], pair.value).map(pair.param.name -> _)).toMap
    val content = canonical(JsObject(
      "format" -> JsNumber(DurableRunStore.FormatVersion),
      "libraryVersion" -> JsString(BuildInfo.version),
      "sparkVersion" -> JsString(spark.version),
      "stageClass" -> JsString(stage.getClass.getName),
      "authenticationConfigured" -> JsBoolean(authenticationConfigured(stage)),
      "params" -> JsObject(params),
      "input" -> ContentUnderstandingStorage.schemaJson(input).parseJson,
      "output" -> ContentUnderstandingStorage.schemaJson(output).parseJson))
    ContentUnderstandingDelta.hex(MessageDigest.getInstance("SHA-256").digest(content.getBytes(StandardCharsets.UTF_8)))
  }

  def requireMatchingConfiguration(stage: ContentUnderstanding, spark: SparkSession,
                                   manifest: DurableRunManifest): Unit = {
    require(manifest.libraryVersion == BuildInfo.version && manifest.sparkVersion == spark.version,
      "ContentUnderstanding resume build or Spark runtime does not match the saved run. " +
        "Restore the original SynapseML build and Spark runtime, or use loadOutput to read committed results.")
    val outputs = plannedOutputs(stage, manifest.inputType, DatasetExtensions.resolverFor(spark.emptyDataFrame))
    require(fingerprint(stage, manifest.inputType, outputs, spark) == manifest.fingerprint,
      "ContentUnderstanding resume settings or output columns do not match the saved run. Restore the original " +
        "settings, including the endpoint, analyzer, API version, request options, column bindings and stage " +
        "class, and keep authentication configured. Credentials and tuning settings may change.")
  }

  def transform(stage: ContentUnderstanding, dataset: DataFrame, event: String => Unit = IgnoreEvent): DataFrame =
    withSession(dataset.sparkSession) {
      require(!dataset.isStreaming, "ContentUnderstanding durable output does not support streaming inputs.")
      rejectCredentialColumns(stage)
      val spark = dataset.sparkSession
      val effective = ContentUnderstanding.withDefaults(stage)
      val outputs = plannedOutputs(effective, dataset.schema, DatasetExtensions.resolverFor(dataset))
      val path = ContentUnderstandingDelta.qualify(spark, effective.getOutputPath)
      ContentUnderstandingDelta.requireRuntime(spark, path)
      val input = ContentUnderstandingStorage.storageSchema(dataset.schema)
      // Delta resolves column names case-insensitively, so outputs must not match input names in any case.
      ContentUnderstandingStorage.storageSchema(StructType(input.fields ++ outputs.fields))
      val key = "_contentunderstanding_row_" + UUID.randomUUID().toString.replace("-", "")
      require(!(input.fieldNames ++ outputs.fieldNames).exists(_.equalsIgnoreCase(key)),
        "ContentUnderstanding internal row key conflicts with an input or output column.")
      val token = UUID.randomUUID().toString
      val manifest = DurableRunManifest(UUID.randomUUID().toString, BuildInfo.version, spark.version,
        fingerprint(effective, input, outputs, spark), ContentUnderstandingStorage.schemaJson(input),
        ContentUnderstandingStorage.schemaJson(outputs), bindings(effective), key, "initializing", None, None,
        Some(token))(ContentUnderstandingDelta.spec)
      val keyed = dataset.select(monotonically_increasing_id().as(key) +:
        dataset.columns.map(ContentUnderstandingDelta.column): _*)
      val encoded = ContentUnderstandingStorage.encode(keyed, manifest.keyed(input))
      warnSpeculation(spark.sparkContext.getConf)
      ContentUnderstandingDelta.create(spark, path, manifest, () => event("before_control_create"))
      event("control_created")
      ContentUnderstandingDelta.writeInput(path, encoded)
      event("input_committed")
      val ready = initialize(spark, path, manifest, token, event)
      new ContentUnderstandingJournal(effective, spark, path, ready, token, event).run()
    }

  private def initialize(spark: SparkSession, path: String, manifest: DurableRunManifest, token: String,
                         event: String => Unit): DurableRunManifest = {
    val (inputVersion, snapshot) = ContentUnderstandingDelta.pinInput(spark, path, manifest)
    val count = ContentUnderstandingDelta.keyCount(snapshot, manifest.keyColumn)
    event("input_validated")
    Seq(Handles, Results).foreach { name =>
      ContentUnderstandingDelta.createOutcomes(spark, path, name, manifest.keyed(manifest.outputType))
    }
    event("outcomes_created")
    val ready = ContentUnderstandingDelta.ready(spark, path, manifest, token, inputVersion, count)
    event("ready")
    ready
  }

  def resume(stage: ContentUnderstanding, spark: SparkSession, event: String => Unit = IgnoreEvent): DataFrame =
    withSession(spark) {
      require(stage.isDefined(stage.outputPath), "resume requires outputPath; set the original run directory.")
      rejectCredentialColumns(stage)
      val effective = ContentUnderstanding.withDefaults(stage)
      val path = ContentUnderstandingDelta.qualify(spark, effective.getOutputPath)
      ContentUnderstandingDelta.requireRuntime(spark, path)
      batchSize(effective)
      val manifest = ContentUnderstandingDelta.control(spark, path)
      ContentUnderstandingDelta.requireReady(manifest)
      if (manifest.state != "complete") ContentUnderstandingDelta.requireUnowned(manifest)
      effective.restoreOutputBindings(readBindings(manifest))
      requireMatchingConfiguration(effective, spark, manifest)
      if (manifest.state == "complete") {
        output(spark, path, manifest)
      } else {
        warnSpeculation(spark.sparkContext.getConf)
        event("before_acquire")
        val token = ContentUnderstandingDelta.acquire(spark, path, manifest)
        event("acquired")
        new ContentUnderstandingJournal(effective, spark, path, manifest, token, event).run()
      }
    }

  def ledger(spark: SparkSession, path: String, manifest: DurableRunManifest, name: String,
             validateInputKeys: Boolean): DurableLedger =
    ContentUnderstandingDelta.ledger(spark, path, manifest, name, manifest.keyed(manifest.outputType),
      validateInputKeys)

  private def output(spark: SparkSession, path: String, manifest: DurableRunManifest): DataFrame = {
    val results = ledger(spark, path, manifest, Results, validateInputKeys = true)
    val input = ContentUnderstandingStorage.decode(ContentUnderstandingDelta.input(spark, path, manifest),
      manifest.keyed(manifest.inputType))
    val outputs = ContentUnderstandingStorage.decode(results.rows, manifest.keyed(manifest.outputType))
    input.join(outputs, Seq(manifest.keyColumn)).select(
      (manifest.inputType.fieldNames ++ manifest.outputType.fieldNames).map(ContentUnderstandingDelta.column): _*)
  }

  private def open(spark: SparkSession, outputPath: String): (String, DurableRunManifest) = {
    val (path, manifest) = ContentUnderstandingDelta.open(spark, outputPath)
    readBindings(manifest)
    path -> manifest
  }

  def loadOutput(spark: SparkSession, outputPath: String): DataFrame = withSession(spark) {
    val (path, manifest) = open(spark, outputPath)
    output(spark, path, manifest)
  }

  def getOutputStatus(spark: SparkSession, outputPath: String): ContentUnderstandingOutputStatus =
    withSession(spark) {
      val (path, manifest) = open(spark, outputPath)
      val results = ledger(spark, path, manifest, Results, validateInputKeys = true)
      val handles = ledger(spark, path, manifest, Handles, validateInputKeys = false)
      val errorColumn = ContentUnderstandingDelta.column(readBindings(manifest)("errorCol"))
      val errors = results.rows.filter(errorColumn.isNotNull).count()
      ContentUnderstandingOutputStatus(DurableRunStore.FormatVersion, manifest.runId, manifest.state,
        manifest.inputCount.get, handles.count, results.count, manifest.inputCount.get - results.count, errors,
        manifest.owner, results.version)
    }

  def releaseOutputOwner(spark: SparkSession, outputPath: String, expectedOwnerToken: String,
                         confirmStopped: Boolean): Unit = withSession(spark) {
    ContentUnderstandingDelta.releaseOwner(spark, outputPath, expectedOwnerToken, confirmStopped)
  }
}
