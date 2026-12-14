// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.core.schema.DatasetExtensions
import com.microsoft.azure.synapse.ml.param.ServiceParam
import com.microsoft.azure.synapse.ml.services.durable.{DurableLedger, DurableRunManifest}
import org.apache.hadoop.fs.Path
import org.apache.http.HttpStatus
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{coalesce, get_json_object, lit}
import org.apache.spark.sql.types.StructType

import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.annotation.tailrec
import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

/** A durable run stopped and released ownership. The response is the first affected document's outcome. */
private[contentunderstanding] class ContentUnderstandingOutputStopped(response: ContentUnderstandingResponse,
                                                                      guidance: String)
  extends ContentUnderstandingException(response) {
  override def getMessage: String = s"$guidance ${super.getMessage}"
}

/**
  * One owned pass over a durable run. Each iteration submits pending documents so that at most outputBatchSize
  * operations are in flight and saves their submissions, copies final submissions to `results`, then polls the
  * saved handles that are due and saves only final responses. Each HTTP plan runs exactly once: after a
  * repartition, with no later shuffle, into a staging directory, so the driver inspects outcomes before it commits
  * them. A failure while requests run or outcomes commit retains ownership because it does not prove that tasks
  * have stopped.
  */
private[contentunderstanding] class ContentUnderstandingJournal(stage: ContentUnderstanding,
                                                                spark: SparkSession,
                                                                path: String,
                                                                manifest: DurableRunManifest,
                                                                token: String,
                                                                event: String => Unit) {
  import ContentUnderstandingJournal._
  import ContentUnderstandingOutput.{Handles, Results}

  private val store = ContentUnderstandingDelta
  private val key = manifest.keyColumn
  private val schema = manifest.keyed(manifest.outputType)
  private val stagedSchema = ContentUnderstandingStorage.physical(schema).asInstanceOf[StructType]
  private val response = store.column(ContentUnderstandingOutput.readBindings(manifest)("outputCol"))
  private val handle = ContentUnderstanding.internalColumnName(HandlePrefix,
    (key +: manifest.outputType.fieldNames).toSet)
  private val batch = ContentUnderstandingOutput.batchSize(stage)
  private val staging = store.child(path, StagingDirectory)
  private val pacing = new ContentUnderstandingPollPacing(System.nanoTime())

  private def status: Column = response.getField("status")

  private def code: Column = get_json_object(response.getField("error"), "$.code")

  private def known(condition: Column): Column = coalesce(condition, lit(false))

  // An accepted operation can still change; every other saved submission is final and is copied to results.
  private def accepted: Column = known(response.getField("operationLocation").isNotNull && status.isin(Ongoing: _*))

  // Unsent or rejected submissions and shared configuration stops stay pending and are submitted again later.
  private def excluded: Column = known(status === "Rejected" || code === SharedFailureCode)

  private def ongoing: Column = known(status.isin(Ongoing: _*))

  // A running operation whose latest poll succeeded and that only ran out of attempts, or of the operation budget
  // between polls. A failed poll keeps the earlier Running status but records its own HTTP status, which is not 2xx
  // when, for example, the operation deadline aborts it before a response arrives.
  private def progressing: Column = known(status.isin(Running: _*) &&
    httpStatus >= HttpStatus.SC_OK && httpStatus < HttpStatus.SC_MULTIPLE_CHOICES &&
    (response.getField("error").isNull || code.isin(BudgetCodes: _*)))

  private def httpStatus: Column = response.getField("httpStatus")

  def run(): DataFrame = {
    deleteStaging(staging)
    val handles = ledger(Handles, validateInputKeys = true)
    val results = ledger(Results, validateInputKeys = false)
    require(results.rows.select(store.column(key)).join(handles.rows.select(store.column(key)), Seq(key), "left_anti")
      .limit(1).count() == 0L, "Corrupt ContentUnderstanding run: a saved result has no saved submission.")
    // A previous owner can stop between saving final submissions and copying them.
    loop(handles, copyFinalSubmissions(handles, results))
    store.complete(spark, path, manifest, token)
    event("completed")
    ContentUnderstandingOutput.loadOutput(spark, path)
  }

  @tailrec
  private def loop(handles: DurableLedger, results: DurableLedger): Unit = {
    if (results.count < manifest.inputCount.get) {
      val (nextHandles, nextResults) = iterate(handles, results)
      loop(nextHandles, nextResults)
    }
  }

  private def iterate(handles: DurableLedger, results: DurableLedger): (DurableLedger, DurableLedger) = {
    store.assertOwner(spark, path, manifest, token)
    event("before_ledger_version_check")
    require(store.version(spark, path, Handles) == handles.version &&
      store.version(spark, path, Results) == results.version,
      "ContentUnderstanding committed outcomes changed outside the current owner.")
    val (current, snapshot, outstanding, keys) = prepare {
      // Defaults are resolved again for each batch; a changed effective setting stops the run before any request.
      val resolved = ContentUnderstanding.withDefaults(stage)
      ContentUnderstandingOutput.requireMatchingConfiguration(resolved, spark, manifest)
      val snapshot = store.input(spark, path, manifest)
      val outstanding = outstandingHandles(handles, results).count()
      val capacity = batch - outstanding
      val keys = if (capacity > 0L) store.pendingKeys(snapshot, handles, key, capacity.toInt) else Seq.empty
      (resolved, snapshot, outstanding, keys)
    }
    val submitted = if (keys.isEmpty) handles else submit(current, snapshot, handles, keys, outstanding)
    val copied = copyFinalSubmissions(submitted, results)
    submitted -> poll(current, submitted, copied)
  }

  private def submit(current: ContentUnderstanding, snapshot: DataFrame, handles: DurableLedger, keys: Seq[Any],
                     outstanding: Long): DurableLedger = {
    val plan = prepare {
      val selected = input(current, snapshot).filter(store.column(key).isin(keys: _*))
      request(internal(current, "submit"), selected.repartition(partitions(keys.length)))
    }
    val target = store.child(staging, "submit-" + UUID.randomUUID())
    val staged = execute(plan, target, "submissions_staged")
    val rows = outcomes(staged, keys.length, excluded, known(code === SharedFailureCode),
      response.getField("httpStatus"), accepted)
    val savedKeys = rows.filterNot(_.getBoolean(1)).map(_.get(0)).toSeq
    // Prefer the triggering response, which has an HTTP status, over documents skipped after the stop.
    val shared = rows.filter(_.getBoolean(2)).sortBy(row => Option(row.get(3)).forall(_ == 0)).headOption
    val rejected = rows.headOption.filter(_ => savedKeys.isEmpty && outstanding == 0L)
    val halt = shared.map(_ -> SharedFailureStop).orElse(rejected.map(_ -> RejectedStop))
      .map { case (row, guidance) => responseOf(staged, row.get(0)) -> guidance }
    val next = if (savedKeys.isEmpty) handles else commit(Handles, handles, savedKeys, staged.filter(!excluded))
    // Only accepted operations are polled; final submissions go to results without a poll.
    pacing.saved(rows.filter(row => !row.getBoolean(1) && row.getBoolean(4)).map(_.get(0)).toSeq,
      System.nanoTime(), pollingDelay(current))
    deleteStaging(target)
    halt.foreach { case (row, guidance) => stop(row, guidance) }
    next
  }

  private def copyFinalSubmissions(handles: DurableLedger, results: DurableLedger): DurableLedger = {
    val (keys, rows) = prepare {
      val unsaved = handles.rows.filter(!accepted).join(results.rows.select(store.column(key)), Seq(key), "left_anti")
      val keys = unsaved.select(store.column(key)).limit(batch).collect().map(_.get(0)).toSeq
      keys -> handles.rows.filter(store.column(key).isin(keys: _*))
    }
    if (keys.isEmpty) results else commit(Results, results, keys, rows)
  }

  private def poll(current: ContentUnderstanding, handles: DurableLedger, results: DurableLedger): DurableLedger = {
    val (outstanding, keys) = prepare {
      val outstanding = outstandingHandles(handles, results)
      outstanding -> outstanding.select(store.column(key)).collect().map(_.get(0)).toSet
    }
    if (keys.isEmpty) {
      pacing.retain(Set.empty, 0L)
      results
    } else {
      val due = dueKeys(current, keys)
      val plan = prepare {
        val selected = if (due.length == keys.size) outstanding else outstanding.filter(store.column(key).isin(due: _*))
        // Credentials are scalar in durable runs, so a poll needs only each document's key and saved handle.
        request(internal(current, "poll").setOperationLocationCol(handle), selected.repartition(partitions(due.length)))
      }
      val target = store.child(staging, "poll-" + UUID.randomUUID())
      val staged = execute(plan, target, "polls_staged")
      val rows = outcomes(staged, due.length, !ongoing, progressing)
      val savedKeys = rows.filter(_.getBoolean(1)).map(_.get(0)).toSeq
      reschedule(current, rows.filterNot(_.getBoolean(1)))
      val failed = rows.headOption.filter(_ => savedKeys.isEmpty && pacing.allFailed(keys))
        .map(row => responseOf(staged, row.get(0)))
      val next = if (savedKeys.isEmpty) results else commit(Results, results, savedKeys, staged.filter(!ongoing))
      deleteStaging(target)
      failed.foreach(stop(_, PollStop))
      next
    }
  }

  // Keeps pacing state only for outstanding operations, then waits until at least one of them is due.
  private def dueKeys(current: ContentUnderstanding, documents: Set[Any]): Seq[Any] = {
    pacing.retain(documents, pollingDelay(current))
    pacing.earliest.foreach(waitUntil(_, () => spark.sparkContext.isStopped))
    pacing.due(documents, System.nanoTime())
  }

  // Operations still running after a round wait pollingDelay from the round's end, which follows its last poll.
  private def reschedule(current: ContentUnderstanding, running: Array[Row]): Unit = {
    val now = System.nanoTime()
    running.foreach(row => pacing.polled(row.get(0), failedPoll = !row.getBoolean(2), now, pollingDelay(current)))
  }

  private def pollingDelay(current: ContentUnderstanding): Long =
    TimeUnit.MILLISECONDS.toNanos(current.getPollingDelay.toLong)

  private def outstandingHandles(handles: DurableLedger, results: DurableLedger): DataFrame =
    handles.rows.filter(accepted).select(store.column(key), response.getField("operationLocation").as(handle))
      .join(results.rows.select(store.column(key)), Seq(key), "left_anti")

  // The saved input restricted to the key and the columns bound to request parameters.
  private def input(current: ContentUnderstanding, snapshot: DataFrame): DataFrame = {
    val names = manifest.inputType.fieldNames.toSet
    val bindings = current.params.toSeq.collect { case param: ServiceParam[_] => param }
      .flatMap(param => current.get(param).orElse(current.getDefault(param)))
      .collect { case Right(column: String) if names(column) => column }.distinct
    ContentUnderstandingStorage.decode(snapshot, manifest.keyed(manifest.inputType))
      .select((key +: bindings).map(store.column): _*)
  }

  private def internal(current: ContentUnderstanding, mode: String): ContentUnderstanding = {
    val copy = current.copy(ParamMap.empty)
    copy.clear(copy.outputPath)
    copy.setOperationMode(mode)
  }

  private def request(internalStage: ContentUnderstanding, frame: DataFrame): DataFrame = {
    val pipeline = internalStage.buildInternalTransformer(frame.schema, DatasetExtensions.resolverFor(frame))
    ContentUnderstandingStorage.encode(pipeline.transform(frame).select(schema.fieldNames.map(store.column): _*),
      schema)
  }

  // The only action that runs the HTTP plan. Parquet staging adds no shuffle after the requests.
  private def execute(plan: DataFrame, target: String, staged: String): DataFrame = {
    plan.write.mode("errorifexists").parquet(target)
    event(staged)
    spark.read.schema(stagedSchema).parquet(target)
  }

  // One small collect per staged step: each document's key and flags, which must cover the selected documents.
  private def outcomes(staged: DataFrame, expected: Long, flags: Column*): Array[Row] = {
    val rows = staged.select(store.column(key) +: flags: _*).collect()
    val keys = rows.map(_.get(0))
    require(rows.length == expected && keys.forall(Option(_).isDefined) && keys.distinct.length == keys.length,
      "ContentUnderstanding staged outcomes do not match the selected documents.")
    rows
  }

  private def partitions(rows: Long): Int = {
    val configured = spark.conf.get("spark.sql.shuffle.partitions").trim
    val limit = if (configured == "auto") AutomaticPartitions else {
      Try(configured.toInt).toOption.filter(_ > 0).getOrElse(throw new IllegalArgumentException(
        "spark.sql.shuffle.partitions must be a positive integer or 'auto'."))
    }
    math.max(1L, math.min(rows, limit.toLong)).toInt
  }

  private def responseOf(staged: DataFrame, document: Any): ContentUnderstandingResponse =
    ContentUnderstandingResponse.makeFromRowConverter(
      staged.filter(store.column(key) === lit(document)).select(response).head().getStruct(0))

  private def commit(name: String, ledger: DurableLedger, keys: Seq[Any], rows: DataFrame): DurableLedger =
    store.commitBatch(spark, path, manifest, token, name, schema, ledger, keys, rows, value => event(s"$name:$value"))

  private def ledger(name: String, validateInputKeys: Boolean): DurableLedger =
    ContentUnderstandingOutput.ledger(spark, path, manifest, name, validateInputKeys)

  // Earlier HTTP actions have finished, so preparation failures can release ownership.
  private def prepare[T](body: => T): T = store.releaseOnFailure(spark, path, manifest, token)(body)

  private def stop(row: ContentUnderstandingResponse, guidance: String): Nothing = {
    store.release(spark, path, manifest, token)
    throw new ContentUnderstandingOutputStopped(row, guidance)
  }

  private def deleteStaging(target: String): Unit = try {
    val location = new Path(target)
    location.getFileSystem(spark.sessionState.newHadoopConf()).delete(location, true)
  } catch {
    case NonFatal(error) => ContentUnderstandingLogging.cleanup("durable staging", error)
  }
}

private[contentunderstanding] object ContentUnderstandingJournal {
  private val StagingDirectory = "_staging"
  private val HandlePrefix = "contentUnderstandingHandle"
  private val SharedFailureCode = "SharedConfigurationFailure"
  private val Ongoing = Seq("NotStarted", "Running", "Unknown")
  private val Running = Seq("NotStarted", "Running")
  private val BudgetCodes = Seq("PollAttemptsExhausted", "OperationTimedOut")
  private val AutomaticPartitions = 200
  private val SharedFailureStop = "ContentUnderstanding durable output stopped after a shared authentication, " +
    "analyzer or model deployment failure. Accepted submissions were saved and ownership was released. " +
    "Fix the credentials, analyzer or deployment, then call resume."
  private val RejectedStop = "ContentUnderstanding durable output stopped because the service accepted no " +
    "document in the batch and no saved operation is running. Nothing was saved for those documents and " +
    "ownership was released. Fix the cause, such as throttling or connectivity, then call resume."
  private val PollStop = "ContentUnderstanding durable output stopped because the latest poll of every running " +
    "saved operation failed. The operation handles stay saved and ownership was released. " +
    "Fix the cause, such as credentials or connectivity, then call resume to continue polling."
  private val ContextStopped = "ContentUnderstanding durable output stopped waiting to poll because the " +
    "SparkContext stopped."

  /** Waits until `deadline`, a System.nanoTime value, in short slices so an interrupt or a stop ends it promptly. */
  @tailrec
  private[contentunderstanding] def waitUntil(deadline: Long, stopped: () => Boolean): Unit = {
    val remaining = deadline - System.nanoTime()
    if (remaining > 0L) {
      if (stopped()) throw new IllegalStateException(ContextStopped)
      val slice = TimeUnit.NANOSECONDS.toMillis(remaining) + 1L
      Thread.sleep(math.min(slice, ContentUnderstandingBudget.CancellationPollMs))
      waitUntil(deadline, stopped)
    }
  }
}

/** Driver-side poll pacing for one run, in System.nanoTime values: when each outstanding operation may next be
  * polled and which operations failed their latest poll. Saved responses keep no headers, so pollingDelay is the
  * floor between rounds. State covers only outstanding operations, so it stays within outputBatchSize.
  */
private[contentunderstanding] final class ContentUnderstandingPollPacing(started: Long) {
  private val nextPoll = mutable.Map.empty[Any, Long]
  private val failed = mutable.Set.empty[Any]

  def size: Int = nextPoll.size + failed.size

  /** Newly saved handles wait one delay from now. */
  def saved(documents: Seq[Any], now: Long, delay: Long): Unit = documents.foreach(nextPoll(_) = now + delay)

  /** Forgets operations that are no longer outstanding. Handles saved by an earlier owner wait one delay from the
    * start of this run.
    */
  def retain(outstanding: Set[Any], delay: Long): Unit = {
    nextPoll --= nextPoll.keySet.filterNot(outstanding).toList
    failed --= failed.filterNot(outstanding).toList
    outstanding.filterNot(nextPoll.contains).foreach(nextPoll(_) = started + delay)
  }

  def earliest: Option[Long] = if (nextPoll.isEmpty) None else Some(nextPoll.values.min)

  def due(outstanding: Set[Any], now: Long): Seq[Any] = outstanding.filter(nextPoll(_) - now <= 0L).toSeq

  /** An operation still running after a round waits one delay from the round's end. */
  def polled(document: Any, failedPoll: Boolean, now: Long, delay: Long): Unit = {
    nextPoll(document) = now + delay
    if (failedPoll) failed += document else failed -= document
  }

  def allFailed(outstanding: Set[Any]): Boolean = outstanding.forall(failed)
}
