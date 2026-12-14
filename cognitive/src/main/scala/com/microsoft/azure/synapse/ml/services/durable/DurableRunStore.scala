// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.durable

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import java.nio.charset.StandardCharsets
import java.util.{Collections, UUID}
import scala.annotation.tailrec
import scala.util.control.NonFatal

/**
  * Delta storage for a resumable run directory: a single-row control table, an immutable keyed input
  * snapshot and append-only keyed outcome tables. SQL transactions arbitrate control transitions;
  * releasing an owner requires stopped prior execution.
  */
private[ml] class DurableRunStore(val spec: DurableRunSpec) {
  import DurableRunStore._

  private val label = spec.label
  private val pathName = spec.pathName
  private val article = if ("AEIOU".indexOf(label.head.toUpper) >= 0) "an" else "a"
  private val incompleteInitialization =
    s"$label initialization is incomplete and may still be running in the creating application. " +
      "Status, output reads and resume are unavailable. Wait for initialization to finish, or confirm the " +
      "creating application has stopped before abandoning this path. Only after stopped execution is confirmed, " +
      s"correct any input errors and use a new $pathName or clean up this run."

  def validatePath(path: String): Unit = {
    require(Option(path).exists(_.trim.nonEmpty), s"$label $pathName must not be empty.")
    require(!path.contains("${"), s"$label $pathName must not contain SQL variable substitutions ($${...}).")
  }

  def qualify(spark: SparkSession, path: String): String = {
    validatePath(path)
    val qualified = org.apache.spark.ml.Serializer.makeQualifiedPath(spark, path).toString
    validatePath(qualified)
    qualified
  }

  def requireRuntime(spark: SparkSession, path: String): Unit = {
    try {
      Class.forName("org.apache.spark.sql.delta.sources.DeltaDataSource", false,
        Thread.currentThread().getContextClassLoader)
    } catch {
      case NonFatal(e) => throw new IllegalStateException(
        s"$label durable output requires a compatible, caller-configured Delta runtime.", e)
    }
    require(spark.conf.getOption("spark.sql.extensions").exists(_.contains("DeltaSparkSessionExtension")) &&
      spark.conf.getOption("spark.sql.catalog.spark_catalog").exists(_.contains("DeltaCatalog")),
      "Configure the Delta Spark extension and catalog before creating the Spark session.")
    val uri = new Path(path).toUri
    val scheme = uri.getScheme
    require(Set("file", "hdfs", "abfs", "abfss").contains(scheme),
      s"$label requires HDFS or ABFS storage, or same-host file: storage in Spark local mode. " +
        "Other filesystem/LogStore configurations are not qualified.")
    require(scheme != "file" || (spark.sparkContext.isLocal && Option(uri.getAuthority).forall(_.isEmpty)),
      s"$label file: durable storage requires Spark local mode and a same-host local directory. " +
        "File URI authorities are not supported; use HDFS or ABFS storage on a non-local cluster.")
  }

  def child(path: String, name: String): String = new Path(new Path(path), name).toString

  def table(path: String, name: String): String = "delta.`" + child(path, name).replace("`", "``") + "`"

  def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & ByteMask}%02x").mkString

  def literal(value: String): String = s"CAST(unhex('${hex(value.getBytes(StandardCharsets.UTF_8))}') AS STRING)"

  def column(name: String): Column = col("`" + name.replace("`", "``") + "`")

  def version(spark: SparkSession, path: String, name: String): Long =
    spark.sql(s"DESCRIBE HISTORY ${table(path, name)} LIMIT 1").select("version").head().getLong(0)

  def read(spark: SparkSession, path: String, name: String, version: Long): DataFrame =
    spark.read.format("delta").option("versionAsOf", version).load(child(path, name))

  def latest(spark: SparkSession, path: String, name: String): (Long, DataFrame) = {
    val pinned = version(spark, path, name)
    pinned -> read(spark, path, name, pinned)
  }

  /** Serializes control transactions on same-host file: storage; other schemes run the body directly. */
  def localTransaction[T](path: String)(body: => T): T = DurableLocalTransaction(path, spec.lockFile, label)(body)

  def create(spark: SparkSession, path: String, manifest: DurableRunManifest,
             beforeCreate: () => Unit): Unit = {
    val root = new Path(path)
    val fs = root.getFileSystem(spark.sessionState.newHadoopConf())
    def uninitialized: Boolean = !fs.exists(root) || (fs.getFileStatus(root).isDirectory &&
      fs.listStatus(root).forall(entry => root.toUri.getScheme == "file" && entry.isFile &&
        entry.getPath.getName == spec.lockFile))
    if (!uninitialized) {
      requireReady(control(spark, path))
      throw new IllegalArgumentException(s"$label transform requires a new or empty run directory; " +
        "use loadOutput to read committed outcomes or resume to continue an existing run.")
    }
    val row = Row(FormatVersion, manifest.runId, manifest.libraryVersion, manifest.sparkVersion,
      manifest.fingerprint, manifest.inputSchema,
      manifest.outputSchema, manifest.bindings, manifest.keyColumn, manifest.state,
      manifest.inputVersion.map(Long.box).orNull, manifest.inputCount.map(Long.box).orNull,
      manifest.owner.orNull)
    beforeCreate()
    localTransaction(path) {
      if (root.toUri.getScheme == "file") {
        require(uninitialized,
          s"$label initial ownership conflict: another creator has initialized this run.")
      }
      // The Delta create arbitrates remote writers; local rename-based LogStores also need the kernel lock.
      spark.createDataFrame(Collections.singletonList(row), ControlSchema)
        .write.format("delta").mode("errorifexists").save(child(path, ControlTable))
      val committed = control(spark, path)
      require(committed.runId == manifest.runId && committed.owner == manifest.owner,
        s"$label initial ownership conflict.")
    }
  }

  def control(spark: SparkSession, path: String): DurableRunManifest = {
    val root = new Path(path)
    val fs = root.getFileSystem(spark.sessionState.newHadoopConf())
    require(fs.exists(root), s"No $label run exists at $pathName. Check the path supplied to this operation.")
    require(fs.isDirectory(root) && fs.isDirectory(new Path(root, ControlTable)),
      s"$pathName is not $article $label run directory. Check the path; do not remove unrelated data. " +
        s"For a new run, choose a new or empty $pathName.")
    val rows = try {
      latest(spark, path, ControlTable)._2.select(ControlSchema.fieldNames.map(column): _*).take(2)
    } catch {
      case error: AnalysisException if error.getErrorClass == "DELTA_TABLE_ONLY_OPERATION" =>
        throw new IllegalArgumentException(incompleteInitialization, error)
    }
    require(rows.length == 1, s"Corrupt $label control table: expected exactly one row.")
    val row = rows.head
    require(row.getAs[Int]("formatVersion") == FormatVersion, s"Unsupported $label output format version.")
    require(Seq("runId", "libraryVersion", "sparkVersion", "fingerprint", "bindings", "keyColumn",
      "inputSchema", "outputSchema").forall { name =>
      Option(row.getAs[String](name)).exists(_.trim.nonEmpty)
    }, s"Corrupt $label control table: required identity fields must not be null or empty.")
    val manifest = DurableRunManifest(row.getAs[String]("runId"),
      row.getAs[String]("libraryVersion"), row.getAs[String]("sparkVersion"), row.getAs[String]("fingerprint"),
      row.getAs[String]("inputSchema"), row.getAs[String]("outputSchema"), row.getAs[String]("bindings"),
      row.getAs[String]("keyColumn"), row.getAs[String]("state"),
      Option(row.getAs[java.lang.Long]("inputVersion")).map(_.longValue),
      Option(row.getAs[java.lang.Long]("inputCount")).map(_.longValue),
      Option(row.getAs[String]("owner")))(spec)
    require(manifest.owner.forall(_.trim.nonEmpty),
      s"Corrupt $label control table: owner must be null or non-blank.")
    require(Set("initializing", "running", "complete").contains(manifest.state),
      s"Corrupt $label run state.")
    manifest.inputType
    manifest.outputType
    manifest
  }

  def requireReady(manifest: DurableRunManifest): Unit =
    require(manifest.state != "initializing" && manifest.inputVersion.isDefined && manifest.inputCount.isDefined,
      incompleteInitialization)

  def requireUnowned(manifest: DurableRunManifest): Unit =
    require(manifest.owner.isEmpty,
      s"$label run already has an owner. Stopped-job administrative release is required.")

  private def update(spark: SparkSession, path: String, assignments: String, condition: String): Unit = {
    localTransaction(path) {
      val changed = spark.sql(s"UPDATE ${table(path, ControlTable)} SET $assignments WHERE $condition").collect()
      require(changed.length == 1 && changed.head.getLong(0) == 1L,
        s"$label ownership conflict: the expected owner no longer owns this run.")
    }
  }

  private def owned(manifest: DurableRunManifest, token: String): String =
    s"runId = ${literal(manifest.runId)} AND owner = ${literal(token)}"

  def assertOwner(spark: SparkSession, path: String, manifest: DurableRunManifest, token: String): Unit = {
    val current = control(spark, path)
    require(current.runId == manifest.runId && current.owner.contains(token),
      s"$label ownership conflict: inference and writes are stopped.")
  }

  /** Publishes the pinned input snapshot, which must still be the latest version of the input table. */
  def ready(spark: SparkSession, path: String, manifest: DurableRunManifest, token: String,
            inputVersion: Long, count: Long): DurableRunManifest = {
    require(version(spark, path, InputTable) == inputVersion,
      s"The immutable $label input snapshot has been modified.")
    update(spark, path, s"state = 'running', inputVersion = $inputVersion, inputCount = $count",
      owned(manifest, token) + " AND state = 'initializing'")
    control(spark, path)
  }

  def acquire(spark: SparkSession, path: String, manifest: DurableRunManifest): String = {
    requireReady(manifest)
    require(manifest.state != "complete", s"A completed $label run does not require ownership.")
    requireUnowned(manifest)
    val token = UUID.randomUUID().toString
    update(spark, path, s"owner = ${literal(token)}, state = 'running'",
      s"runId = ${literal(manifest.runId)} AND owner IS NULL AND state = ${literal(manifest.state)}")
    assertOwner(spark, path, manifest, token)
    token
  }

  def complete(spark: SparkSession, path: String, manifest: DurableRunManifest, token: String): Unit =
    update(spark, path, "state = 'complete', owner = NULL", owned(manifest, token))

  def release(spark: SparkSession, path: String, manifest: DurableRunManifest, token: String): Unit =
    update(spark, path, "owner = NULL", owned(manifest, token))

  def releaseOwner(spark: SparkSession, location: String, expectedOwnerToken: String,
                   confirmStopped: Boolean): Unit = {
    require(confirmStopped, "Confirm that the previous Spark application has stopped before releasing its owner.")
    require(Option(expectedOwnerToken).exists(_.nonEmpty), "An exact nonempty expected owner token is required.")
    val path = qualify(spark, location)
    requireRuntime(spark, path)
    val manifest = control(spark, path)
    release(spark, path, manifest, expectedOwnerToken)
  }

  /** Resolves an initialized run for reading; returns its qualified path and manifest. */
  def open(spark: SparkSession, location: String): (String, DurableRunManifest) = {
    val path = qualify(spark, location)
    requireRuntime(spark, path)
    val manifest = control(spark, path)
    requireReady(manifest)
    path -> manifest
  }

  def validateSchema(frame: DataFrame, expected: StructType): Unit =
    require(spec.codec.nullable(frame.schema) == spec.codec.physical(expected),
      s"Corrupt or incompatible $label Delta schema; schema evolution is not supported.")

  def writeInput(path: String, snapshot: DataFrame): Unit =
    snapshot.write.format("delta").mode("errorifexists").save(child(path, InputTable))

  /** Pins the input snapshot written during initialization. */
  def pinInput(spark: SparkSession, path: String, manifest: DurableRunManifest): (Long, DataFrame) = {
    val (inputVersion, snapshot) = latest(spark, path, InputTable)
    validateSchema(snapshot, manifest.keyed(manifest.inputType))
    if (inputVersion > 0L) {
      // The new table starts at version 0; automatic compaction may commit before this read.
      val changes = spark.sql(s"DESCRIBE HISTORY ${table(path, InputTable)}")
        .filter(col("version") > 0L && col("version") <= inputVersion &&
          !col("operation").eqNullSafe(lit("OPTIMIZE")))
      require(changes.take(1).isEmpty, s"The immutable $label input snapshot has been modified.")
    }
    inputVersion -> snapshot
  }

  def input(spark: SparkSession, path: String, manifest: DurableRunManifest): DataFrame = {
    requireReady(manifest)
    require(version(spark, path, InputTable) == manifest.inputVersion.get,
      s"The immutable $label input snapshot has been modified. After initialization, " +
        s"do not OPTIMIZE or VACUUM the private $InputTable table; disable automatic maintenance for it.")
    val frame = read(spark, path, InputTable, manifest.inputVersion.get)
    validateSchema(frame, manifest.keyed(manifest.inputType))
    frame
  }

  def keyCount(frame: DataFrame, key: String): Long = {
    val counts = frame.agg(count(lit(1)), count(column(key)), countDistinct(column(key))).head()
    val total = counts.getLong(0)
    require(total == counts.getLong(1) && total == counts.getLong(2),
      s"Corrupt $label row identity: keys must be unique and non-null.")
    total
  }

  /** Creates an empty append-only outcome table keyed like the input snapshot. */
  def createOutcomes(spark: SparkSession, path: String, name: String, schema: StructType): Unit = {
    val physical = spec.codec.physical(schema).asInstanceOf[StructType]
    spark.createDataFrame(Collections.emptyList[Row](), physical).write.format("delta").mode("errorifexists")
      .save(child(path, name))
  }

  /** Pins outcome table `name` and checks that its keys are unique members of the input snapshot. */
  def ledger(spark: SparkSession, path: String, manifest: DurableRunManifest, name: String,
             schema: StructType, validateInputKeys: Boolean = true): DurableLedger = {
    val snapshot = input(spark, path, manifest)
    if (validateInputKeys) {
      require(keyCount(snapshot, manifest.keyColumn) == manifest.inputCount.get,
        s"$label input count does not match the immutable snapshot.")
    }
    val (pinned, rows) = latest(spark, path, name)
    validateSchema(rows, schema)
    val committed = keyCount(rows, manifest.keyColumn)
    val key = manifest.keyColumn
    require(rows.select(column(key)).join(snapshot.select(column(key)),
      Seq(key), "left_anti").limit(1).count() == 0L, s"$label $name contain unknown row keys.")
    require(committed <= manifest.inputCount.get &&
      (manifest.state != "complete" || committed == manifest.inputCount.get),
      s"$label completion state contradicts committed outcomes.")
    DurableLedger(pinned, rows, committed)
  }

  /** Selects up to `limit` input keys without a committed outcome. */
  def pendingKeys(snapshot: DataFrame, committed: DurableLedger, key: String, limit: Int): Seq[Any] =
    snapshot.select(column(key)).join(committed.rows.select(column(key)), Seq(key), "left_anti")
      .take(limit).map(_.get(0)).toSeq

  /** Appends one prepared batch while `token` owns the run, then verifies it added exactly `keys`. */
  def commitBatch(spark: SparkSession, path: String, manifest: DurableRunManifest, token: String, name: String,
                  schema: StructType, committed: DurableLedger, keys: Seq[Any], prepared: DataFrame,
                  event: String => Unit): DurableLedger = {
    assertOwner(spark, path, manifest, token)
    event("before_batch_commit")
    prepared.write.format("delta").mode("append").save(child(path, name))
    event("batch_committed")
    val after = ledger(spark, path, manifest, name, schema, validateInputKeys = false)
    require(after.count == committed.count + keys.length &&
      after.rows.filter(column(manifest.keyColumn).isin(keys: _*)).count() == keys.length,
      s"$label committed batch cardinality does not match the selected input keys.")
    after
  }

  /**
    * Commits outcomes for pending input keys to table `name`, at most `batchSize` keys per Delta commit, while
    * `token` owns the run. `prepare` receives the pinned input snapshot and selected keys and must only build
    * a lazy plan: its failures release ownership, while failures during or after a commit retain it.
    */
  def commitBatches(spark: SparkSession, path: String, manifest: DurableRunManifest, token: String, name: String,
                    schema: StructType, batchSize: Int, event: String => Unit)
                   (prepare: (DataFrame, Seq[Any]) => DataFrame): Unit = {
    @tailrec
    def next(committed: DurableLedger): Unit = {
      assertOwner(spark, path, manifest, token)
      val snapshot = input(spark, path, manifest)
      event("before_ledger_version_check")
      require(version(spark, path, name) == committed.version,
        s"$label committed outcomes changed outside the current owner.")
      val keys = pendingKeys(snapshot, committed, manifest.keyColumn, batchSize)
      if (keys.nonEmpty) {
        val prepared = releaseOnFailure(spark, path, manifest, token)(prepare(snapshot, keys))
        next(commitBatch(spark, path, manifest, token, name, schema, committed, keys, prepared, event))
      }
    }
    next(ledger(spark, path, manifest, name, schema))
  }

  /** Runs preparation that sends no requests after earlier actions finished, releasing ownership on failure. */
  def releaseOnFailure[T](spark: SparkSession, path: String, manifest: DurableRunManifest,
                          token: String)(prepare: => T): T = try prepare catch {
    case NonFatal(error) if !Thread.currentThread().isInterrupted =>
      try release(spark, path, manifest, token) catch {
        case releaseError: InterruptedException =>
          Thread.currentThread().interrupt()
          error.addSuppressed(releaseError)
        case NonFatal(releaseError) => error.addSuppressed(releaseError)
      }
      throw error
  }
}

private[ml] object DurableRunStore {
  val FormatVersion: Int = 2
  val ControlTable: String = "_control"
  val InputTable: String = "_input"
  val ControlSchema: StructType = StructType(Seq(
    StructField("formatVersion", IntegerType), StructField("runId", StringType),
    StructField("libraryVersion", StringType), StructField("sparkVersion", StringType),
    StructField("fingerprint", StringType), StructField("inputSchema", StringType),
    StructField("outputSchema", StringType), StructField("bindings", StringType),
    StructField("keyColumn", StringType), StructField("state", StringType),
    StructField("inputVersion", LongType), StructField("inputCount", LongType),
    StructField("owner", StringType)))
  private val ByteMask = 0xff
}
