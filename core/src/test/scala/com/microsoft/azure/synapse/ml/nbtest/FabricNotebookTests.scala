// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.nbtest

import com.microsoft.azure.synapse.ml.core.env.FileUtilities
import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.fabric.{FabricTestConstants, HasFabricOperationsConnection}

import java.io.{File, PrintWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.{ExecutorService, Executors, TimeUnit}
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.util.{Failure, Try}
import scala.util.control.NonFatal

trait HasFabricNotebookTestConnection extends HasFabricOperationsConnection {
  fabricClientId = Some(FabricTestConstants.INTEGRATION_APP_ID)
  fabricRedirectUri = Some(FabricTestConstants.INTEGRATION_REDIRECT_URI)

  protected def integrationWorkspaceId: String = FabricTestConstants.INTEGRATION_WORKSPACE_ID

  protected def cleanupStaleArtifacts(): Unit = {
    val dryRun = sys.env.getOrElse("SYNAPSEML_FABRIC_CLEANUP_DRY_RUN", "false")
    require(Set("true", "false")(dryRun), "SYNAPSEML_FABRIC_CLEANUP_DRY_RUN must be true or false")
    fabricWorkspaceId = Some(integrationWorkspaceId)
    fabric.cleanupTestArtifacts(dryRun.toBoolean)
  }

  protected final def captureFabricSetup[T](setup: => T): Try[T] = {
    try {
      Try(setup)
    } catch {
      case error: InterruptedException => Failure(error)
    }
  }

  protected final def getFabricSetup[T](setup: Try[T]): T = setup match {
    case Failure(error: InterruptedException) =>
      Thread.currentThread().interrupt()
      throw error
    case _ => setup.get
  }

  private lazy val preflight = captureFabricSetup(cleanupStaleArtifacts())

  protected final def ensureFabricPreflight(): Unit = getFabricSetup(preflight)

  // A cleanup preview must not change the workspace, so only suites that run jobs set the runtime.
  protected def alignWorkspaceRuntime(): Unit = FabricTestConstants.alignWorkspaceRuntime(integrationWorkspaceId)

  private lazy val storeSetup = captureFabricSetup {
    ensureFabricPreflight()
    alignWorkspaceRuntime()
    createTrackedStore()
  }

  protected final def preparedStore: String = getFabricSetup(storeSetup)

  private val artifactTracker =
    new FabricTestArtifactTracker(artifactId => fabric.deleteArtifact(artifactId))

  protected def trackArtifact(artifactId: String): String = artifactTracker.track(artifactId)

  protected def withTrackedArtifact[T](artifactId: String)(use: String => T): T =
    artifactTracker.withArtifact(artifactId)(use)

  protected def cleanupTrackedArtifacts(): Unit = artifactTracker.cleanup()

  protected def createTrackedStore(): String = trackArtifact(fabric.createStoreArtifact())

  protected final def withFabricJobFailure[T](notebookName: String)(job: => T): T = {
    try {
      job
    } catch {
      case error: InterruptedException =>
        Thread.currentThread().interrupt()
        throw error
      case NonFatal(t) =>
        throw new RuntimeException(s"Job failed for $notebookName", t)
    }
  }
}

class FabricTestCleanup extends TestBase with HasFabricNotebookTestConnection {
  test("Clean up owned Fabric test artifacts older than 24 hours") {
    ensureFabricPreflight()
  }
}

class FabricSmokeTests extends TestBase with HasFabricNotebookTestConnection {

  val trivialScript: String =
    """
      |from pyspark.sql import SparkSession
      |
      |spark = SparkSession.builder.getOrCreate()
      |
      |# Trivial 1+1 test
      |result = 1 + 1
      |assert result == 2, f"Expected 2, got {result}"
      |print(f"SUCCESS: 1 + 1 = {result}")
      |
      |spark.stop()
      |""".stripMargin

  lazy val notebookFile: File = {
    val dir = new File(System.getProperty("java.io.tmpdir"), "fabric-e2e-test")
    dir.mkdirs()
    val f = new File(dir, "OnePlusOne.py")
    val pw = new PrintWriter(f)
    try { pw.write(trivialScript) } finally { pw.close() }
    f
  }

  lazy val storeArtifactId: String = preparedStore

  test("OnePlusOne") {
    ensureFabricPreflight()
    runSmokeTest(storeArtifactId)
  }

  protected def runSmokeTest(storeId: String): Unit = {
    val notebookName = fabric.getBlobNameFromFilepath(notebookFile.getPath)
    withTrackedArtifact(fabric.createSJDArtifact(notebookFile.getPath)) { artifactId =>
      val notebookBlobPath = fabric.uploadNotebookToAzure(notebookFile)
      fabric.updateSJDArtifact(notebookBlobPath, artifactId, storeId, includePackages = false)
      blocking {
        Thread.sleep(3000) //scalastyle:ignore
      }
      val jobInstanceId = fabric.submitJob(artifactId)
      blocking {
        Thread.sleep(10000) //scalastyle:ignore
      }
      withFabricJobFailure(notebookName) {
        val result = Await.ready(
          fabric.monitorJob(artifactId, jobInstanceId),
          Duration(fabric.timeoutInMillis.toLong, TimeUnit.MILLISECONDS)).value.get
        assert(result.isSuccess)
      }
    }
  }

  override def afterAll(): Unit = {
    try {
      cleanupTrackedArtifacts()
    } finally {
      super.afterAll()
    }
  }
}

class FabricNotebookTests extends TestBase with HasFabricNotebookTestConnection {
  protected def discoverNotebooks(): Array[File] = {
    SharedNotebookE2ETestUtilities.generateNotebooks()
    val files = FileUtilities.recursiveListFiles(SharedNotebookE2ETestUtilities.NotebooksDir)
      .filter(_.getAbsolutePath.endsWith(".py"))
      .filter(f => FabricNotebookTests.IncludedNotebooks.exists(f.getName.startsWith))
      .sortBy(_.getAbsolutePath)
    files.foreach(FabricNotebookTests.rewriteWasbSchemes)
    files
  }

  val selectedPythonFiles: Array[File] = discoverNotebooks()

  selectedPythonFiles.foreach(x => println(s"Fabric notebook to be tested: $x"))
  assert(selectedPythonFiles.nonEmpty, "No notebooks found to test")

  lazy val storeArtifactId: String = preparedStore

  @volatile private var executorStarted = false
  protected def createNotebookExecutor(): ExecutorService =
    Executors.newFixedThreadPool(FabricNotebookTests.MaxConcurrency)

  lazy val executorService: ExecutorService = {
    val executor = createNotebookExecutor()
    executorStarted = true
    executor
  }
  implicit lazy val executionContext: ExecutionContext = ExecutionContext.fromExecutor(executorService)

  protected def notebookTimeout: Duration =
    Duration(fabric.timeoutInMillis.toLong, TimeUnit.MILLISECONDS)

  protected def nativeManifest: Option[String] = None

  protected def runNotebook(notebookFile: File, storeId: String): String =
    withTrackedArtifact(fabric.createSJDArtifact(notebookFile.getPath)) { artifactId =>
      val notebookBlobPath = fabric.uploadNotebookToAzure(notebookFile)
      fabric.updateSJDArtifact(notebookBlobPath, artifactId, storeId,
        includePackages = true, nativeManifest = nativeManifest)
      blocking { Thread.sleep(3000) } //scalastyle:ignore
      val jobInstanceId = fabric.submitJob(artifactId)
      blocking { Thread.sleep(10000) } //scalastyle:ignore
      Await.result(fabric.monitorJob(artifactId, jobInstanceId), notebookTimeout)
    }

  // Start the existing parallel workload only after the first selected test passes preflight.
  private lazy val submissions = captureFabricSetup {
    ensureFabricPreflight()
    val storeId = storeArtifactId
    selectedPythonFiles.map { notebookFile =>
      (Future(runNotebook(notebookFile, storeId)), notebookFile.getName)
    }
  }

  lazy val futures: Array[(Future[String], String)] = getFabricSetup(submissions)

  selectedPythonFiles.zipWithIndex.foreach { case (notebookFile, index) =>
    val notebookName = notebookFile.getName
    test(notebookName) {
      ensureFabricPreflight()
      val (future, submittedNotebookName) = futures(index)
      withFabricJobFailure(submittedNotebookName) {
        Await.result(future, notebookTimeout)
      }
    }
  }

  override def afterAll(): Unit = {
    try {
      FabricNotebookTests.shutdownAndCleanup(
        if (executorStarted) FabricNotebookTests.shutdownExecutor(executorService),
        cleanupTrackedArtifacts())
    } finally {
      super.afterAll()
    }
  }
}

object FabricNotebookTests {
  val MaxConcurrency: Int = 3

  // Include-based filtering: start with a small core set of self-contained notebooks
  // that don't require API keys (no Cognitive Services, OpenAI, etc.).
  // These cover the key SynapseML algorithms: LightGBM, VW, Causal Inference,
  // Classification, Regression, and Responsible AI.
  val IncludedNotebooks: Seq[String] = Seq(
    "ExploreAlgorithmsClassificationQuickstartTrainClassifier",
    "ExploreAlgorithmsRegressionQuickstartDataCleaning",
    "ExploreAlgorithmsRegressionQuickstartTrainRegressor",
    "ExploreAlgorithmsCausalInferenceQuickstartMeasureCausalEffects",
    "ExploreAlgorithmsResponsibleAIQuickstartDataBalanceAnalysis"
    // TODO: investigate InvalidPyFiles failures on Fabric SJDs:
    // "ExploreAlgorithmsLightGBMQuickstartClassificationRankingandRegression",
    // "ExploreAlgorithmsVowpalWabbitQuickstartClassificationQuantileRegressionandRegression",
    // "ExploreAlgorithmsVowpalWabbitQuickstartClassificationusingSparkMLVectors",
  )

  private val ExecutorShutdownTimeoutSeconds = 30L
  private val UniqueArtifactId = "[0-9a-fA-F]{32}"
  private val StoreArtifactName = s"^(Lakehouse|Warehouse)\\d{14}(?:$UniqueArtifactId)?$$".r
  private val SJDArtifactName =
    s"^(.+)-\\d{8}-\\d{2}-\\d{2}-\\d{2}(?:-$UniqueArtifactId)?$$".r
  private val TestSJDNames = IncludedNotebooks.toSet ++ Set("OnePlusOne", "fabric_native_x64")

  private[nbtest] def shutdownExecutor(executorService: ExecutorService): Unit = {
    shutdownExecutor(executorService, ExecutorShutdownTimeoutSeconds, TimeUnit.SECONDS)
  }

  private[nbtest] def shutdownExecutor(executorService: ExecutorService,
                                       timeout: Long,
                                       timeUnit: TimeUnit): Unit = {
    try {
      executorService.shutdown()
      if (!executorService.awaitTermination(timeout, timeUnit)) {
        executorService.shutdownNow()
        if (!executorService.awaitTermination(timeout, timeUnit)) {
          throw new IllegalStateException("Fabric notebook tasks did not stop before artifact cleanup")
        }
      }
    } catch {
      case e: InterruptedException =>
        executorService.shutdownNow()
        Thread.currentThread().interrupt()
        throw e
    }
  }

  private[nbtest] def shutdownAndCleanup(shutdown: => Unit, cleanup: => Unit): Unit = {
    val failures = ListBuffer.empty[Throwable]
    var interrupted = false
    try {
      shutdown
    } catch {
      case error: InterruptedException =>
        interrupted = true
        failures += error
      case NonFatal(error) => failures += error
    }
    try {
      cleanup
    } catch {
      case error: InterruptedException =>
        interrupted = true
        failures += error
      case NonFatal(error) => failures += error
    }
    if (interrupted) {
      Thread.currentThread().interrupt()
    }
    failures.headOption.foreach { failure =>
      failures.tail.foreach(failure.addSuppressed)
      throw failure
    }
  }

  private val WasbStringLiteralPattern =
    """(?<![fF])(["'])(wasbs?://[^/"'@\s]+@[^/"'\s]+\.blob\.core\.windows\.net/[^"'\s]+)\1""".r

  private val WasbStagingHelperMarker = "def _synapseml_stage_wasb("

  private val WasbStagingHelper: String =
    """def _synapseml_stage_wasb(url):
      |    import tempfile
      |    import urllib.parse
      |    import urllib.request
      |    import uuid
      |    import xml.etree.ElementTree as ET
      |    from pyspark.sql import SparkSession
      |
      |    parsed = urllib.parse.urlsplit(url)
      |    if parsed.scheme not in ("wasb", "wasbs") or "@" not in parsed.netloc:
      |        return url
      |    container, host = parsed.netloc.split("@", 1)
      |    prefix = parsed.path.lstrip("/").rstrip("/")
      |    if not container or not host or not prefix:
      |        raise ValueError(f"Unsupported WASB URL: {url}")
      |
      |    base_url = f"https://{host}/{container}"
      |    blobs = []
      |    marker = ""
      |    while True:
      |        list_url = (
      |            f"{base_url}?restype=container&comp=list"
      |            f"&prefix={urllib.parse.quote(prefix, safe='/')}"
      |        )
      |        if marker:
      |            list_url += f"&marker={urllib.parse.quote(marker, safe='')}"
      |        with urllib.request.urlopen(list_url, timeout=60) as resp:
      |            root = ET.fromstring(resp.read())
      |        for blob in root.findall(".//Blob"):
      |            name = blob.findtext("Name")
      |            if name:
      |                blobs.append(name)
      |        marker = (root.findtext("NextMarker") or "").strip()
      |        if not marker:
      |            break
      |
      |    dir_prefix = prefix + "/"
      |    matched = [b for b in blobs if b == prefix or b.startswith(dir_prefix)]
      |    children = [b for b in matched if b.startswith(dir_prefix)]
      |    if children:
      |        child_set = set(children)
      |        files = [
      |            b for b in children
      |            if not b.endswith("/")
      |            and not any(other.startswith(b + "/") for other in child_set)
      |        ]
      |    else:
      |        files = [b for b in matched if b == prefix]
      |    if not files:
      |        raise RuntimeError(f"No public blobs found for {url}")
      |
      |    spark = SparkSession.builder.getOrCreate()
      |    jvm = spark._jvm
      |    hconf = spark._jsc.hadoopConfiguration()
      |    default_fs = jvm.org.apache.hadoop.fs.FileSystem.get(hconf)
      |    run_id = uuid.uuid4().hex
      |    if default_fs.getUri().getScheme() == "file":
      |        root_path = jvm.org.apache.hadoop.fs.Path(
      |            tempfile.mkdtemp(prefix="synapseml_wasb_"), prefix
      |        )
      |    else:
      |        root_path = jvm.org.apache.hadoop.fs.Path(
      |            f"Files/_synapseml_wasb/{run_id}/{prefix}"
      |        )
      |    fs = root_path.getFileSystem(hconf)
      |    qualified_root = fs.makeQualified(root_path)
      |
      |    for blob_name in files:
      |        if children:
      |            rel = blob_name[len(dir_prefix):]
      |            dest = jvm.org.apache.hadoop.fs.Path(qualified_root, rel)
      |        else:
      |            dest = qualified_root
      |        parent = dest.getParent()
      |        if parent is not None:
      |            fs.mkdirs(parent)
      |        blob_url = f"{base_url}/{urllib.parse.quote(blob_name, safe='/')}"
      |        with urllib.request.urlopen(blob_url, timeout=60) as resp:
      |            out = fs.create(dest, True)
      |            try:
      |                while True:
      |                    chunk = resp.read(65536)
      |                    if not chunk:
      |                        break
      |                    out.write(chunk)
      |            finally:
      |                out.close()
      |    return qualified_root.toString()
      |""".stripMargin

  // Fabric Runtime 2.1 removed the WASB driver, and public FNS blob accounts such as
  // mmlspark cannot be read anonymously over ABFS (DFS returns HTTP 409 and ABFS has no
  // anonymous auth). Stage public wasb(s):// datasets over anonymous HTTPS into the
  // SJD's attached Default Lakehouse before Spark reads them.
  private[nbtest] def rewriteWasbSchemes(content: String): String = {
    if (content.contains(WasbStagingHelperMarker) || WasbStringLiteralPattern.findFirstIn(content).isEmpty) {
      content
    } else {
      val rewrittenBody = WasbStringLiteralPattern.replaceAllIn(
        content,
        m => scala.util.matching.Regex.quoteReplacement(s"_synapseml_stage_wasb(${m.matched})")
      )
      val lines = rewrittenBody.split("\n", -1).toVector
      val headerEnd = lines.indexWhere { line =>
        val trimmed = line.trim
        trimmed.nonEmpty &&
          !trimmed.startsWith("#!") &&
          !trimmed.startsWith("# -*-") &&
          !trimmed.startsWith("# coding:") &&
          !trimmed.startsWith("from __future__ import ")
      }
      val insertAt = if (headerEnd < 0) lines.length else headerEnd
      (lines.take(insertAt) ++ Vector("", WasbStagingHelper, "") ++ lines.drop(insertAt)).mkString("\n")
    }
  }

  private[nbtest] def rewriteWasbSchemes(file: File): Unit = {
    val content = Files.readString(file.toPath, StandardCharsets.UTF_8)
    val rewritten = rewriteWasbSchemes(content)
    if (rewritten != content) {
      Files.writeString(file.toPath, rewritten, StandardCharsets.UTF_8)
    }
  }

  private[nbtest] def isTestArtifactName(displayName: String): Boolean = {
    displayName match {
      case StoreArtifactName(_) => true
      case SJDArtifactName(name) => TestSJDNames(name)
      case _ => false
    }
  }
}
