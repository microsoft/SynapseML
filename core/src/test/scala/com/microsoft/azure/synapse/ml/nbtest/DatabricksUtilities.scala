// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.nbtest

import com.microsoft.azure.synapse.ml.Secrets
import com.microsoft.azure.synapse.ml.build.BuildInfo
import com.microsoft.azure.synapse.ml.core.env.FileUtilities
import com.microsoft.azure.synapse.ml.core.env.PackageUtils._
import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.io.http.RESTHelpers
import com.microsoft.azure.synapse.ml.nbtest.DatabricksUtilities.{TimeoutInMillis, monitorJob}
import com.microsoft.azure.synapse.ml.nbtest.SprayImplicits._
import org.apache.commons.io.IOUtils
import org.apache.http.client.config.RequestConfig
import org.apache.http.client.methods.{HttpGet, HttpPost, HttpRequestBase}
import org.apache.http.entity.StringEntity
import org.sparkproject.guava.io.BaseEncoding
import spray.json.DefaultJsonProtocol._
import spray.json.{JsArray, JsObject, JsValue, _}

import java.io.{File, FileInputStream}
import java.time.{Instant, LocalDateTime}
import java.util.Locale
import java.util.concurrent.{Executors, TimeUnit, TimeoutException}
import scala.collection.mutable
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.util.Random
import com.microsoft.azure.synapse.ml.io.http.RESTHelpers.retry


object DatabricksUtilities {

  // ADB Info
  val Region = "eastus"
  val PoolName = "synapseml-build-17.3"
  // Instance pools are runtime-agnostic, so Spark 4.0 shares the migrated T4 pool instead of
  // duplicating GPU quota. The 17.3-gpu pool is backed by Standard_NC6s_v3 nodes and therefore
  // fails the GpuPoolNodeType check that master added.
  val GpuPoolName = "synapseml-build-14.3-gpu"
  private[nbtest] val GpuPoolNodeType = "Standard_NC16as_T4_v3"
  private[nbtest] val GpuWorkersPerRun = 1
  private[nbtest] val GpuConcurrentRuns = 3
  private[nbtest] val GpuPoolMinimumCapacity = GpuWorkersPerRun * GpuConcurrentRuns
  val AdbRuntime = "17.3.x-scala2.13"
  // https://docs.databricks.com/en/release-notes/runtime/17.3lts-ml.html
  val AdbGpuRuntime = "17.3.x-gpu-ml-scala2.13"
  val NumWorkers = 5
  val AutoTerminationMinutes = 15

  private[nbtest] val AadAuthType = "aad"
  private[nbtest] val PatAuthType = "pat"
  private[nbtest] val DatabricksAadResource = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
  private[nbtest] val AzureManagementResource = "https://management.core.windows.net/"
  private[nbtest] val AadWorkspaceHost = "adb-1885762835647850.10.azuredatabricks.net"
  private[nbtest] val AadWorkspaceResourceId =
    "/subscriptions/e342c2c0-f844-4b18-9208-52c8c234c30e/resourceGroups/" +
      "marhamil-mmlspark/providers/Microsoft.Databricks/workspaces/synapseml-build-adb"
  private val TokenRefreshBufferSeconds = 5 * 60L

  private[nbtest] final case class WorkspaceConfig(host: String, resourceId: String)

  private[nbtest] final class AadHeaderCache(
      tokenProvider: String => Secrets.ExpiringAccessToken,
      workspaceConfig: () => WorkspaceConfig,
      clock: () => Instant = () => Instant.now()) {

    @volatile private var cachedHeaders: Option[(Instant, Seq[(String, String)])] = None

    def getValidHeaders(): Seq[(String, String)] = synchronized {
      val config = workspaceConfig()
      val now = clock()
      cachedHeaders.filter { case (expiresAt, _) => hasSufficientTokenLifetime(expiresAt, now) }
        .map(_._2)
        .getOrElse {
          val databricksToken = requireToken(tokenProvider(DatabricksAadResource), "Databricks")
          val managementToken = requireToken(tokenProvider(AzureManagementResource), "Azure management")
          val expiresAt = if (databricksToken.expiresAt.isBefore(managementToken.expiresAt)) {
            databricksToken.expiresAt
          } else {
            managementToken.expiresAt
          }
          val headers = aadAuthHeaderValues(
            databricksToken.value,
            managementToken.value,
            config.resourceId
          )
          cachedHeaders = Some(expiresAt -> headers)
          headers
        }
    }

    private def requireToken(token: Secrets.ExpiringAccessToken, name: String): Secrets.ExpiringAccessToken = {
      if (token.value.trim.isEmpty) {
        throw new IllegalStateException(s"$name access token was empty")
      }
      token
    }
  }

  private lazy val AuthType: String =
    sys.env.getOrElse("MML_ADB_AUTH_TYPE", PatAuthType).toLowerCase(Locale.ROOT)

  private def requiredEnv(environment: Map[String, String], name: String): String = {
    environment.get(name).map(_.trim).filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(s"$name must be set when MML_ADB_AUTH_TYPE=$AadAuthType")
    }
  }

  private[nbtest] def aadWorkspaceConfig(environment: Map[String, String]): WorkspaceConfig = {
    val host = requiredEnv(environment, "MML_ADB_WORKSPACE_HOST")
    val resourceId = requiredEnv(environment, "MML_ADB_WORKSPACE_RESOURCE_ID")
    if (host != AadWorkspaceHost || resourceId != AadWorkspaceResourceId) {
      throw new IllegalArgumentException(
        "Databricks AAD authentication is restricted to the trusted SynapseML build workspace")
    }
    WorkspaceConfig(host, resourceId)
  }

  private lazy val TrustedAadWorkspace = aadWorkspaceConfig(sys.env)

  private[nbtest] def hasSufficientTokenLifetime(expiresAt: Instant, now: Instant): Boolean = {
    expiresAt.isAfter(now.plusSeconds(TokenRefreshBufferSeconds))
  }

  private[nbtest] def aadAuthHeaderValues(
      databricksToken: String,
      managementToken: String,
      resourceId: String): Seq[(String, String)] = {
    Seq(
      "Authorization" -> s"Bearer $databricksToken",
      "X-Databricks-Azure-SP-Management-Token" -> managementToken,
      "X-Databricks-Azure-Workspace-Resource-Id" -> resourceId
    )
  }

  private val AadHeaders = new AadHeaderCache(
    Secrets.getAccessTokenWithExpiry,
    () => TrustedAadWorkspace
  )

  private def aadAuthHeaders: Seq[(String, String)] = AadHeaders.getValidHeaders()

  private lazy val PatAuthHeaders: Seq[(String, String)] = {
    val token = sys.env.getOrElse("MML_ADB_TOKEN", Secrets.AdbToken)
    val authValue = "Basic " + BaseEncoding.base64()
      .encode(("token:" + token).getBytes("UTF-8"))
    Seq("Authorization" -> authValue)
  }

  private[nbtest] def selectAuthHeaders(
      authType: String,
      aadHeaders: => Seq[(String, String)],
      patHeaders: => Seq[(String, String)]): Seq[(String, String)] = authType match {
    case AadAuthType => aadHeaders
    case PatAuthType => patHeaders
    case other =>
      throw new IllegalArgumentException(
        s"Unsupported MML_ADB_AUTH_TYPE '$other'. Expected '$AadAuthType' or '$PatAuthType'.")
  }

  private def authHeaders: Seq[(String, String)] = {
    selectAuthHeaders(AuthType, aadAuthHeaders, PatAuthHeaders)
  }

  private[nbtest] def disableRedirects(request: HttpRequestBase): Unit = {
    val currentConfig = Option(request.getConfig).getOrElse(RESTHelpers.RequestConfigVal)
    request.setConfig(RequestConfig.copy(currentConfig).setRedirectsEnabled(false).build())
  }

  private def addAuthHeaders(request: HttpRequestBase): Unit = {
    disableRedirects(request)
    authHeaders.foreach { case (name, value) => request.addHeader(name, value) }
  }

  lazy val PoolId: String = getPoolIdByName(PoolName)
  lazy val GpuPoolId: String =
    getPoolIdByNameAndNodeType(GpuPoolName, GpuPoolNodeType, GpuPoolMinimumCapacity)
  lazy val ClusterName = s"mmlspark-build-${LocalDateTime.now()}"
  lazy val GPUClusterName = s"mmlspark-build-gpu-${LocalDateTime.now()}"
  lazy val RapidsClusterName = s"mmlspark-build-rapids-${LocalDateTime.now()}"

  val Folder = s"/SynapseMLBuild/build_${BuildInfo.version}"
  val ScalaVersion: String = BuildInfo.scalaVersion.split(".".toCharArray).dropRight(1).mkString(".")

  val PipPackages: Seq[String] = Seq(
    "nltk",
    "bs4",
    "plotly",
    "Pillow",
    "onnxmltools==1.7.0",
    "lightgbm",
    "mlflow==2.21.3",
    "langchain==1.3.14",
    "langchain-classic==1.0.8",
    "langchain-community==0.4.2",
    "langchain-openai==1.4.0",
    "openai==2.47.0",
    "pdf2image",
    "pdfminer.six",
    "sqlparse",
    // "raiwidgets", // Broken on ADB
    "interpret-community",
    "numpy==1.26.4",
    "unstructured==0.10.24",
    "pytesseract"
  )

  private[nbtest] def workspaceHost(authType: String, aadHost: => String): String = {
    authType match {
      case AadAuthType => aadHost
      case PatAuthType => s"$Region.azuredatabricks.net"
      case other =>
        throw new IllegalArgumentException(
          s"Unsupported MML_ADB_AUTH_TYPE '$other'. Expected '$AadAuthType' or '$PatAuthType'.")
    }
  }

  def baseURL(apiVersion: String): String = {
    s"https://${workspaceHost(AuthType, TrustedAadWorkspace.host)}/api/$apiVersion/"
  }

  val Libraries: String = (
    List(Map("maven" -> Map("coordinates" -> PackageMavenCoordinate, "repo" -> PackageRepository))) ++
      PipPackages.map(p => Map("pypi" -> Map("package" -> p)))
    ).toJson.compactPrint

  // TODO: install synapse.ml.dl wheel package here
  val GPULibraries: String = List(
    Map("maven" -> Map("coordinates" -> PackageMavenCoordinate, "repo" -> PackageRepository)),
    Map("pypi" -> Map("package" -> "pytorch-lightning==1.5.0")),
    Map("pypi" -> Map("package" -> "transformers==4.49.0")),
    Map("pypi" -> Map("package" -> "huggingface-hub==0.26.0")),
    Map("pypi" -> Map("package" -> "sentence-transformers==4.0.2")),
    Map("pypi" -> Map("package" -> "jinja2==3.1.6")),
    Map("pypi" -> Map("package" -> "petastorm==0.12.1")),
    Map("pypi" -> Map("package" -> "protobuf==5.29.4")),
    Map("pypi" -> Map("package" -> "accelerate==0.26.0"))
  ).toJson.compactPrint

  val RapidsInitScripts: String = List(
    Map("workspace" -> Map("destination" -> "/InitScripts/init-rapidsml-cuda-11.8.sh"))
  ).toJson.compactPrint

  // Execution Params
  // Per-notebook timeout: 20 min for most notebooks.
  // Observed max actual execution time is ~7 min for CPU notebooks.
  // GPU fine-tuning notebooks can take up to 25 min, so GPU tests override this.
  val TimeoutInMillis: Int = 20 * 60 * 1000

  val DocsDir = FileUtilities.join(BuildInfo.baseDirectory.getParent, "docs").getCanonicalFile()
  val NotebookFiles: Array[File] = FileUtilities.recursiveListFiles(DocsDir)
    .filter(_.toString.endsWith(".ipynb"))

  val ParallelizableNotebooks: Seq[File] = NotebookFiles.filterNot(_.isDirectory)

  val CPUNotebooks: Seq[File] = ParallelizableNotebooks
    // Requires user-supplied CU resource/storage; covered by the loopback notebook test.
    .filterNot(_.getName == "Quickstart - Azure Content Understanding in Spark.ipynb")
    // Requires a Fabric runtime with managed Content Understanding.
    .filterNot(_.getName == "Quickstart - Content Understanding in Fabric.ipynb")
    .filterNot(_.getAbsolutePath.contains("Fine-tune"))
    .filterNot(_.getAbsolutePath.contains("GPU"))
    .filterNot(_.getAbsolutePath.contains("Phi Model"))
    .filterNot(_.getAbsolutePath.contains("Language Model"))
    .filterNot(_.getAbsolutePath.contains("Audiobooks")) // TODO Remove this by fixing auth
    .filterNot(_.getAbsolutePath.contains("Art")) // TODO Remove this by fixing performance
    .filterNot(_.getAbsolutePath.contains("Explanation Dashboard")) // TODO Remove this exclusion
    .filterNot(_.getAbsolutePath.contains("Isolation Forests")) // TODO Remove this exclusion when raiwidgets is fixed
    .filterNot(_.getAbsolutePath.contains("Snow Leopard Detection")) // TODO Remove this exclusion
    .filterNot(_.getAbsolutePath.contains("Flooding Risk")) // Azure Maps Spatial API retired 9/30/2025
    .filterNot(_.getAbsolutePath.contains("Geospatial Services")) // Azure Maps Spatial API retired 9/30/2025
    // Opt-in model calls are qualified separately from automatic notebook jobs.
    .filterNot(_.getName == "AIPrompt.ipynb")
    .filterNot(_.getName == "Quickstart - Durable AI results.ipynb")

  // Exclude streaming server notebook from parallel CPU partitions — its server.stop()
  // cancels all SparkContext jobs on Spark 4.0, killing concurrent notebooks.
  val CPUNotebooksParallel: Seq[File] = CPUNotebooks
    .filterNot(_.getAbsolutePath.contains("Deploying a Classifier"))

  // Streaming notebook runs alone in its own partition
  val StreamingNotebooks: Seq[File] = CPUNotebooks
    .filter(_.getAbsolutePath.contains("Deploying a Classifier"))

  // Split CPU notebooks into 5 partitions for parallel ADO matrix jobs.
  // Each partition creates its own cluster, so all 5 run simultaneously.
  // Sort by absolute path for stable, deterministic partitioning across machines.
  private val SortedCPUNotebooks = CPUNotebooksParallel.sortBy(_.getAbsolutePath)
  val NumCPUPartitions = 5
  def cpuNotebookPartition(partIndex: Int): Seq[File] = {
    SortedCPUNotebooks.zipWithIndex.filter(_._2 % NumCPUPartitions == partIndex).map(_._1)
  }

  val GPUNotebooks: Seq[File] = ParallelizableNotebooks.filter { file =>
    file.getAbsolutePath.contains("Fine-tune") || file.getAbsolutePath.contains("Phi Model")
  }.sortBy(_.getAbsolutePath)

  def gpuNotebook(index: Int): Seq[File] = Seq(GPUNotebooks(index))

  val RapidsNotebooks: Seq[File] = ParallelizableNotebooks.filter(_.getAbsolutePath.contains("GPU"))

  def databricksGet(path: String, apiVersion: String = "2.0"): JsValue = {
    val request = new HttpGet(baseURL(apiVersion) + path)
    addAuthHeaders(request)
    val random = new Random() // Use a jittered retry to avoid overwhelming
    RESTHelpers.sendAndParseJson(request, backoffs = List.fill(3) {
      1000 + random.nextInt(1000)
    })
  }

  //TODO convert all this to typed code
  def databricksPost(path: String, body: String, apiVersion: String = "2.0"): JsValue = {
    val request = new HttpPost(baseURL(apiVersion) + path)
    addAuthHeaders(request)
    request.setEntity(new StringEntity(body))
    RESTHelpers.sendAndParseJson(request)
  }

  def getClusterIdByName(name: String): String = {
    val jsonObj = databricksGet("clusters/list")
    val cluster = jsonObj.select[Array[JsValue]]("clusters")
      .filter(_.select[String]("cluster_name") == name).head
    cluster.select[String]("cluster_id")
  }

  def getPoolIdByName(name: String): String = {
    val jsonObj = databricksGet("instance-pools/list", apiVersion = "2.0")
    selectPoolId(jsonObj, name, None)
  }

  private def getPoolIdByNameAndNodeType(
      name: String,
      nodeType: String,
      minimumCapacity: Int): String = {
    val jsonObj = databricksGet("instance-pools/list", apiVersion = "2.0")
    selectPoolId(jsonObj, name, Some(nodeType), Some(minimumCapacity))
  }

  private[nbtest] def selectPoolId(
      jsonObj: JsValue,
      name: String,
      expectedNodeType: Option[String],
      expectedMinimumCapacity: Option[Int] = None): String = {
    val namedPools = jsonObj.select[Array[JsValue]]("instance_pools")
      .filter(_.select[String]("instance_pool_name") == name)
    if (namedPools.isEmpty) {
      throw new IllegalArgumentException(s"Databricks instance pool '$name' was not found")
    }

    val nodeTypePools = expectedNodeType match {
      case Some(expected) =>
        val matchingPools = namedPools.filter(_.select[String]("node_type_id") == expected)
        if (matchingPools.isEmpty) {
          val actualNodeTypes = namedPools
            .map(_.select[String]("node_type_id"))
            .distinct
            .sorted
            .map(nodeType => s"'$nodeType'")
            .mkString(", ")
          throw new IllegalArgumentException(
            s"Databricks instance pool '$name' uses node type(s) $actualNodeTypes; expected '$expected'")
        }
        matchingPools
      case None => namedPools
    }
    val capacityPools = expectedMinimumCapacity match {
      case Some(expected) =>
        val matchingPools = nodeTypePools.filter(_.select[Int]("max_capacity") >= expected)
        if (matchingPools.isEmpty) {
          val actualCapacities = nodeTypePools
            .map(_.select[Int]("max_capacity"))
            .distinct
            .sorted
            .mkString(", ")
          throw new IllegalArgumentException(
            s"Databricks instance pool '$name' has maximum capacity value(s) $actualCapacities; " +
              s"expected at least $expected")
        }
        matchingPools
      case None => nodeTypePools
    }
    capacityPools.head.select[String]("instance_pool_id")
  }

  def workspaceMkDir(dir: String): Unit = {
    val body = s"""{"path": "$dir"}"""
    databricksPost("workspace/mkdirs", body)
    ()
  }

  def uploadNotebook(file: File, dest: String): Unit = {
    val content = BaseEncoding.base64().encode(
      IOUtils.toByteArray(new FileInputStream(file)))
    val body =
      s"""
         |{
         |  "content": "$content",
         |  "path": "$dest",
         |  "overwrite": true,
         |  "format": "JUPYTER"
         |}
       """.stripMargin
    databricksPost("workspace/import", body)
    ()
  }

  def uploadFileToDBFS(file: File, dest: String): Unit = {
    val content = BaseEncoding.base64().encode(
      IOUtils.toByteArray(new FileInputStream(file)))
    val body =
      s"""
         |{
         |  "contents": "$content",
         |  "path": "$dest",
         |  "overwrite": true
         |}
       """.stripMargin
    databricksPost("dbfs/put", body)
    ()
  }

  def workspaceRmDir(dir: String): Unit = {
    val body = s"""{"path": "$dir", "recursive":true}"""
    databricksPost("workspace/delete", body)
    ()
  }

  def createClusterInPool(clusterName: String,
                          sparkVersion: String,
                          numWorkers: Int,
                          poolId: String,
                          initScripts: String = "[]",
                          memory: Option[String] = None,
                          driverInstancePoolId: Option[String] = None): String = {
    databricksPost("clusters/create", createClusterRequest(
      clusterName,
      sparkVersion,
      numWorkers,
      poolId,
      initScripts,
      memory,
      driverInstancePoolId
    )).select[String]("cluster_id")
  }

  private[nbtest] def createClusterRequest(clusterName: String,
                                           sparkVersion: String,
                                           numWorkers: Int,
                                           poolId: String,
                                           initScripts: String = "[]",
                                           memory: Option[String] = None,
                                           driverInstancePoolId: Option[String] = None): String = {
    val memoryConf = memory.map { m =>
      s"""
         |"spark.executor.memory": "$m",
         |"spark.driver.memory": "$m",
         |""".stripMargin
    }.getOrElse("")

    val driverPoolConf = driverInstancePoolId
      .map(id => s""""driver_instance_pool_id": "$id",""")
      .getOrElse("")

    s"""
      |{
      |  "cluster_name": "$clusterName",
      |  "spark_version": "$sparkVersion",
      |  "num_workers": $numWorkers,
      |  "autotermination_minutes": $AutoTerminationMinutes,
      |  "instance_pool_id": "$poolId",
      |  $driverPoolConf
      |  "spark_conf": {
      |        $memoryConf
      |        "spark.sql.shuffle.partitions": "auto"
      |  },
      |  "spark_env_vars": {
      |     "PYSPARK_PYTHON": "/databricks/python3/bin/python3"
      |   },
      |  "init_scripts": $initScripts
      |}
     """.stripMargin
  }

  def installLibraries(clusterId: String, libraries: String): Unit = {
    databricksPost("libraries/install",
      s"""
         |{
         | "cluster_id": "$clusterId",
         | "libraries": $libraries
         |}
      """.stripMargin)
    ()
  }

  def uninstallLibraries(clusterId: String): Unit = {
    val body =
      s"""
         |{
         | "cluster_id": "$clusterId",
         | "libraries": $Libraries
         |}
      """.stripMargin
    println(body)
    databricksPost("libraries/uninstall", body)
    ()
  }

  def restartCluster(clusterId: String): Unit = {
    databricksPost("clusters/restart", s"""{"cluster_id":"$clusterId"}""")
    ()
  }

  def terminateCluster(clusterId: String): Unit = {
    databricksPost("clusters/delete", s"""{"cluster_id":"$clusterId"}""")
    ()
  }

  def permanentDeleteCluster(clusterId: String): Unit = {
    databricksPost("clusters/permanent-delete", s"""{"cluster_id":"$clusterId"}""")
    ()
  }

  private[nbtest] def getClusterStatus(clusterId: String): DatabricksClusterStartup.ClusterStatus = {
    DatabricksClusterStartup.parseClusterStatus(databricksGet(s"clusters/get?cluster_id=$clusterId"))
  }

  private[nbtest] def createSubmitRunRequest(
      clusterId: String,
      notebookPath: String,
      timeoutSeconds: Int,
      baseParameters: Map[String, String]): String = {
    val baseParametersJson = baseParameters.toJson.compactPrint
    s"""
      |{
      |  "run_name": "test1",
      |  "existing_cluster_id": "$clusterId",
      |  "timeout_seconds": $timeoutSeconds,
      |  "notebook_task": {
      |    "notebook_path": "$notebookPath",
      |    "base_parameters": $baseParametersJson
      |  }
      |}
     """.stripMargin
  }

  def submitRun(
      clusterId: String,
      notebookPath: String,
      timeoutSeconds: Int = TimeoutInMillis / 1000,
      baseParameters: Map[String, String] = Map.empty): Long = {
    val body = createSubmitRunRequest(clusterId, notebookPath, timeoutSeconds, baseParameters)
    databricksPost("jobs/runs/submit", body).select[Long]("run_id")
  }

  def isClusterActive(clusterId: String): Boolean = {
    val status = getClusterStatus(clusterId)
    println(s"Cluster State: ${status.state}")
    status.state == "RUNNING"
  }

  def areLibrariesInstalled(clusterId: String): Boolean = {
    val clusterObj = databricksGet(s"libraries/cluster-status?cluster_id=$clusterId")
    val libraryStatuses = clusterObj.asInstanceOf[JsObject].fields("library_statuses")
      .asInstanceOf[JsArray].elements
    if (libraryStatuses.exists(_.select[String]("status") == "FAILED")) {
      val error = libraryStatuses.filter(_.select[String]("status") == "FAILED").toJson.compactPrint
      throw new RuntimeException(s"Library Installation Failure: $error")
    }
    libraryStatuses.forall(_.select[String]("status") == "INSTALLED")
  }

  private def getRunStatuses(runId: Long): (String, Option[String]) = {
    val runObj = databricksGet(s"jobs/runs/get?run_id=$runId")
    val stateObj = runObj.select[JsObject]("state")
    val lifeCycleState = stateObj.select[String]("life_cycle_state")
    if (lifeCycleState == "TERMINATED") {
      val resultState = stateObj.select[String]("result_state")
      (lifeCycleState, Some(resultState))
    } else {
      (lifeCycleState, None)
    }
  }

  def getRunUrlAndNBName(runId: Long): (String, String) = {
    val runObj = databricksGet(s"jobs/runs/get?run_id=$runId").asJsObject()
    val url = runObj.select[String]("run_page_url")
      .replaceAll("westus", Region) //TODO this seems like an ADB bug
    val nbName = runObj.select[String]("task.notebook_task.notebook_path")
    (url, nbName)
  }

  def monitorJob(runId: Long,
                 timeout: Int,
                 interval: Int = 10000,
                 logLevel: Int = 1): Unit = {
    var finalState: Option[String] = None
    var lifeCycleState: String = "Not Started"
    val startTime = System.currentTimeMillis()
    val (url, nbName) = getRunUrlAndNBName(runId)
    if (logLevel >= 1) println(s"Started Monitoring notebook $nbName, url: $url")

    while (finalState.isEmpty & //scalastyle:ignore while
      (System.currentTimeMillis() - startTime) < timeout &
      lifeCycleState != "INTERNAL_ERROR"
    ) {
      val (lcs, fs) = getRunStatuses(runId)
      finalState = fs
      lifeCycleState = lcs
      if (logLevel >= 2) println(s"Job $runId state: $lifeCycleState")
      blocking {
        val random = new Random() // Use a jittered retry to avoid overwhelming
        Thread.sleep(interval.toLong + random.nextInt(1000))
      }
    }

    finalState match {
      case Some("SUCCESS") =>
        if (logLevel >= 1) println(s"Notebook $nbName Succeeded")
      case Some(state) =>
        throw new RuntimeException(s"Notebook $nbName failed with state $state. " +
          s"For more information check the run page: \n$url\n")
      case None if lifeCycleState == "INTERNAL_ERROR" =>
        throw new RuntimeException(s"Notebook $nbName failed with state $lifeCycleState. " +
          s"For more information check the run page: \n$url\n")
      case None =>
        throw new TimeoutException(s"Notebook $nbName timed out after $timeout ms," +
          s" job in state $lifeCycleState, " +
          s" For more information check the run page: \n$url\n ")
    }
  }

  def runNotebook(
      clusterId: String,
      notebookFile: File,
      timeoutSeconds: Int = TimeoutInMillis / 1000,
      baseParameters: Map[String, String] = Map.empty): Unit = {
    val dirPaths = DocsDir.toURI.relativize(notebookFile.getParentFile.toURI).getPath
    val folderToCreate = Folder + "/" + dirPaths
    println(s"Creating folder $folderToCreate")
    workspaceMkDir(folderToCreate)
    val destination: String = folderToCreate + notebookFile.getName
    uploadNotebook(notebookFile, destination)
    val runId: Long = submitRun(clusterId, destination, timeoutSeconds, baseParameters)
    val run: DatabricksNotebookRun = DatabricksNotebookRun(runId, notebookFile.getName, timeoutSeconds * 1000)
    println(s"Successfully submitted job run id ${run.runId} for notebook ${run.notebookName}")
    DatabricksState.JobIdsToCancel.append(run.runId)
    run.monitor(logLevel = 0)
  }

  def cancelRun(runId: Long): Unit = {
    println(s"Cancelling job $runId")
    databricksPost("jobs/runs/cancel", s"""{"run_id": $runId}""")
    ()
  }

  def listActiveJobs(clusterId: String): Vector[Long] = {
    //TODO this only gets the first 1k running jobs, full solution would page results
    databricksGet("jobs/runs/list?active_only=true&limit=1000")
      .asJsObject.fields.get("runs").map { runs =>
        runs.asInstanceOf[JsArray].elements.flatMap {
          case run if clusterId == run.select[String]("cluster_instance.cluster_id") =>
            Some(run.select[Long]("run_id"))
          case _ => None
        }
      }.getOrElse(Array().toVector: Vector[Long])
  }

  def listInstalledLibraries(clusterId: String): Vector[JsValue] = {
    databricksGet(s"libraries/cluster-status?cluster_id=$clusterId")
      .asJsObject.fields.get("library_statuses")
      .map(ls => ls.asInstanceOf[JsArray].elements)
      .getOrElse(Vector())
  }

  def uninstallAllLibraries(clusterId: String): Unit = {
    val libraries = listInstalledLibraries(clusterId)
      .map(l => l.asJsObject.fields("library"))
    if (libraries.nonEmpty) {
      val body =
        s"""
           |{
           |  "cluster_id":"$clusterId",
           |  "libraries": ${libraries.toJson.compactPrint}
           |}
      """.stripMargin
      databricksPost("libraries/uninstall", body)
    }
    ()
  }

  def cancelAllJobs(clusterId: String): Unit = {
    listActiveJobs(clusterId).foreach(cancelRun)
  }
}

object DatabricksState {
  val JobIdsToCancel: mutable.ListBuffer[Long] = mutable.ListBuffer[Long]()
}

abstract class DatabricksTestHelper extends TestBase {

  import DatabricksUtilities._

  def databricksTestHelper(clusterId: String,
                           libraries: String,
                           notebooks: Seq[File],
                           maxConcurrency: Int,
                           retries: List[Int] = List(1000 * 15),
                           timeoutMs: Int = TimeoutInMillis,
                           baseParameters: Map[String, String] = Map.empty): Unit = {

    println("Checking if cluster is active")
    // Pool-backed clusters start in ~1.5-3.5 min; allow up to 10 min
    DatabricksClusterStartup.waitForClusterActive(clusterId, getClusterStatus)

    Thread.sleep(1000) // Ensure cluster is not overwhelmed
    println("Installing libraries")
    installLibraries(clusterId, libraries)
    // Library install typically takes ~1.5-3 min; allow up to 10 min
    tryWithRetries(Seq.fill(60 * 10)(1000).toArray) { () =>
      assert(areLibrariesInstalled(clusterId))
    }

    assert(notebooks.nonEmpty)

    val executorService = Executors.newFixedThreadPool(maxConcurrency)
    implicit val executionContext: ExecutionContext = ExecutionContext.fromExecutor(executorService)

    val futures = notebooks.map { notebook =>
      Future {
        retry(retries, { () =>
          runNotebook(clusterId, notebook, timeoutMs / 1000, baseParameters)
        })
      }
    }
    futures.zip(notebooks).foreach { case (f, nb) =>
      test(nb.getName) {
        Await.result(f, Duration(timeoutMs.toLong + 2 * 60 * 1000, TimeUnit.MILLISECONDS))
      }
    }

  }

  protected def afterAllHelper(clusterId: String,
                               clusterName: String): Unit = {
    println("Suite test finished. Running afterAll procedure...")
    DatabricksState.JobIdsToCancel.foreach(cancelRun)
    permanentDeleteCluster(clusterId)
    println(s"Deleted cluster with Id $clusterId, name $clusterName")
  }
}

case class DatabricksNotebookRun(runId: Long, notebookName: String, timeoutMs: Int = TimeoutInMillis) {
  def monitor(logLevel: Int = 2): Unit = {
    monitorJob(runId, timeoutMs, logLevel)
  }
}
