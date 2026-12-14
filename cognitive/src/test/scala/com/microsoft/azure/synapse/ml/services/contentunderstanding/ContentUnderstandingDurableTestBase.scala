// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.core.test.base.{SparkSessionManagement, TestBase}
import com.microsoft.azure.synapse.ml.services.ai.AIPromptDeltaTestSession
import org.apache.http.HttpStatus
import org.apache.spark.sql.DataFrame

import java.io.File
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/** A stateful local service: each document has one operation, named after the document. */
private[contentunderstanding] class DurableService(post: (String, Int, ContentUnderstandingStubRequest) =>
  ContentUnderstandingStubReply, get: (String, Int, ContentUnderstandingStubRequest) =>
  ContentUnderstandingStubReply) extends AutoCloseable {
  private val posts = new ConcurrentHashMap[String, AtomicInteger]()
  private val gets = new ConcurrentHashMap[String, AtomicInteger]()
  /** Documents whose operation handle is committed, recorded by the journal event hook. */
  val committed: java.util.Set[String] = ConcurrentHashMap.newKeySet[String]()
  val uncommittedPolls = new AtomicInteger()

  private def attempt(counts: ConcurrentHashMap[String, AtomicInteger], document: String): Int =
    counts.computeIfAbsent(document, _ => new AtomicInteger()).incrementAndGet()

  private val stub = new ContentUnderstandingStub(request => request.method match {
    case "POST" =>
      val document = DurableService.document(request.body)
      post(document, attempt(posts, document), request)
    case _ =>
      // The last path segment names the document, including under a Fabric workspace route.
      val document = request.path.substring(request.path.lastIndexOf('/') + 1)
      if (!committed.contains(document)) uncommittedPolls.incrementAndGet()
      get(document, attempt(gets, document), request)
  })

  def endpoint: String = stub.endpoint

  def requests: Seq[ContentUnderstandingStubRequest] = stub.requests

  def posted(document: String): Int = Option(posts.get(document)).map(_.get()).getOrElse(0)

  def polled(document: String): Int = Option(gets.get(document)).map(_.get()).getOrElse(0)

  def count(method: String): Int = requests.count(_.method == method)

  override def close(): Unit = stub.close()
}

private[contentunderstanding] object DurableService {
  import ContentUnderstandingFixtures.{DefaultApiVersion, ResultsPath}

  private val Document = "doc-[0-9]+".r

  def document(body: String): String = Document.findFirstIn(body).getOrElse("unknown")

  def key(request: ContentUnderstandingStubRequest): String =
    request.headers.getOrElse("ocp-apim-subscription-key", "")

  def accepted(document: String): ContentUnderstandingStubReply = ContentUnderstandingStubReply(
    HttpStatus.SC_ACCEPTED, s"""{"id":"$document","status":"Running"}""",
    Map("Operation-Location" -> s"$$ROOT$ResultsPath$document?api-version=$DefaultApiVersion"))

  def running(document: String): ContentUnderstandingStubReply =
    ContentUnderstandingStubReply(HttpStatus.SC_OK, s"""{"id":"$document","status":"Running"}""")

  def succeeded(document: String): ContentUnderstandingStubReply = ContentUnderstandingStubReply(HttpStatus.SC_OK,
    s"""{"id":"$document","status":"Succeeded","result":{"contents":[{"markdown":"$document"}]}}""")

  def failure(status: Int, code: String): ContentUnderstandingStubReply =
    ContentUnderstandingStubReply(status, s"""{"error":{"code":"$code"}}""")
}

/** Delta suites require a caller-provided test runtime; absence is reported as a skip. */
private[contentunderstanding] abstract class ContentUnderstandingDurableTestBase extends TestBase {
  override lazy val sparkProvider: SparkSessionManagement = AIPromptDeltaTestSession

  type Reply = (String, Int, ContentUnderstandingStubRequest) => ContentUnderstandingStubReply

  protected val acceptPosts: Reply = (document, _, _) => DurableService.accepted(document)
  protected val succeedPolls: Reply = (document, _, _) => DurableService.succeeded(document)

  protected def path(): String = tmpDir.resolve(java.util.UUID.randomUUID().toString).toAbsolutePath.toString

  protected def delta(): Unit = {
    val available = AIPromptDeltaTestSession.hasDelta
    if (sys.env.get("SYNAPSEML_REQUIRE_DELTA_TESTS").contains("true")) {
      assert(available, "SYNAPSEML_REQUIRE_DELTA_TESTS=true requires Delta on the cognitive test classpath.")
    }
    assume(available, "This integration test requires a caller-provided Delta test classpath.")
  }

  protected def withService(post: Reply, get: Reply)(test: DurableService => Unit): Unit = {
    val service = new DurableService(post, get)
    try test(service) finally service.close()
  }

  protected def documents(count: Int): DataFrame = {
    val session = spark
    import session.implicits._
    (1 to count).map(index => (s"doc-$index", s"https://docs.example/doc-$index")).toDF("id", "url")
  }

  protected def stage(service: DurableService, root: String): ContentUnderstanding =
    new ContentUnderstanding().setEndpoint(service.endpoint).setSubscriptionKey("synthetic-key")
      .setDocumentUrlCol("url").setOutputCol("analysis").setErrorCol("failure").setPollingDelay(0)
      .setMaxPollAttempts(1).setOutputPath(root).setOutputBatchSize(2)

  /** Records committed handles for the service's poll check and optionally simulates a crash at `crashAt`. */
  protected def events(service: DurableService, root: String, crashAt: String = "",
                       outputCol: String = "analysis"): String => Unit = { event =>
    if (event == "handles:batch_committed") {
      spark.read.format("delta").load(new File(root, ContentUnderstandingOutput.Handles).getPath)
        .select(s"$outputCol.id").collect().flatMap(row => Option(row.getString(0))).foreach(service.committed.add)
    }
    if (event == crashAt) throw new IllegalStateException(s"simulated crash at $event")
  }

  protected def statuses(frame: DataFrame): Map[String, String] =
    frame.select("id", "analysis.status").collect().map(row => row.getString(0) -> row.getString(1)).toMap

  protected def successes(count: Int): Map[String, String] =
    (1 to count).map(index => s"doc-$index" -> "Succeeded").toMap

  protected def owner(root: String): String = ContentUnderstanding.getOutputStatus(spark, root).ownerToken.get

  protected def release(root: String): Unit =
    ContentUnderstanding.releaseOutputOwner(spark, root, owner(root), confirmStopped = true)

  override def beforeAll(): Unit = {
    super.beforeAll()
    TestBase.stopSparkSession()
    sparkProvider.resetSparkSession(numCores = Some(2))
  }

  override def afterAll(): Unit = {
    try sparkProvider.stopSparkSession() finally super.afterAll()
  }
}
