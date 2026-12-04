// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import org.apache.http.HttpStatus
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{MetadataBuilder, StringType, StructField, StructType}

import java.io.File
import java.util.Collections
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import scala.collection.JavaConverters._

class ContentUnderstandingDurableSuite extends ContentUnderstandingDurableTestBase {
  import ContentUnderstandingFixtures.{DefaultApiVersion, ResultsPath, TooManyRequests}
  import DurableService._

  // Longer than the Delta work between a handle commit and the next polling round, so unpaced polls show up.
  private val pacedDelayMs = 25000

  test("transformSchema matches every durable output schema exactly and is unchanged without outputPath") {
    delta()
    val metadata = new MetadataBuilder().putString("comment", "document source")
      .putString("delta.generationExpression", "'synthetic'").build()
    val source = StructType(Seq(StructField("owner", StringType, nullable = false)))
    val schema = StructType(Seq(StructField("id", StringType, nullable = false),
      StructField("url", StringType, nullable = false, metadata), StructField("source", source, nullable = false)))
    val input = spark.createDataFrame(
      Collections.singletonList(Row("doc-1", "https://docs.example/doc-1", Row("owner-1"))), schema)
    withService(acceptPosts, succeedPolls) { service =>
      val root = path()
      val analyzer = stage(service, root)
      val planned = analyzer.transformSchema(schema)
      Seq(analyzer.transform(input), analyzer.resume(spark), ContentUnderstanding.loadOutput(spark, root))
        .foreach(output => assert(output.schema == planned))
      val plain = stage(service, root)
      plain.clear(plain.outputPath)
      assert(plain.transformSchema(schema).fields.take(schema.length).toSeq == schema.fields.toSeq)
    }
  }

  test("single-attempt polling rounds wait pollingDelay after the handle commit and between polls") {
    delta()
    val polls = new ConcurrentLinkedQueue[java.lang.Long]()
    val get: Reply = (document, attempt, _) => {
      polls.add(System.nanoTime())
      if (attempt == 1) running(document) else succeeded(document)
    }
    withService(acceptPosts, get) { service =>
      val root = path()
      val committed = new AtomicLong()
      val record = events(service, root)
      val result = ContentUnderstandingOutput.transform(stage(service, root).setPollingDelay(pacedDelayMs),
        documents(1), { event =>
          if (event == "handles:batch_committed") committed.set(System.nanoTime())
          record(event)
        })
      assert(statuses(result) == successes(1) && service.count("POST") == 1)
      val times = polls.asScala.map(_.longValue).toSeq
      val delay = TimeUnit.MILLISECONDS.toNanos(pacedDelayMs)
      assert(times.length == 2, times)
      assert(times.head - committed.get() >= delay, "The first poll must wait pollingDelay after the handle commit.")
      assert(times(1) - times.head >= delay, "Polls of one operation must be pollingDelay apart.")
    }
  }

  test("documents are submitted once in bounded batches and each handle is saved before its first poll") {
    delta()
    val inFlight = new AtomicInteger()
    val maximum = new AtomicInteger()
    val post: Reply = (document, _, _) => {
      val current = inFlight.incrementAndGet()
      maximum.getAndUpdate(previous => math.max(previous, current))
      accepted(document)
    }
    // Two operations need a second polling round, so the run interleaves submission and polling batches.
    val get: Reply = (document, attempt, _) => if (attempt == 1 && Set("doc-1", "doc-2")(document)) {
      running(document)
    } else {
      inFlight.decrementAndGet()
      succeeded(document)
    }
    withService(post, get) { service =>
      val root = path()
      val analyzer = stage(service, root)
      val input = documents(5)
      val result = ContentUnderstandingOutput.transform(analyzer, input, events(service, root))
      assert(result.schema == analyzer.transformSchema(input.schema))
      assert(statuses(result) == successes(5))
      assert((1 to 5).forall(index => service.posted(s"doc-$index") == 1 &&
        service.polled(s"doc-$index") == (if (index <= 2) 2 else 1)))
      assert(service.uncommittedPolls.get() == 0 && maximum.get() == 2)
      val requests = service.requests.size
      val status = ContentUnderstanding.getOutputStatus(spark, root)
      assert(status.state == "complete" && status.allSucceeded && status.ownerToken.isEmpty)
      assert(status.submittedCount == 5 && status.committedCount == 5 && status.rowErrorCount == 0)
      assert(statuses(ContentUnderstanding.loadOutput(spark, root)) == successes(5))
      assert(Option(new File(root, "_staging").list()).forall(_.isEmpty))
      val resumed = ContentUnderstandingOutput.resume(stage(service, root).setSubscriptionKey("rotated-key"), spark,
        event => fail(s"A completed run must not change ownership: $event"))
      assert(statuses(resumed) == successes(5) && service.requests.size == requests)
      val repeated = intercept[IllegalArgumentException](analyzer.transform(input))
      assert(repeated.getMessage.contains("new or empty run directory") && service.requests.size == requests)
      val empty = stage(service, path()).transform(documents(0))
      assert(empty.count() == 0L && empty.columns.toSeq == result.columns.toSeq && service.requests.size == requests)
    }
  }

  test("an ambiguous submission without a handle is saved once and never resubmitted") {
    delta()
    val post: Reply = (document, _, _) =>
      if (document == "doc-1") failure(HttpStatus.SC_INTERNAL_SERVER_ERROR, "InternalServerError")
      else accepted(document)
    withService(post, succeedPolls) { service =>
      val root = path()
      val crash = intercept[IllegalStateException] {
        ContentUnderstandingOutput.transform(stage(service, root).setOutputBatchSize(3), documents(3),
          events(service, root, crashAt = "handles:batch_committed"))
      }
      assert(crash.getMessage.contains("simulated crash"))
      val partial = ContentUnderstanding.getOutputStatus(spark, root)
      assert(partial.submittedCount == 3 && partial.committedCount == 0)
      release(root)
      val outcomes = stage(service, root).setOutputBatchSize(3).resume(spark)
        .select("id", "analysis", "failure").collect().map(row => row.getString(0) -> row).toMap
      val unknown = outcomes("doc-1").getAs[Row]("analysis")
      assert(unknown.getAs[String]("status") == "Unknown" && Option(unknown.getAs[String]("operationLocation")).isEmpty)
      assert(Option(outcomes("doc-1").getAs[Row]("failure")).isDefined)
      assert(Seq("doc-2", "doc-3").forall(id => outcomes(id).getAs[Row]("analysis").getAs[String]("status") ==
        "Succeeded"))
      assert(service.count("POST") == 3 && service.posted("doc-1") == 1 && service.polled("doc-1") == 0)
      val status = ContentUnderstanding.getOutputStatus(spark, root)
      assert(status.isComplete && !status.allSucceeded && status.rowErrorCount == 1)
    }
  }

  test("throttled submissions are retried in a later iteration and an all-rejected batch stops") {
    delta()
    val throttleOnce: Reply = (document, attempt, _) =>
      if (document == "doc-2" && attempt == 1) failure(TooManyRequests, "TooManyRequests") else accepted(document)
    withService(throttleOnce, succeedPolls) { service =>
      val result = stage(service, path()).setOutputBatchSize(3).transform(documents(3))
      assert(statuses(result) == successes(3))
      assert(service.posted("doc-1") == 1 && service.posted("doc-2") == 2 && service.posted("doc-3") == 1)
    }
    val open = new AtomicBoolean(false)
    val throttled: Reply = (document, _, _) =>
      if (open.get()) accepted(document) else failure(TooManyRequests, "TooManyRequests")
    withService(throttled, succeedPolls) { service =>
      val root = path()
      val stopped = intercept[ContentUnderstandingException](stage(service, root).transform(documents(2)))
      assert(stopped.getMessage.contains("accepted no document") && stopped.getMessage.contains("call resume"))
      assert(stopped.response.status == "Rejected" && stopped.response.httpStatus == TooManyRequests)
      val status = ContentUnderstanding.getOutputStatus(spark, root)
      assert(status.state == "running" && status.ownerToken.isEmpty && status.submittedCount == 0)
      open.set(true)
      assert(statuses(stage(service, root).resume(spark)) == successes(2))
      assert(service.posted("doc-1") == 2 && service.posted("doc-2") == 2)
    }
  }

  test("a keyless run on the Fabric workspace route uses the workload token and resumes only on that route") {
    delta()
    val route = "/webapi/capacities/capacity-1/workloads/ML/AI/Automatic/workspaceid/workspace-1"
    val post: Reply = (document, _, _) => accepted(document).copy(headers = Map("Operation-Location" ->
      s"$$ROOT$route/cognitive$ResultsPath$document?api-version=$DefaultApiVersion"))
    withService(post, succeedPolls) { service =>
      def keyless(root: String, workspaceRoute: String = route): ContentUnderstanding =
        new TestableFabricContentUnderstanding(service.endpoint + workspaceRoute).setDocumentUrlCol("url")
          .setOutputCol("analysis").setErrorCol("failure").setPollingDelay(0).setMaxPollAttempts(1)
          .setOutputPath(root).setOutputBatchSize(2)
      val root = path()
      val crash = intercept[IllegalStateException](ContentUnderstandingOutput.transform(keyless(root), documents(2),
        events(service, root, crashAt = "handles:batch_committed")))
      assert(crash.getMessage.contains("simulated crash") && service.count("GET") == 0)
      release(root)
      // The run fingerprints the implicit route as its endpoint, so another workspace cannot poll its handles.
      val moved = intercept[IllegalArgumentException](
        keyless(root, route.replace("workspace-1", "workspace-2")).resume(spark))
      assert(moved.getMessage.contains("do not match the saved run") && service.count("GET") == 0)
      assert(statuses(keyless(root).resume(spark)) == successes(2))
      assert(service.count("POST") == 2 && service.count("GET") == 2 && service.uncommittedPolls.get() == 0)
      assert(service.requests.forall(request => request.path.startsWith(route + "/cognitive/") &&
        request.headers.get("authorization").contains("MwcToken test-token") &&
        !request.headers.contains("ocp-apim-subscription-key")))
    }
  }
}
