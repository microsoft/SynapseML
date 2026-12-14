// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.services.ai.AIDefaults
import org.apache.http.HttpStatus
import spray.json._

import java.io.File

class ContentUnderstandingDurableRecoverySuite extends ContentUnderstandingDurableTestBase {
  import DurableService._

  test("a crash after saving handles resumes by polling without resubmitting") {
    delta()
    withService(acceptPosts, succeedPolls) { service =>
      val root = path()
      intercept[IllegalStateException] {
        ContentUnderstandingOutput.transform(stage(service, root).setOutputBatchSize(3), documents(3),
          events(service, root, crashAt = "handles:batch_committed"))
      }
      val partial = ContentUnderstanding.getOutputStatus(spark, root)
      assert(partial.state == "running" && !partial.isComplete && partial.pendingCount == 3)
      assert(partial.submittedCount == 3 && partial.committedCount == 0)
      val json = partial.toJson.parseJson.asJsObject.fields
      assert(json("ownerToken") == JsString(partial.ownerToken.get) && json("isComplete") == JsFalse)
      assert(ContentUnderstanding.loadOutput(spark, root).count() == 0L)
      assert(intercept[IllegalArgumentException](stage(service, root).resume(spark)).getMessage
        .contains("already has an owner"))
      intercept[IllegalArgumentException] {
        ContentUnderstanding.releaseOutputOwner(spark, root, partial.ownerToken.get, confirmStopped = false)
      }
      intercept[IllegalArgumentException] {
        ContentUnderstanding.releaseOutputOwner(spark, root, "wrong-owner", confirmStopped = true)
      }
      release(root)
      val requests = service.requests.size
      val resumed = stage(service, root).setSubscriptionKey("rotated-key").setOutputBatchSize(1).resume(spark)
      assert(statuses(resumed) == successes(3) && service.count("POST") == 3)
      assert(service.requests.drop(requests).forall(request => key(request) == "rotated-key"))
      assert(service.uncommittedPolls.get() == 0)
    }
  }

  test("resume accepts changed tuning settings but rejects changed request settings") {
    delta()
    withService(acceptPosts, succeedPolls) { service =>
      val root = path()
      intercept[IllegalStateException] {
        ContentUnderstandingOutput.transform(stage(service, root), documents(2),
          events(service, root, crashAt = "handles:batch_committed"))
      }
      release(root)
      val requests = service.requests.size
      Seq[ContentUnderstanding => ContentUnderstanding](_.setAnalyzerId("custom-analyzer"),
        _.setApiVersion("2026-06-01-preview"), _.setProcessingLocation("global"), _.setDocumentUrlCol("id"),
        _.setEndpoint("http://127.0.0.1:1")).foreach { change =>
        val mismatch = intercept[IllegalArgumentException](change(stage(service, root)).resume(spark))
        assert(mismatch.getMessage.contains("do not match the saved run"))
      }
      assert(service.requests.size == requests && ContentUnderstanding.getOutputStatus(spark, root).ownerToken.isEmpty)
      val tuned = stage(service, root).setMaxPollAttempts(3).setRetryThrottledRequests(true).setPollingDelay(1)
        .setConcurrency(2).setTimeout(30.0).setMaxOperationDuration(60000).setMaxResponseBytes(1 << 20)
      assert(statuses(tuned.resume(spark)) == successes(2) && service.count("POST") == 2)
      assert(intercept[IllegalArgumentException](tuned.setAnalyzerId("custom-analyzer").resume(spark)).getMessage
        .contains("do not match the saved run"))
    }
  }

  test("a crash before saving handles resubmits those documents on resume") {
    delta()
    withService(acceptPosts, succeedPolls) { service =>
      val root = path()
      intercept[IllegalStateException] {
        ContentUnderstandingOutput.transform(stage(service, root), documents(2),
          events(service, root, crashAt = "submissions_staged"))
      }
      val partial = ContentUnderstanding.getOutputStatus(spark, root)
      assert(partial.submittedCount == 0 && partial.ownerToken.isDefined)
      assert(Option(new File(root, "_staging").list()).exists(_.nonEmpty))
      release(root)
      assert(statuses(stage(service, root).resume(spark)) == successes(2))
      // The documented crash window: accepted operations whose handles were not saved are submitted again.
      assert(service.posted("doc-1") == 2 && service.posted("doc-2") == 2)
      assert(Option(new File(root, "_staging").list()).forall(_.isEmpty))
    }
  }

  test("a shared authentication failure saves accepted submissions, stops, and a fixed key resumes") {
    delta()
    val post: Reply = (document, _, request) =>
      if (document == "doc-4" && key(request) == "first-key") failure(HttpStatus.SC_UNAUTHORIZED, "Unauthorized")
      else accepted(document)
    withService(post, succeedPolls) { service =>
      val root = path()
      val stopped = intercept[ContentUnderstandingException] {
        stage(service, root).setSubscriptionKey("first-key").setOutputBatchSize(4).transform(documents(4))
      }
      assert(stopped.getMessage.contains("[SharedConfigurationFailure]") && stopped.getMessage.contains("resume"))
      assert(stopped.response.httpStatus == HttpStatus.SC_UNAUTHORIZED)
      val accepted = (1 to 3).map(index => s"doc-$index").filter(service.posted(_) == 1).toSet
      // Two partitions of two documents each: the partition without doc-4 is always accepted.
      assert(accepted.size >= 2 && service.count("GET") == 0)
      val status = ContentUnderstanding.getOutputStatus(spark, root)
      assert(status.ownerToken.isEmpty && status.submittedCount == accepted.size && status.committedCount == 0)
      val resumed = stage(service, root).setSubscriptionKey("second-key").setOutputBatchSize(4).resume(spark)
      assert(statuses(resumed) == successes(4))
      val resubmitted = service.requests.filter(request => request.method == "POST" && key(request) == "second-key")
        .map(request => document(request.body)).toSet
      assert(resubmitted == (1 to 4).map(index => s"doc-$index").toSet -- accepted)
      assert(accepted.forall(service.posted(_) == 1))
    }
  }

  test("a polling round that fails for every saved operation stops, and resume polls without resubmitting") {
    delta()
    val get: Reply = (document, _, request) =>
      if (key(request) == "second-key") succeeded(document) else failure(HttpStatus.SC_UNAUTHORIZED, "Unauthorized")
    withService(acceptPosts, get) { service =>
      val root = path()
      val stopped = intercept[ContentUnderstandingException] {
        stage(service, root).setSubscriptionKey("first-key").transform(documents(2))
      }
      assert(stopped.getMessage.contains("latest poll of every running saved operation failed") &&
        stopped.response.status == "Unknown")
      assert(stopped.response.httpStatus == HttpStatus.SC_UNAUTHORIZED)
      val status = ContentUnderstanding.getOutputStatus(spark, root)
      assert(status.ownerToken.isEmpty && status.submittedCount == 2 && status.committedCount == 0)
      val resumed = stage(service, root).setSubscriptionKey("second-key").resume(spark)
      assert(statuses(resumed) == successes(2) && service.count("POST") == 2)
    }
  }

  test("a poll aborted at the operation deadline fails, while budget exhaustion between polls is progress") {
    delta()
    val budgetMs = 3000
    val heldPolls = 6
    val get: Reply = (document, attempt, _) =>
      if (document == "doc-1") {
        // A Retry-After beyond the budget ends the round between requests, after a successful Running answer.
        if (attempt == 1) running(document).copy(headers = Map("Retry-After" -> "60")) else succeeded(document)
      } else if (attempt > heldPolls) {
        // Bounds the run if aborted polls count as progress again.
        succeeded(document)
      } else {
        // Each round's first poll answers Running; the next is held past the operation deadline.
        if (attempt % 2 == 0) Thread.sleep(2L * budgetMs)
        running(document)
      }
    withService(acceptPosts, get) { service =>
      val root = path()
      val stopped = intercept[ContentUnderstandingException] {
        stage(service, root).setMaxPollAttempts(2).setMaxOperationDuration(budgetMs).transform(documents(2))
      }
      assert(stopped.getMessage.contains("latest poll of every running saved operation failed"))
      assert(stopped.response.id.contains("doc-2") && stopped.response.status == "Running" &&
        stopped.response.httpStatus == 0 && stopped.response.error.exists(_.contains("OperationTimedOut")))
      val status = ContentUnderstanding.getOutputStatus(spark, root)
      assert(status.ownerToken.isEmpty && status.committedCount == 1 && service.polled("doc-2") == heldPolls)
    }
  }

  test("settings can move between AIDefaults and the stage, and a rotated scoped key resumes") {
    delta()
    val defaults = AIDefaults.forApi("content_understanding")
    defaults.reset()
    try withService(acceptPosts, succeedPolls) { service =>
      defaults.setEndpoint(service.endpoint).setApiKey("scoped-key").setAnalyzerId("scoped-analyzer")
      val root = path()
      def bare: ContentUnderstanding = new ContentUnderstanding().setDocumentUrlCol("url")
        .setOutputCol("analysis").setErrorCol("failure").setPollingDelay(0).setMaxPollAttempts(1)
        .setOutputPath(root).setOutputBatchSize(3)
      val first = bare
      intercept[IllegalStateException] {
        ContentUnderstandingOutput.transform(first, documents(3),
          events(service, root, crashAt = "handles:batch_committed"))
      }
      assert(!first.isSet(first.url) && !first.isDefined(first.subscriptionKey) && !first.isSet(first.analyzerId))
      release(root)
      defaults.setApiKey("rotated-key").resetAnalyzerId()
      assert(statuses(bare.setAnalyzerId("scoped-analyzer").resume(spark)) == successes(3))
      val (posts, gets) = service.requests.partition(_.method == "POST")
      assert(posts.size == 3 && posts.forall(request => key(request) == "scoped-key" &&
        request.path.endsWith("/scoped-analyzer:analyze")))
      assert(gets.size == 3 && gets.forall(request => key(request) == "rotated-key"))
    } finally defaults.reset()
  }

  test("a saved stage with outputPath reloads, and resume restores default output columns for another stage") {
    delta()
    withService(acceptPosts, succeedPolls) { service =>
      val root = path()
      val original = new ContentUnderstanding().setEndpoint(service.endpoint).setSubscriptionKey("synthetic-key")
        .setDocumentUrlCol("url").setPollingDelay(0).setMaxPollAttempts(1).setOutputPath(root).setOutputBatchSize(3)
      val saved = path()
      original.write.save(saved)
      val loaded = ContentUnderstanding.load(saved)
      assert(loaded.uid == original.uid && loaded.getOutputPath == root && loaded.getOutputBatchSize == 3)
      intercept[IllegalStateException] {
        ContentUnderstandingOutput.transform(loaded, documents(2),
          events(service, root, crashAt = "results:batch_committed", outputCol = original.getOutputCol))
      }
      release(root)
      val fresh = new ContentUnderstanding().setEndpoint(service.endpoint).setSubscriptionKey("other-key")
        .setDocumentUrlCol("url").setPollingDelay(0).setMaxPollAttempts(1).setOutputPath(root)
      assert(fresh.uid != original.uid)
      val resumed = fresh.resume(spark)
      assert(resumed.columns.toSeq == original.transformSchema(documents(2).schema).fieldNames.toSeq)
      assert(fresh.getOutputCol != original.getOutputCol && !fresh.isSet(fresh.outputCol))
      assert(resumed.count() == 2L && service.count("POST") == 2)
      val conflict = intercept[IllegalArgumentException](fresh.setOutputCol("other").resume(spark))
      assert(conflict.getMessage.contains("does not match the saved output binding"))
    }
  }
}
