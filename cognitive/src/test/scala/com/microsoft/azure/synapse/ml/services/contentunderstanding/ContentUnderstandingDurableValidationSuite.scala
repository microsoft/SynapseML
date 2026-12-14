// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import org.apache.spark.SparkConf
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.types.{StringType, StructField, StructType}

import java.io.File
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

/** Durable output checks that need neither Delta nor a service. */
class ContentUnderstandingDurableValidationSuite extends TestBase {
  private val endpoint = "http://127.0.0.1:9"

  private def stage(root: String): ContentUnderstanding = new ContentUnderstanding().setEndpoint(endpoint)
    .setSubscriptionKey("synthetic-key").setDocumentUrlCol("url").setOutputCol("analysis").setOutputPath(root)

  test("outputPath requires analyze mode and batch input, and resume requires outputPath") {
    val session = spark
    import session.implicits._
    val root = tmpDir.resolve("unused").toString
    val input = Seq("https://docs.example/doc-1").toDF("url")
    Seq("submit", "poll").foreach { mode =>
      val analyzer = stage(root).setOperationMode(mode).setOperationLocationCol("url")
      Seq(() => analyzer.transformSchema(input.schema), () => analyzer.transform(input)).foreach { call =>
        assert(intercept[IllegalArgumentException](call()).getMessage.contains("operationMode analyze"))
      }
    }
    val stream = spark.readStream.format("rate").load().selectExpr("CAST(value AS STRING) AS url")
    assert(intercept[IllegalArgumentException](stage(root).transform(stream)).getMessage.contains("streaming"))
    val unset = stage(root)
    unset.clear(unset.outputPath)
    assert(intercept[IllegalArgumentException](unset.resume(spark)).getMessage.contains("resume requires outputPath"))
    assert(intercept[IllegalArgumentException](stage("bad${x}").transformSchema(input.schema)).getMessage
      .contains("SQL variable"))
    assert(intercept[IllegalArgumentException](stage(root).setOutputCol("bad name").transformSchema(input.schema))
      .getMessage.contains("ContentUnderstanding durable storage requires Delta-compatible column names"))
    intercept[IllegalArgumentException](stage(root).setOutputBatchSize(0))
    assert(stage(root).getOutputBatchSize == 100 && !new File(root).exists())
  }

  test("durable mode rejects every credential column before storage, requests or resume") {
    val session = spark
    import session.implicits._
    val root = tmpDir.resolve("credentials").toString
    val input = Seq(("https://docs.example/doc-1", "secret", Map("Authorization" -> "Bearer secret")))
      .toDF("url", "credential", "headers")
    Seq[(String, ContentUnderstanding => ContentUnderstanding)](
      "subscriptionKey" -> (_.setSubscriptionKeyCol("credential")),
      "AADToken" -> (_.setAADTokenCol("credential")),
      "CustomAuthHeader" -> (_.setCustomAuthHeaderCol("credential")),
      "customHeaders" -> (_.setCustomHeadersCol("headers")),
      "telemHeaders" -> (target => target.setVectorParam(target.telemHeaders, "headers"))
    ).foreach { case (name, bind) =>
      val analyzer = bind(stage(root))
      Seq(() => analyzer.transformSchema(input.schema), () => analyzer.transform(input),
        () => analyzer.resume(spark)).foreach { call =>
        assert(intercept[IllegalArgumentException](call()).getMessage
          .contains(s"Durable mode rejects ${name}Col; rebind scalar credentials on resume"))
      }
    }
    assert(!new File(root).exists())
  }

  test("fingerprints ignore credentials, tuning settings and their source but not request settings") {
    val input = StructType(Seq(StructField("url", StringType), StructField("name", StringType)))
    val output = StructType(Seq(StructField("analysis", ContentUnderstandingOutputParser.ResponseSchema)))
    val base = new ContentUnderstanding("same").setEndpoint(endpoint).setDocumentUrlCol("url")
      .setSubscriptionKey("first-key")
    def fingerprint(change: ContentUnderstanding => ContentUnderstanding): String =
      ContentUnderstandingOutput.fingerprint(change(base.copy(ParamMap.empty)), input, output, spark)
    val original = fingerprint(identity)
    Seq[ContentUnderstanding => ContentUnderstanding](_.setSubscriptionKey("second-key"),
      _.setAnalyzerId("prebuilt-read"), _.setCustomHeaders(Map("Authorization" -> "Bearer rotated")),
      _.setOutputBatchSize(1), _.setOutputPath("elsewhere"), _.setConcurrency(2), _.setTimeout(1.0),
      _.setPollingDelay(1), _.setMaxPollAttempts(1), _.setMaxOperationDuration(1),
      _.setRetryThrottledRequests(true), _.setMaxResponseBytes(1), _.setAiDefaultsFrozen(true)).foreach { change =>
      assert(fingerprint(change) == original)
    }
    Seq[ContentUnderstanding => ContentUnderstanding](_.setAnalyzerId("custom-analyzer"),
      _.setCustomHeaders(Map("x-request-behavior" -> "different")), _.setDocumentNameCol("name"),
      _.setApiVersion("2026-06-01-preview"), _.setDocumentUrlCol("name"), _.setMaxDocumentBytes(1), { stage =>
        stage.clear(stage.subscriptionKey)
        stage
      }).foreach { change =>
      assert(fingerprint(change) != original)
    }
    val defaulted = base.copy(ParamMap.empty)
    defaulted.clear(defaulted.subscriptionKey)
    defaulted.setDefaultSubscriptionKey("default-key")
    assert(ContentUnderstandingOutput.fingerprint(defaulted, input, output, spark) == original)
  }

  test("durable output warns once when speculation can repeat submissions") {
    ContentUnderstandingFixtures.withLogs { events =>
      ContentUnderstandingOutput.warnSpeculation(new SparkConf().set("spark.speculation", "true"))
      ContentUnderstandingOutput.warnSpeculation(new SparkConf())
      assert(events().count(_.getMessage.getFormattedMessage.contains("spark.speculation")) == 1)
    }
  }

  test("the wait before a polling round ends promptly on interrupt or a stopped SparkContext") {
    val failure = new AtomicReference[Throwable]()
    val waiter = new Thread(new Runnable {
      override def run(): Unit = try {
        ContentUnderstandingJournal.waitUntil(System.nanoTime() + TimeUnit.MINUTES.toNanos(1), () => false)
      } catch {
        case error: Throwable => failure.set(error)
      }
    })
    waiter.start()
    Thread.sleep(200)
    val interrupted = System.nanoTime()
    waiter.interrupt()
    waiter.join(TimeUnit.SECONDS.toMillis(10))
    assert(!waiter.isAlive && failure.get().isInstanceOf[InterruptedException])
    assert(System.nanoTime() - interrupted < TimeUnit.SECONDS.toNanos(1))
    val stopped = new AtomicBoolean()
    val started = System.nanoTime()
    assert(intercept[IllegalStateException](ContentUnderstandingJournal.waitUntil(
      started + TimeUnit.MINUTES.toNanos(1), () => stopped.getAndSet(true))).getMessage.contains("SparkContext"))
    assert(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(1))
    ContentUnderstandingJournal.waitUntil(System.nanoTime() - 1L, () => throw new AssertionError("no wait"))
  }

  test("poll pacing keeps state only for outstanding operations") {
    val pacing = new ContentUnderstandingPollPacing(started = 0L)
    pacing.saved(Seq("final-1", "final-2"), now = 10L, delay = 5L)
    pacing.retain(Set.empty, delay = 5L)
    assert(pacing.size == 0 && pacing.earliest.isEmpty)
    pacing.saved(Seq("a", "b"), now = 10L, delay = 5L)
    pacing.retain(Set("a", "resumed"), delay = 5L)
    assert(pacing.size == 2 && pacing.earliest.contains(5L))
    assert(pacing.due(Set("a", "resumed"), now = 14L) == Seq("resumed"))
    assert(pacing.due(Set("a", "resumed"), now = 15L).toSet == Set("a", "resumed"))
    pacing.polled("a", failedPoll = true, now = 20L, delay = 5L)
    pacing.polled("resumed", failedPoll = false, now = 20L, delay = 5L)
    assert(!pacing.allFailed(Set("a", "resumed")) && pacing.allFailed(Set("a")))
    pacing.polled("resumed", failedPoll = true, now = 30L, delay = 5L)
    assert(pacing.allFailed(Set("a", "resumed")) && pacing.size == 4)
    pacing.retain(Set("resumed"), delay = 5L)
    assert(pacing.size == 2 && pacing.due(Set("resumed"), now = 35L) == Seq("resumed"))
  }
}
