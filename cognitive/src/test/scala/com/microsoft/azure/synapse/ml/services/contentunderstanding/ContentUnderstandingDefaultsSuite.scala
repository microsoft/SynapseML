// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.services.ai.{AIDefaults, AIDefaultsScope}
import org.apache.commons.io.FileUtils
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{MapType, StringType, StructType}
import spray.json._

import java.io.File
import java.nio.file.Files
import scala.collection.JavaConverters._

class ContentUnderstandingDefaultsSuite extends TestBase {
  import ContentUnderstandingFixtures.{Accepted => accepted, Succeeded}
  import ContentUnderstandingStub.withReplies

  private val succeeded = ContentUnderstandingStubReply(200, Succeeded)

  private def withDefaults(test: AIDefaultsScope => Unit): Unit = {
    val defaults = AIDefaults.forApi("content_understanding")
    defaults.reset()
    try test(defaults) finally defaults.reset()
  }

  private def input: DataFrame = spark.range(0L, 1L, 1L, 1).toDF("id")

  private def stage: ContentUnderstanding = new ContentUnderstanding().setDocumentBytes(Array[Byte](1))
    .setOutputCol("analysis").setErrorCol("error").setPollingDelay(0)

  private def statuses(frame: DataFrame): Seq[String] =
    frame.collect().map(_.getAs[Row]("analysis").getAs[String]("status")).toSeq

  test("transform and schema checks use scoped defaults without changing the stage") {
    withDefaults { defaults =>
      withReplies(Seq(succeeded)) { server =>
        val analyzer = stage
        val missing = intercept[IllegalArgumentException](analyzer.transformSchema(input.schema))
        assert(missing.getMessage.contains("AIDefaults"))
        defaults.setEndpoint(server.endpoint).setApiKey("scoped-key").setAnalyzerId("custom-analyzer")
          .setApiVersion("2026-06-01-preview").setModelDeployments(Map("gpt-4.1" -> "deployment"))
          .setStringEncoding("utf8").setProcessingLocation("global").setAllowInputTruncation(false)
        val schema = analyzer.transformSchema(input.schema)
        val result = analyzer.transform(input)
        // A planned DataFrame keeps the defaults it resolved.
        defaults.setAnalyzerId("later-analyzer").setApiKey("later-key")
        assert(result.schema == schema)
        assert(statuses(result) == Seq("Succeeded"))
        assert(server.requests.size == 1)
        val request = server.requests.head
        assert(request.path.endsWith("/custom-analyzer:analyze"))
        assert(request.headers("ocp-apim-subscription-key") == "scoped-key")
        assert(request.query == "allowInputTruncation=false&api-version=2026-06-01-preview" +
          "&processingLocation=global&stringEncoding=utf8")
        assert(request.body.parseJson.asJsObject.fields("modelDeployments") ==
          JsObject("gpt-4.1" -> JsString("deployment")))
        assert(!analyzer.isSet(analyzer.url) && !analyzer.isDefined(analyzer.subscriptionKey))
        assert(!analyzer.isSet(analyzer.analyzerId) && !analyzer.isDefined(analyzer.modelDeployments))
      }
    }
  }

  test("stage settings, column bindings, and stage credentials win over scoped defaults") {
    withDefaults { defaults =>
      withReplies(Seq(succeeded)) { server =>
        defaults.setEndpoint(server.endpoint).setApiKey("scoped-key").setAnalyzerId("scoped-analyzer")
          .setApiVersion("2026-06-01-preview")
        stage.setAADToken("stage-token").setAnalyzerIdCol("analyzer").setApiVersion("2025-11-01")
          .transform(input.selectExpr("'row-analyzer' AS analyzer")).collect()
        stage.setSubscriptionKey("stage-key").transform(input).collect()
        val Seq(tokenRequest, keyRequest) = server.requests
        assert(tokenRequest.path.endsWith("/row-analyzer:analyze"))
        assert(tokenRequest.query == "api-version=2025-11-01")
        assert(tokenRequest.headers("authorization") == "Bearer stage-token")
        assert(!tokenRequest.headers.contains("ocp-apim-subscription-key"))
        assert(keyRequest.path.endsWith("/scoped-analyzer:analyze"))
        assert(keyRequest.headers("ocp-apim-subscription-key") == "stage-key")
      }
    }
  }

  test("an endpoint set on the stage for another origin never receives the scoped key") {
    withDefaults { defaults =>
      withReplies(Seq(succeeded)) { server =>
        defaults.setEndpoint("https://another-resource.example").setApiKey("scoped-key")
        assert(statuses(stage.setEndpoint(server.endpoint).transform(input)) == Seq("Succeeded"))
        val request = server.requests.head
        assert(!request.headers.contains("ocp-apim-subscription-key") && !request.headers.contains("authorization"))
      }
    }
  }

  test("a credential in a custom-header column wins over the scoped key") {
    withDefaults { defaults =>
      withReplies(Seq(accepted)) { server =>
        defaults.setEndpoint(server.endpoint).setApiKey("scoped-key")
        val headers = Seq(Map.empty[String, String], Map("X-Correlation" -> "example"),
          Map("Authorization" -> "Bearer row-token"), Map("Ocp-Apim-Subscription-Key" -> "row-key"),
          Map("Authorization" -> " "), Option.empty[Map[String, String]].orNull)
        val rows = spark.createDataFrame(headers.map(Row(_)).asJava,
          new StructType().add("headers", MapType(StringType, StringType))).coalesce(1)
        val analyzer = stage.setOperationMode("submit").setCustomHeadersCol("headers")
        def sent(transformer: ContentUnderstanding): Seq[Map[String, String]] = {
          val before = server.requests.size
          assert(statuses(transformer.transform(rows)).forall(_ == "Running"))
          server.requests.drop(before).map(_.headers)
        }
        // The scoped key is a fallback both when resolved per call and when frozen with applyTo.
        Seq(analyzer, defaults.applyTo(analyzer)).foreach { transformer =>
          val requests = sent(transformer)
          assert(requests.size == headers.size)
          assert(requests.count(_.get("ocp-apim-subscription-key").contains("scoped-key")) == 4)
          assert(requests.count(_.get("ocp-apim-subscription-key").contains("row-key")) == 1)
          assert(requests.count(request => request.get("authorization").contains("Bearer row-token") &&
            !request.contains("ocp-apim-subscription-key")) == 1)
        }
        assert(sent(analyzer.copy(ParamMap.empty).setSubscriptionKey("stage-key"))
          .forall(_.get("ocp-apim-subscription-key").contains("stage-key")))
      }
    }
  }

  test("a row credential that matches the scoped key is still row-specific") {
    withDefaults { defaults =>
      val denied = ContentUnderstandingStubReply(401, """{"error":{"code":"Denied"}}""")
      val server = new ContentUnderstandingStub(request =>
        if (request.headers.get("ocp-apim-subscription-key").contains("scoped-key")) denied else accepted)
      try {
        defaults.setEndpoint(server.endpoint).setApiKey("scoped-key")
        val headers = Seq("scoped-key", "row-key").map(key => Row(Map("Ocp-Apim-Subscription-Key" -> key)))
        val rows = spark.createDataFrame(headers.asJava,
          new StructType().add("headers", MapType(StringType, StringType))).coalesce(1)
        val results = stage.setOperationMode("submit").setConcurrency(1).setCustomHeadersCol("headers")
          .transform(rows).collect().map(_.getAs[Row]("analysis"))
        // The 401 belongs to the first row's own credential, so it must not stop the partition.
        assert(results.map(_.getAs[Int]("httpStatus")).toSeq == Seq(401, 202))
        assert(!results.head.getAs[String]("error").contains("SharedConfigurationFailure"))
        assert(results.last.getAs[String]("status") == "Running")
        assert(server.requests.map(_.headers("ocp-apim-subscription-key")) == Seq("scoped-key", "row-key"))
      } finally server.close()
    }
  }

  test("credentials set on an applyTo snapshot win over its copied key, also after save and load") {
    withDefaults { defaults =>
      withReplies(Seq(succeeded)) { server =>
        val directory = Files.createTempDirectory("cu-defaults-").toFile
        try {
          val tokens = input.selectExpr("'column-token' AS token")
          defaults.setEndpoint(server.endpoint).setApiKey("scoped-key")
          val path = new File(directory, "snapshot").getPath
          defaults.applyTo(stage).write.save(path)
          Seq(defaults.applyTo(stage), ContentUnderstanding.load(path)).foreach { snapshot =>
            def copied: ContentUnderstanding = snapshot.copy(ParamMap.empty)
            Seq(copied.setAADToken("stage-token") -> input, copied.setAADTokenCol("token") -> tokens,
              copied.setCustomAuthHeader("Custom stage-auth") -> input,
              copied.setAADToken("stage-token").setSubscriptionKey("stage-key") -> input).foreach {
              case (transformer, frame) => assert(statuses(transformer.transform(frame)) == Seq("Succeeded"))
            }
          }
          val sent = server.requests.map(request =>
            request.headers.get("ocp-apim-subscription-key") -> request.headers.get("authorization"))
          assert(sent == Seq.fill(2)(Seq(None -> Some("Bearer stage-token"), None -> Some("Bearer column-token"),
            None -> Some("Custom stage-auth"), Some("stage-key") -> None)).flatten)
        } finally FileUtils.deleteDirectory(directory)
      }
    }
  }

  test("an applyTo snapshot ignores later scope changes, also after save and load") {
    withDefaults { defaults =>
      withReplies(Seq(succeeded)) { server =>
        val directory = Files.createTempDirectory("cu-defaults-").toFile
        try {
          def analyzers: Seq[String] = server.requests.map(_.path.split("/").last.stripSuffix(":analyze"))
          defaults.setEndpoint(server.endpoint).setApiKey("scoped-key")
          val snapshot = defaults.applyTo(stage)
          // The scope gains an analyzer the snapshot never copied; an ordinary stage picks it up.
          defaults.setAnalyzerId("later-analyzer")
          Seq(stage, snapshot).foreach(transformer =>
            assert(statuses(transformer.transform(input)) == Seq("Succeeded")))
          assert(analyzers == Seq("later-analyzer", "prebuilt-read"))
          val path = new File(directory, "snapshot").getPath
          snapshot.write.save(path)
          val refreshed = defaults.applyTo(snapshot)
          assert(refreshed.getAiDefaultsFrozen && refreshed.getAnalyzerId == "later-analyzer")
          // The scope keeps its key without an endpoint, which an unfrozen stage rejects.
          defaults.resetEndpoint()
          val loaded = ContentUnderstanding.load(path)
          assert(loaded.getAiDefaultsFrozen)
          Seq(snapshot, loaded).foreach(frozen => assert(statuses(frozen.transform(input)) == Seq("Succeeded")))
          assert(analyzers.drop(2) == Seq("prebuilt-read", "prebuilt-read"))
          assert(server.requests.forall(_.headers("ocp-apim-subscription-key") == "scoped-key"))
        } finally FileUtils.deleteDirectory(directory)
      }
    }
  }

  test("saved stages keep unset settings unset, and applyTo freezes a snapshot") {
    withDefaults { defaults =>
      withReplies(Seq(succeeded)) { server =>
        val directory = Files.createTempDirectory("cu-defaults-").toFile
        try {
          defaults.setEndpoint(server.endpoint).setApiKey("first-key").setAnalyzerId("first-analyzer")
          val unboundPath = new File(directory, "unbound").getPath
          val snapshotPath = new File(directory, "snapshot").getPath
          stage.write.save(unboundPath)
          defaults.applyTo(stage).write.save(snapshotPath)
          defaults.setApiKey("second-key").setAnalyzerId("second-analyzer")
          val unbound = ContentUnderstanding.load(unboundPath)
          assert(!unbound.isSet(unbound.url) && !unbound.isDefined(unbound.subscriptionKey))
          assert(!unbound.isSet(unbound.analyzerId))
          Seq(unbound, ContentUnderstanding.load(snapshotPath)).foreach { transformer =>
            assert(statuses(transformer.transform(input)) == Seq("Succeeded"))
          }
          assert(server.requests.map(request =>
            request.headers("ocp-apim-subscription-key") -> request.path.split("/").last) ==
            Seq("second-key" -> "second-analyzer:analyze", "first-key" -> "first-analyzer:analyze"))
        } finally FileUtils.deleteDirectory(directory)
      }
    }
  }

  test("analyzer management resolves scoped defaults without changing the stage") {
    withDefaults { defaults =>
      val ready = ContentUnderstandingStubReply(200, """{"analyzerId":"custom-analyzer","status":"ready"}""")
      withReplies(Seq(ready)) { server =>
        defaults.setEndpoint(server.endpoint).setApiKey("scoped-key").setAnalyzerId("custom-analyzer")
        val analyzer = stage
        val definition = """{"baseAnalyzerId":"prebuilt-read"}"""
        analyzer.getAnalyzer()
        analyzer.createAnalyzer(definition, allowReplace = false)
        assert(server.requests.map(_.method) == Seq("GET", "PUT"))
        assert(server.requests.forall(request => request.path.endsWith("/custom-analyzer") &&
          request.headers("ocp-apim-subscription-key") == "scoped-key"))
        defaults.resetAnalyzerId()
        val error = intercept[IllegalArgumentException](analyzer.createAnalyzer(definition, allowReplace = false))
        assert(error.getMessage.contains("explicit analyzerId") && server.requests.size == 2)
        assert(!analyzer.isSet(analyzer.url) && !analyzer.isSet(analyzer.analyzerId))
      }
    }
  }
}
