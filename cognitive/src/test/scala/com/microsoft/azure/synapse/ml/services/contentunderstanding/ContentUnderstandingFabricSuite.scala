// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.contentunderstanding

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.io.http.{HTTPRequestData, HeaderData, RequestLineData}
import com.microsoft.azure.synapse.ml.services.ai.AIDefaults
import org.apache.http.HttpStatus
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.util.Identifiable
import org.apache.spark.sql.{DataFrame, Row}

import java.util.concurrent.atomic.AtomicReference

private[contentunderstanding] class TestableFabricContentUnderstanding(
    trustedRoot: String,
    rejectTokenLookup: Boolean = false,
    rejectTokenRefresh: Boolean = false) extends ContentUnderstanding("fabric-cu-test") {
  setDefaultInternalEndpoint(trustedRoot)

  override def copy(extra: ParamMap): ContentUnderstanding =
    copyValues(new TestableFabricContentUnderstanding(trustedRoot, rejectTokenLookup, rejectTokenRefresh), extra)

  override protected def fabricEndpoint: Option[String] = Some(ContentUnderstandingFabricAuth.endpointUrl(trustedRoot))

  override protected def currentFabricAuthHeader: String = {
    require(!rejectTokenLookup, "Unexpected Fabric token lookup.")
    "MwcToken test-token"
  }

  override protected def refreshFabricAuthHeader(rejected: String): String = {
    require(!rejectTokenLookup && !rejectTokenRefresh, "Unexpected Fabric token refresh.")
    "MwcToken refreshed-test-token"
  }
}

/** The workspace route that the current runtime reports, as FabricClient does on Fabric. None is off Fabric. */
private[contentunderstanding] object FabricRuntimeRoute {
  val Root = new AtomicReference[Option[String]](None)
}

/** A stage on the simulated runtime. Loading rebuilds it through the uid constructor, like any saved stage. */
private[contentunderstanding] class TestableRuntimeRouteContentUnderstanding(uid: String)
  extends ContentUnderstanding(uid) {
  def this() = this(Identifiable.randomUID("TestableRuntimeRouteContentUnderstanding"))

  FabricRuntimeRoute.Root.get.foreach(setDefaultInternalEndpoint)

  override protected def fabricEndpoint: Option[String] =
    FabricRuntimeRoute.Root.get.map(ContentUnderstandingFabricAuth.endpointUrl)

  override protected def currentFabricAuthHeader: String = "MwcToken test-token"
}

class ContentUnderstandingFabricSuite extends TestBase {
  import ContentUnderstandingFixtures.{Accepted => accepted, LocationPath, Succeeded, _}
  import ContentUnderstandingStub.withReplies

  private val fabricRootPath = "/webapi/capacities/capacity-1/workloads/ML/AI/Automatic/workspaceid/workspace-1"
  private val fabricGateway = fabricRootPath + "/cognitive"
  private val succeeded = ContentUnderstandingStubReply(HttpStatus.SC_OK, Succeeded)
  private val unauthorized =
    ContentUnderstandingStubReply(HttpStatus.SC_UNAUTHORIZED, """{"error":{"code":"Expired"}}""")
  private val fabricAccepted =
    accepted.copy(headers = accepted.headers.updated("Operation-Location", "$ROOT" + fabricGateway + LocationPath))

  private def input: DataFrame = spark.range(0L, 1L, 1L, 1).toDF("id")

  private def credentialInput: DataFrame = input.selectExpr("id", "'row-credential' AS credential")

  private def resultOf(transformer: ContentUnderstanding, frame: DataFrame = input): ContentUnderstandingResponse =
    ContentUnderstandingResponse.makeFromRowConverter(transformer.transform(frame).collect().head.getAs[Row]("result"))

  private def fabricStage(server: ContentUnderstandingStub, rejectTokenLookup: Boolean = false,
                          rejectTokenRefresh: Boolean = false): ContentUnderstanding =
    new TestableFabricContentUnderstanding(server.endpoint + fabricRootPath, rejectTokenLookup, rejectTokenRefresh)
      .setDocumentBytes(Array[Byte](1)).setPollingDelay(0).setMaxPollAttempts(2)
      .setOutputCol("result").setErrorCol("error")

  private type Configure = ContentUnderstanding => ContentUnderstanding

  private def credential(header: (String, String))(configure: Configure): (Configure, (String, String)) =
    (configure, header)

  // Each stage credential, including defaults and column bindings, with the header it sends to its resource.
  private val credentials = Seq(
    credential("ocp-apim-subscription-key" -> "explicit-key")(_.setSubscriptionKey("explicit-key")),
    credential("authorization" -> "Bearer explicit-token")(_.setAADToken("explicit-token")),
    credential("authorization" -> "Bearer explicit-custom")(_.setCustomAuthHeader("Bearer explicit-custom")),
    credential("authorization" -> "MwcToken explicit-mwc")(
      _.setCustomHeaders(Map("Authorization" -> "MwcToken explicit-mwc"))),
    credential("ocp-apim-subscription-key" -> "header-key")(
      _.setCustomHeaders(Map("Ocp-Apim-Subscription-Key" -> "header-key"))),
    credential("ocp-apim-subscription-key" -> "row-credential")(_.setSubscriptionKeyCol("credential")),
    credential("authorization" -> "Bearer row-credential")(_.setAADTokenCol("credential")),
    credential("authorization" -> "row-credential")(_.setCustomAuthHeaderCol("credential")),
    credential("authorization" -> "Bearer default-token")(_.setDefaultAADToken("default-token")),
    credential("ocp-apim-subscription-key" -> "default-key")(_.setDefaultSubscriptionKey("default-key")))

  test("the workspace route and workload identity carry analysis and polling") {
    withReplies(Seq(fabricAccepted, succeeded)) { server =>
      val transformer = fabricStage(server)
      assert(!transformer.isSet(transformer.url))
      assert(resultOf(transformer).status == "Succeeded")
      assert(server.requests.map(_.path) ==
        Seq(fabricGateway + AnalyzersPath + "/prebuilt-read:analyze", fabricGateway + ResultsPath + "op-1"))
      assert(server.requests.forall(_.headers("authorization") == "MwcToken test-token"))
      assert(server.requests.forall(!_.headers.contains("x-synapseml-implicit-fabric-auth")))
    }
  }

  test("the workload token is refreshed once for a rejected submission and once for a poll") {
    withReplies(Seq(unauthorized, fabricAccepted, unauthorized, succeeded)) { server =>
      assert(resultOf(fabricStage(server)).status == "Succeeded")
      assert(server.requests.map(_.method) == Seq("POST", "POST", "GET", "GET"))
      assert(server.requests.map(_.headers("authorization")) == Seq("MwcToken test-token",
        "MwcToken refreshed-test-token", "MwcToken test-token", "MwcToken refreshed-test-token"))
    }
    withReplies(Seq(unauthorized)) { server =>
      assert(resultOf(fabricStage(server)).status == "Rejected")
      assert(server.requests.size == 2)
    }
    // A 401 that carries an operation handle may have been accepted, so it is never replayed.
    withReplies(Seq(unauthorized.copy(headers = fabricAccepted.headers))) { server =>
      assert(resultOf(fabricStage(server).setOperationMode("submit")).status == "Unknown")
      assert(server.requests.size == 1)
    }
  }

  test("credentials without an endpoint fail on the workspace route before any token lookup or request") {
    withReplies(Seq(succeeded)) { server =>
      credentials.foreach { case (configure, _) =>
        val stage = configure(fabricStage(server, rejectTokenLookup = true))
        val error = intercept[IllegalArgumentException](stage.transform(credentialInput))
        assert(error.getMessage.contains(ContentUnderstandingFabricAuth.ExplicitCredentialsError))
      }
      assert(server.requests.isEmpty)
    }
  }

  test("credentials with an explicit endpoint reach that resource and are never refreshed") {
    credentials.foreach { case (configure, (name, value)) =>
      withReplies(Seq(ContentUnderstandingStubReply(HttpStatus.SC_UNAUTHORIZED, "{}"), succeeded)) { server =>
        val stage = configure(fabricStage(server, rejectTokenLookup = true)).setEndpoint(server.endpoint)
        assert(resultOf(stage, credentialInput).status == "Rejected")
        assert(server.requests.size == 1)
        assert(resultOf(stage, credentialInput).status == "Succeeded")
        assert(server.requests.map(_.path) == Seq.fill(2)(AnalyzersPath + "/prebuilt-read:analyze"))
        assert(server.requests.forall(_.headers.get(name).contains(value)))
      }
    }
  }

  test("a row credential on the workspace route fails only that row and is never sent") {
    withReplies(Seq(fabricAccepted, succeeded)) { server =>
      val rows = spark.createDataFrame(Seq(
        "token" -> Map("Authorization" -> "Bearer row-token"),
        "key" -> Map("Ocp-Apim-Subscription-Key" -> "row-key"),
        "keyless" -> Map("x-ms-client-request-id" -> "keyless-row"))).toDF("id", "headers")
      val results = fabricStage(server).setCustomHeadersCol("headers").transform(rows).collect().map(row =>
        row.getAs[String]("id") -> ContentUnderstandingResponse.makeFromRowConverter(row.getAs[Row]("result"))).toMap
      Seq("token", "key").foreach { id =>
        assert(results(id).status == "Failed")
        assert(results(id).error.exists(error => error.contains("InvalidInput") &&
          error.contains("need an explicit endpoint")))
      }
      assert(results("keyless").status == "Succeeded")
      assert(server.requests.size == 2)
      assert(server.requests.forall(request => request.headers("authorization") == "MwcToken test-token" &&
        request.headers.get("x-ms-client-request-id").contains("keyless-row")))
      val rowCredentials = Seq("row-token", "row-key")
      assert(!server.requests.exists(_.headers.values.exists(value => rowCredentials.exists(value.contains))))
    }
  }

  test("a failed initial token lookup fails the row before sending and keeps a supplied poll handle") {
    withReplies(Seq(succeeded)) { server =>
      val analyzed = fabricStage(server, rejectTokenLookup = true).transform(input).collect().head
      val result = ContentUnderstandingResponse.makeFromRowConverter(analyzed.getAs[Row]("result"))
      assert(result.status == "Rejected")
      assert(result.error.exists(_.contains("FabricAuthenticationError")))
      assert(Option(analyzed.getAs[Row]("error")).isDefined)
      val handle = server.endpoint + fabricGateway + LocationPath
      val polled = resultOf(fabricStage(server, rejectTokenLookup = true)
        .setOperationMode("poll").setOperationLocation(handle))
      assert(polled.status == "Unknown")
      assert(polled.operationLocation.contains(handle))
      assert(polled.error.exists(_.contains("FabricAuthenticationError")))
      assert(server.requests.isEmpty)
    }
  }

  test("poll mode sends the workload token, and the token placeholder fails closed without it") {
    withReplies(Seq(succeeded)) { server =>
      val handle = server.endpoint + fabricGateway + LocationPath
      assert(resultOf(fabricStage(server).setOperationMode("poll").setOperationLocation(handle)).status ==
        "Succeeded")
      assert(server.requests.map(_.headers("authorization")) == Seq("MwcToken test-token"))
    }
    val placeholder = HTTPRequestData(RequestLineData("GET", "https://example.invalid", None),
      Array(HeaderData("Authorization", ContentUnderstandingFabricAuth.PendingAuthorization)), None)
    val unsent = ContentUnderstandingFabricAuth.exchange(None, placeholder, new ContentUnderstandingBudget(1000))(
      _ => throw new AssertionError("The token placeholder reached the wire."))
    assert(unsent.notSent && unsent.diagnostic.exists(_.contains("FabricAuthenticationError")))
  }

  test("a failed token refresh keeps the accepted operation handle") {
    withReplies(Seq(fabricAccepted, ContentUnderstandingStubReply(HttpStatus.SC_UNAUTHORIZED, "{}"))) { server =>
      val result = resultOf(fabricStage(server, rejectTokenRefresh = true))
      assert(result.status == "Running")
      assert(result.error.exists(_.contains("FabricAuthenticationError")))
      assert(result.operationLocation.contains(server.endpoint + fabricGateway + LocationPath))
      assert(server.requests.map(_.method) == Seq("POST", "GET", "GET"))
    }
  }

  test("endpoints outside the trusted workspace route never get the workload token") {
    withReplies(Seq(accepted)) { server =>
      val transformer = fabricStage(server, rejectTokenLookup = true).setEndpoint(server.endpoint)
        .setOperationMode("submit")
      assert(resultOf(transformer).status == "Running")
      assert(!server.requests.head.headers.contains("authorization"))
    }
    withReplies(Seq(succeeded)) { server =>
      val transformer = fabricStage(server, rejectTokenLookup = true)
      transformer.setUrl(transformer.getUrl)
      assert(resultOf(transformer).status == "Succeeded")
      assert(!server.requests.head.headers.contains("authorization"))
    }
    withReplies(Seq(succeeded)) { server =>
      val otherRoot = (server.endpoint + fabricRootPath).replace("workspace-1", "workspace-2")
      val transformer = fabricStage(server, rejectTokenLookup = true).setDefaultInternalEndpoint(otherRoot)
      val error = intercept[IllegalArgumentException](transformer.transform(input))
      assert(error.getMessage.contains("explicit endpoint outside Fabric"))
      assert(server.requests.isEmpty)
    }
  }

  test("a scoped AIDefaults endpoint replaces the workspace route without a token lookup") {
    val defaults = AIDefaults.forApi("content_understanding")
    defaults.reset()
    try {
      withReplies(Seq(succeeded)) { server =>
        defaults.setEndpoint(server.endpoint).setApiKey("scoped-key")
        val transformer = fabricStage(server, rejectTokenLookup = true)
        assert(resultOf(transformer).status == "Succeeded")
        assert(server.requests.head.path == AnalyzersPath + "/prebuilt-read:analyze")
        assert(server.requests.head.headers("ocp-apim-subscription-key") == "scoped-key")
        assert(!server.requests.head.headers.contains("authorization"))
        assert(!transformer.isSet(transformer.url))
      }
    } finally defaults.reset()
  }

  test("operation URLs outside the workspace route are rejected before authentication") {
    withReplies(Seq(fabricAccepted)) { server =>
      val valid = server.endpoint + fabricGateway + LocationPath
      fabricStage(server, rejectTokenLookup = true).setOperationMode("poll").setOperationLocation(valid)
        .transformSchema(input.schema)
      Seq(
        valid.replace("workspace-1", "workspace-2"),
        valid.replace("capacity-1", "capacity-2"),
        valid.replace("/AI/", "/ML/"),
        server.endpoint + LocationPath,
        valid.replace("/cognitive/", "/cognitive/../cognitive/"),
        valid.replace("/cognitive/", "/cognitive/%2e%2e/cognitive/"),
        valid.replace("127.0.0.1", "127.0.0.2")).foreach { location =>
        val transformer = fabricStage(server, rejectTokenLookup = true)
          .setOperationMode("poll").setOperationLocation(location)
        intercept[IllegalArgumentException](transformer.transformSchema(input.schema))
      }
      assert(server.requests.isEmpty)
    }
  }

  test("analyzer management on the workspace route fails before authentication or network access") {
    withReplies(Seq(accepted)) { server =>
      val transformer = fabricStage(server, rejectTokenLookup = true)
      val error = intercept[IllegalArgumentException](transformer.getAnalyzer())
      assert(error.getMessage.contains("not analyzer management"))
      intercept[IllegalArgumentException](transformer.createAnalyzer("{}", allowReplace = false))
      assert(server.requests.isEmpty)
    }
  }

  private def saved(stage: ContentUnderstanding, name: String): String = {
    val path = tmpDir.resolve(name).toString
    stage.write.save(path)
    path
  }

  test("a saved keyless stage takes the workspace route of the runtime that loads it") {
    withReplies(Seq(succeeded)) { server =>
      val routeB = fabricRootPath.replace("workspace-1", "workspace-2")
      def stage: ContentUnderstanding =
        new TestableRuntimeRouteContentUnderstanding().setDocumentBytes(Array[Byte](1))
        .setOutputCol("result").setErrorCol("error")
      try {
        FabricRuntimeRoute.Root.set(Some(server.endpoint + fabricRootPath))
        val keyless = saved(stage, "keyless-in-workspace-1")
        val explicit = saved(stage.setEndpoint(server.endpoint), "explicit-in-workspace-1")
        FabricRuntimeRoute.Root.set(Some(server.endpoint + routeB))
        val loaded = ContentUnderstanding.load(keyless)
        assert(!loaded.isSet(loaded.url))
        assert(loaded.getUrl == ContentUnderstandingFabricAuth.endpointUrl(server.endpoint + routeB))
        assert(resultOf(loaded).status == "Succeeded")
        val loadedExplicit = ContentUnderstanding.load(explicit)
        assert(loadedExplicit.isSet(loadedExplicit.url))
        assert(loadedExplicit.getUrl == server.endpoint + AnalyzersPath)
        assert(resultOf(loadedExplicit).status == "Succeeded")
        assert(server.requests.map(request => request.path -> request.headers.get("authorization")) == Seq(
          routeB + "/cognitive" + AnalyzersPath + "/prebuilt-read:analyze" -> Some("MwcToken test-token"),
          AnalyzersPath + "/prebuilt-read:analyze" -> None))
      } finally {
        FabricRuntimeRoute.Root.set(None)
      }
    }
  }

  test("off Fabric, save and load keep an explicit endpoint, and a keyless stage still needs one") {
    withReplies(Seq(succeeded)) { server =>
      def stage: ContentUnderstanding = new ContentUnderstanding().setDocumentBytes(Array[Byte](1))
        .setOutputCol("result").setErrorCol("error")
      val keyless = ContentUnderstanding.load(saved(stage, "keyless-off-fabric"))
      assert(!keyless.isDefined(keyless.url))
      val error = intercept[IllegalArgumentException](keyless.transform(input))
      assert(error.getMessage.contains("explicit endpoint outside Fabric"))
      val explicit = ContentUnderstanding.load(saved(stage.setEndpoint(server.endpoint), "explicit-off-fabric"))
      assert(explicit.isSet(explicit.url) && explicit.getUrl == server.endpoint + AnalyzersPath)
      assert(resultOf(explicit).status == "Succeeded")
      assert(server.requests.map(_.path) == Seq(AnalyzersPath + "/prebuilt-read:analyze"))
    }
  }
}
