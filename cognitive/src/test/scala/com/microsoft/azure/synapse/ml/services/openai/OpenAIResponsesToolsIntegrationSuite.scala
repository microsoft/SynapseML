// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.spark.sql.{DataFrame, Row, functions => F}
import org.apache.spark.sql.types._
import spray.json._

import java.net.{InetSocketAddress, ServerSocket}
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.JavaConverters._
import scala.io.Source

class OpenAIResponsesToolsIntegrationSuite extends TestBase {
  import spark.implicits._

  private def freePort(): Int = {
    val socket = new ServerSocket(0)
    try {
      socket.getLocalPort
    } finally {
      socket.close()
    }
  }

  private def readBody(exchange: HttpExchange): String = {
    val source = Source.fromInputStream(exchange.getRequestBody, "UTF-8")
    try {
      source.mkString
    } finally {
      source.close()
    }
  }

  private def respond(exchange: HttpExchange, body: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.add("Content-Type", "application/json")
    exchange.sendResponseHeaders(200, bytes.length)
    val output = exchange.getResponseBody
    try {
      output.write(bytes)
    } finally {
      output.close()
      exchange.close()
    }
  }

  private def defaultResponse(body: String): String =
    if (body.contains("function_call_output")) ToolTestFixtures.MessageResponseJson
    else ToolTestFixtures.ToolCallResponseJson

  private def withServer(test: (String, ConcurrentLinkedQueue[String]) => Unit): Unit =
    withResponder(defaultResponse)(test)

  private def withResponder(response: String => String)
                           (test: (String, ConcurrentLinkedQueue[String]) => Unit): Unit = {
    val port = freePort()
    val requests = new ConcurrentLinkedQueue[String]()
    val server = HttpServer.create(new InetSocketAddress("localhost", port), 10)
    server.createContext("/v1/responses", (exchange: HttpExchange) => {
      val body = readBody(exchange)
      requests.add(body)
      respond(exchange, response(body))
    })
    server.start()
    try {
      test(s"http://localhost:$port/v1", requests)
    } finally {
      server.stop(0)
    }
  }

  private def toolResultsDf(rows: Seq[Row], outputType: DataType = StringType): DataFrame = {
    val resultType = ArrayType(StructType(Seq(
      StructField("call_id", StringType), StructField("output", outputType), StructField("status", StringType))))
    spark.createDataFrame(rows.asJava, StructType(Seq(
      StructField("id", IntegerType),
      StructField("tool_results", resultType),
      StructField("response_id", StringType))))
  }

  private def continuation(url: String): OpenAIResponses = new OpenAIResponses()
    .setUrl(url)
    .setDeploymentName("gpt-5.1")
    .setSubscriptionKey("local-stub-key")
    .setToolResultsCol("tool_results")
    .setPreviousResponseIdCol("response_id")
    .setTools(ToolTestFixtures.WeatherToolJson)
    .setOutputCol("out")
    .setConcurrency(1)

  private def requestInputs(requests: ConcurrentLinkedQueue[String]): Seq[Seq[JsObject]] =
    requests.iterator().asScala.toSeq.map(_.parseJson.asJsObject.fields("input").asInstanceOf[JsArray]
      .elements.map(_.asJsObject))

  test("Responses executor path sends tools and projects structured calls") {
    withServer { (url, requests) =>
      val transformer = new OpenAIResponses()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setMessagesCol("messages")
        .setOutputCol("out")
        .setTools(ToolTestFixtures.WeatherToolJson)
        .setToolChoice("auto")
        .setReplayItemsCol("replay")
        .setConcurrency(1)
        .setTimeout(30.0)

      val result = transformer.transform(
        Seq(Seq(OpenAIMessage("user", "Weather in Seattle?"))).toDF("messages")
      ).collect().head

      val request = requests.iterator().asScala.toSeq.head.parseJson.asJsObject
      assert(request.fields("tools").isInstanceOf[JsArray])
      assert(request.fields("tool_choice") === JsString("auto"))
      assert(request.fields("model") === JsString("gpt-5.1"))
      assert(request.fields("input").asInstanceOf[JsArray].elements.head
        .asJsObject.fields("role") === JsString("user"))
      assert(result.getAs[Seq[Row]](transformer.getToolCallsCol) ===
        Seq(Row("call_a", "get_weather", """{"city":"Seattle"}""")))
      assert(result.getAs[Row]("out").getAs[String]("status") === "completed")
      assert(result.getAs[Row](transformer.getErrorCol) == null) //scalastyle:ignore null
      val replay = result.getAs[String]("replay").parseJson.asInstanceOf[JsArray].elements
      assert(replay.map(_.asJsObject.fields("type")) === Seq(JsString("function_call")))
    }
  }

  test("tool results continue a stored response without messages") {
    withServer { (url, requests) =>
      val df = toolResultsDf(Seq(Row(1, Seq(Row("call_a", """{"tempC":20}""", "completed")), "resp_1")))
      val transformer = continuation(url)

      val result = transformer.transform(df)
        .select(transformer.getOutputMessageText("out").as("text"))
        .collect().head.getString(0)
      assert(result === "It is 20C in Seattle.")

      val request = requests.iterator().asScala.toSeq.head.parseJson.asJsObject
      val input = request.fields("input").asInstanceOf[JsArray].elements
      assert(input.size === 1)
      assert(input.head.asJsObject.fields("type") === JsString("function_call_output"))
      assert(input.head.asJsObject.fields("call_id") === JsString("call_a"))
      assert(input.head.asJsObject.fields("status") === JsString("completed"))
      assert(request.fields("previous_response_id") === JsString("resp_1"))
    }
  }

  test("tool results with struct, map and numeric outputs are sent as text") {
    withServer { (url, requests) =>
      val transformer = continuation(url)
      val structOutput = spark.createDataFrame(Seq(Row(1, "resp_1")).asJava, StructType(Seq(
        StructField("id", IntegerType), StructField("response_id", StringType))))
        .withColumn("tool_results", F.array(F.struct(
          F.lit("call_a").as("call_id"),
          F.lit("get_weather").as("name"),
          F.struct(F.lit(20).as("temperatureC"), F.lit("sunny").as("sky")).as("output"))))
      val mapOutput = structOutput.withColumn("tool_results", F.array(F.struct(
        F.lit("call_a").as("call_id"), F.map(F.lit("temperatureC"), F.lit(20)).as("output"))))
      val numberOutput = structOutput.withColumn("tool_results", F.array(F.struct(
        F.lit("call_a").as("call_id"), F.lit(20.5).as("output"))))
      Seq(structOutput, mapOutput, numberOutput).foreach { df =>
        val row = transformer.transform(df).collect().head
        assert(row.getAs[Row](transformer.getErrorCol) == null) //scalastyle:ignore null
      }
      val outputs = requestInputs(requests).map(_.head.fields("output"))
      assert(outputs === Seq(JsString("""{"temperatureC":20,"sky":"sunny"}"""),
        JsString("""{"temperatureC":20}"""), JsString("20.5")))
      assert(requestInputs(requests).forall(_.head.fields.keySet === Set("type", "call_id", "output")))
    }
  }

  test("malformed per-row tools populate errorCol without aborting the partition") {
    withServer { (url, requests) =>
      val transformer = new OpenAIResponses()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setMessagesCol("messages")
        .setToolsCol("row_tools")
        .setOutputCol("out")
        .setConcurrency(1)
      val df = Seq(
        (1, Seq(OpenAIMessage("user", "valid request")), ToolTestFixtures.WeatherToolJson),
        (2, Seq(OpenAIMessage("user", "invalid request")), "[{")
      ).toDF("id", "messages", "row_tools")
      val rows = transformer.transform(df).orderBy("id").collect()
      assert(rows.head.getAs[Row]("out") != null) //scalastyle:ignore null
      assert(rows.head.getAs[Row](transformer.getErrorCol) == null) //scalastyle:ignore null
      assert(rows(1).getAs[Row]("out") == null) //scalastyle:ignore null
      assert(rows(1).getAs[Row](transformer.getErrorCol).getAs[String]("response")
        .contains("tools must be a JSON array"))
      val bodies = requests.iterator().asScala.toSeq
      assert(bodies.nonEmpty)
      assert(bodies.forall(_.contains("valid request")))
      assert(!bodies.exists(_.contains("invalid request")))
    }
  }

  test("row-bound toolChoice is validated against scalar tools before HTTP execution") {
    withServer { (url, requests) =>
      val transformer = new OpenAIResponses()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setMessagesCol("messages")
        .setTools(ToolTestFixtures.WeatherToolJson)
        .setToolChoiceCol("row_choice")
        .setOutputCol("out")
        .setConcurrency(1)

      val df = Seq(
        (1, Seq(OpenAIMessage("user", "valid request")),
          """{"type":"function","name":"get_weather"}"""),
        (2, Seq(OpenAIMessage("user", "invalid request")),
          """{"type":"function","name":"missing_tool"}""")
      ).toDF("id", "messages", "row_choice")

      val rows = transformer.transform(df).orderBy("id").collect()
      assert(rows.head.getAs[Row]("out") != null) //scalastyle:ignore null
      assert(rows.head.getAs[Row](transformer.getErrorCol) == null) //scalastyle:ignore null
      assert(rows(1).getAs[Row]("out") == null) //scalastyle:ignore null
      assert(rows(1).getAs[Row](transformer.getErrorCol).getAs[String]("response")
        .contains("unknown function 'missing_tool'"))

      val bodies = requests.iterator().asScala.toSeq
      assert(bodies.nonEmpty)
      assert(bodies.forall(_.contains("valid request")))
      assert(!bodies.exists(_.contains("invalid request")))
    }
  }

  test("scalar toolChoice requires non-blank per-row tools") {
    withServer { (url, requests) =>
      val transformer = new OpenAIResponses()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setMessagesCol("messages")
        .setToolsCol("row_tools")
        .setToolChoice("required")
        .setOutputCol("out")
        .setConcurrency(1)

      val df = Seq(
        (1, Seq(OpenAIMessage("user", "valid request")), ToolTestFixtures.WeatherToolJson),
        (2, Seq(OpenAIMessage("user", "invalid request")), " ")
      ).toDF("id", "messages", "row_tools")

      val rows = transformer.transform(df).orderBy("id").collect()
      assert(rows.head.getAs[Row]("out") != null) //scalastyle:ignore null
      assert(rows(1).getAs[Row]("out") == null) //scalastyle:ignore null
      assert(rows(1).getAs[Row](transformer.getErrorCol).getAs[String]("response")
        .contains("toolChoice requires tools"))

      val bodies = requests.iterator().asScala.toSeq
      assert(bodies.nonEmpty)
      assert(bodies.forall(_.contains("valid request")))
      assert(!bodies.exists(_.contains("invalid request")))
    }
  }

  test("continuation rows without input are skipped and malformed results fail before HTTP") {
    withServer { (url, requests) =>
      val rows = Seq(
        Row(1, Seq(Row("call_a", "ok", null)), "resp_1"), //scalastyle:ignore null
        Row(2, Seq.empty[Row], "resp_2"),
        Row(3, null, "resp_3"), //scalastyle:ignore null
        Row(4, Seq(Row("call_a", "x", null), Row("call_a", "y", null)), "resp_4") //scalastyle:ignore null
      )
      val transformer = continuation(url)

      // Sort after collect: orderBy's range sampling would evaluate the HTTP plan a second time.
      val output = transformer.transform(toolResultsDf(rows)).collect()
        .sortBy(_.getAs[Int]("id"))
      assert(output.head.getAs[Row]("out") != null) //scalastyle:ignore null
      output.slice(1, 3).foreach { row =>
        assert(row.getAs[Row]("out") == null) //scalastyle:ignore null
        assert(row.getAs[Row](transformer.getErrorCol) == null) //scalastyle:ignore null
      }
      assert(output(3).getAs[Row]("out") == null) //scalastyle:ignore null
      assert(output(3).getAs[Row](transformer.getErrorCol).getAs[String]("response") ===
        "tool result call_id values must be unique")
      assert(requests.size() === 1)
      assert(requests.peek().contains("resp_1"))

      val plain = new OpenAIResponses()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setMessagesCol("messages")
        .setOutputCol("out")
      val empty = plain.transform(Seq(Seq.empty[OpenAIMessage]).toDF("messages")).collect().head
      assert(empty.getAs[Row](plain.getErrorCol).getAs[String]("response") === "messages must not be empty")
      assert(requests.size() === 1)
    }
  }

  test("continuation rows with invalid messages send no request") {
    withServer { (url, requests) =>
      val messageType = ArrayType(StructType(Seq(
        StructField("role", StringType),
        StructField("content", StringType))))
      val schema = StructType(Seq(
        StructField("id", IntegerType),
        StructField("messages", messageType),
        StructField("tool_results", ToolTestFixtures.ToolResultsType),
        StructField("response_id", StringType)
      ))
      val rows = Seq(
        Row(1, Seq(Row(null, "follow up question")), //scalastyle:ignore null
          Seq(ToolTestFixtures.toolResult("call_a", "ok")), "resp_invalid"),
        Row(2, Seq(Row("user", "follow up question")),
          Seq(ToolTestFixtures.toolResult("call_b", "ok")), "resp_valid")
      )
      val transformer = continuation(url).setMessagesCol("messages")

      val output = transformer.transform(spark.createDataFrame(rows.asJava, schema)).collect()
        .sortBy(_.getAs[Int]("id"))
      assert(output.head.getAs[Row]("out") == null) //scalastyle:ignore null
      assert(output.head.getAs[Row](transformer.getErrorCol).getAs[String]("response") ===
        "messages[0].role must be a non-empty string")
      assert(output(1).getAs[Row]("out") != null) //scalastyle:ignore null
      assert(output(1).getAs[Row](transformer.getErrorCol) == null) //scalastyle:ignore null
      val bodies = requests.iterator().asScala.toSeq
      assert(bodies.size === 1)
      assert(bodies.head.contains("resp_valid"))
      assert(!bodies.exists(_.contains("resp_invalid")))
    }
  }

  test("rows without continuation context or with non-positive maxToolCalls fail before HTTP") {
    withServer { (url, requests) =>
      val rows = Seq(
        Row(1, Seq(Row("call_a", "ok", null)), "resp_valid"), //scalastyle:ignore null
        Row(2, Seq(Row("call_b", "ok", null)), " "), //scalastyle:ignore null
        Row(3, Seq(Row("call_c", "ok", null)), "resp_zero") //scalastyle:ignore null
      )
      val transformer = continuation(url).setMaxToolCallsCol("max_calls")
      val df = toolResultsDf(rows).withColumn("max_calls", F.when(F.col("id") === 3, 0).otherwise(2))

      val output = transformer.transform(df).collect().sortBy(_.getAs[Int]("id"))
      def error(index: Int): String = output(index).getAs[Row](transformer.getErrorCol).getAs[String]("response")
      assert(output.head.getAs[Row]("out") != null) //scalastyle:ignore null
      assert(error(1).startsWith("tool results need a previous_response_id"))
      assert(error(2) === "maxToolCalls must be a positive integer")
      val bodies = requests.iterator().asScala.toSeq
      assert(bodies.size === 1)
      assert(bodies.head.contains("resp_valid"))

      // A blank scalar previous_response_id is not continuation context either.
      val blankScalar = continuation(url).setPreviousResponseId(" ")
      val blank = blankScalar.transform(toolResultsDf(rows.take(1))).collect().head
      assert(blank.getAs[Row](blankScalar.getErrorCol).getAs[String]("response")
        .startsWith("tool results need a previous_response_id"))
      assert(requests.size() === 1)
    }
  }

  private def promptResponse(body: String): String =
    if (body.contains("\"call_b\"")) ToolTestFixtures.MessageResponseJson
    else if (body.contains("function_call_output")) ToolTestFixtures.SecondToolCallResponseJson
    else if (body.contains("Boston")) ToolTestFixtures.TextResponseJson
    else ToolTestFixtures.ToolCallResponseJson

  private def weatherPrompt(url: String): OpenAIPrompt = new OpenAIPrompt()
    .setUrl(url)
    .setDeploymentName("gpt-5.1")
    .setSubscriptionKey("local-stub-key")
    .setApiType("responses")
    .setPromptTemplate("What is the weather in {city}?")
    .setTools(ToolTestFixtures.WeatherToolJson)
    .setToolCallsCol("tool_calls")
    .setResponseIdCol("response_id")
    .setOutputCol("answer")
    .setConcurrency(1)

  private def withResults(df: DataFrame): DataFrame =
    df.withColumn("tool_results", F.transform(F.col("tool_calls"), call => F.struct(
      call.getField("call_id").as("call_id"),
      F.struct(F.lit(20).as("temperatureC")).as("output"))))

  private def byCity(df: DataFrame): Map[String, Row] =
    df.collect().map(row => row.getAs[String]("city") -> row).toMap

  test("OpenAIPrompt completes the Responses tool round trip in one stage") {
    withResponder(promptResponse) { (url, requests) =>
      val prompt = weatherPrompt(url)
      val cities = Seq("Seattle", "Boston").toDF("city")
      val asked = prompt.transform(cities).cache()
      assert(asked.schema.fieldNames.toSeq ===
        Seq("city", "answer", "tool_calls", "response_id", prompt.getErrorCol))
      assert(DataType.equalsStructurally(asked.schema, prompt.transformSchema(cities.schema),
        ignoreNullability = true))
      val first = byCity(asked)
      assert(first("Seattle").getAs[String]("answer") == null) //scalastyle:ignore null
      assert(first("Seattle").getAs[Seq[Row]]("tool_calls") ===
        Seq(Row("call_a", "get_weather", """{"city":"Seattle"}""")))
      assert(first("Seattle").getAs[String]("response_id") === "resp_1")
      assert(first("Seattle").getAs[Row](prompt.getErrorCol) == null) //scalastyle:ignore null
      assert(first("Boston").getAs[String]("answer") === "It is 24C in Boston.")
      assert(first("Boston").isNullAt(first("Boston").fieldIndex("tool_calls")))
      assert(requests.size() === 2)
      assert(requests.asScala.forall(_.parseJson.asJsObject.fields("store") === JsTrue))

      val results = withResults(asked)
      val continued = prompt.setPreviousResponseIdCol("response_id").setToolResultsCol("tool_results")
      val answered = continued.transform(results).cache()
      assert(DataType.equalsStructurally(answered.schema, continued.transformSchema(results.schema),
        ignoreNullability = true))
      val second = byCity(answered)
      assert(second("Seattle").getAs[String]("answer") == null) //scalastyle:ignore null
      assert(second("Seattle").getAs[Seq[Row]]("tool_calls").map(_.getAs[String]("call_id")) === Seq("call_b"))
      assert(second("Seattle").getAs[String]("response_id") === "resp_3")
      assert(second("Boston").getAs[String]("answer") === "It is 24C in Boston.")
      assert(second("Boston").getAs[String]("response_id") === "resp_text")
      assert(requests.size() === 3)
      val request = requests.asScala.last.parseJson.asJsObject
      assert(request.fields("previous_response_id") === JsString("resp_1"))
      assert(request.fields("tools").isInstanceOf[JsArray])
      val input = request.fields("input").asInstanceOf[JsArray].elements.map(_.asJsObject)
      assert(input.map(_.fields("type")) === Seq(JsString("function_call_output")))
      assert(input.head.fields("output") === JsString("""{"temperatureC":20}"""))

      // A second round: the same stage answers the new call and reads the newest response id.
      val last = byCity(continued.transform(withResults(answered.drop("tool_results"))))
      assert(last("Seattle").getAs[String]("answer") === "It is 20C in Seattle.")
      assert(last("Seattle").isNullAt(last("Seattle").fieldIndex("tool_calls")))
      assert(last("Seattle").getAs[String]("response_id") === "resp_2")
      assert(last("Boston").getAs[String]("answer") === "It is 24C in Boston.")
      assert(requests.size() === 4)
      assert(requests.asScala.last.parseJson.asJsObject.fields("previous_response_id") === JsString("resp_3"))
      answered.unpersist()
      asked.unpersist()
    }
  }

  test("OpenAIPrompt reports a continuation row without a response id and sends no request for it") {
    withResponder(promptResponse) { (url, requests) =>
      val prompt = weatherPrompt(url).setPreviousResponseIdCol("response_id").setToolResultsCol("tool_results")
      val input = Seq(("Seattle", "resp_1"), ("Portland", null)).toDF("city", "response_id") //scalastyle:ignore null
        .withColumn("tool_results", F.array(F.struct(F.lit("call_a").as("call_id"), F.lit("20").as("output"))))
      val rows = byCity(prompt.transform(input))
      assert(rows("Seattle").getAs[Seq[Row]]("tool_calls").map(_.getAs[String]("call_id")) === Seq("call_b"))
      assert(rows("Portland").getAs[Row](prompt.getErrorCol).getAs[String]("response")
        .startsWith("tool results need a previous_response_id"))
      assert(rows("Portland").getAs[String]("answer") == null) //scalastyle:ignore null
      assert(requests.size() === 1)

      val stateless = intercept[IllegalArgumentException] {
        weatherPrompt(url).setStore(false).setPreviousResponseIdCol("response_id").setToolResultsCol("tool_results")
          .transform(input)
      }
      assert(stateless.getMessage.contains("do not set store=False"))
    }
  }

  test("OpenAIPrompt keeps each output when the input already uses a backup column name") {
    withServer { (url, requests) =>
      val prompt = weatherPrompt(url).setResponseIdCol("answer_1").setPreviousResponseIdCol("answer_1")
        .setToolResultsCol("tool_results")
      val needsTool = F.col("city") === "Seattle"
      val input = Seq("Seattle", "Boston").toDF("city")
        .withColumn("answer", F.when(!needsTool, F.lit("It is 24C in Boston.")))
        .withColumn("answer_1", F.when(needsTool, F.lit("resp_1")).otherwise(F.lit("resp_text")))
        .withColumn("tool_results", F.when(needsTool,
          F.array(F.struct(F.lit("call_a").as("call_id"), F.lit("20").as("output")))))
      def continued(df: DataFrame): Map[String, Row] = {
        val output = prompt.transform(df)
        val schema = prompt.transformSchema(df.schema)
        assert(output.columns.toSeq === schema.fieldNames.toSeq)
        assert(DataType.equalsStructurally(output.schema, schema, ignoreNullability = true))
        byCity(output)
      }
      def outputs(rows: Map[String, Row]): Map[String, Seq[String]] =
        rows.map { case (city, row) => city -> Seq(row.getAs[String]("answer"), row.getAs[String]("answer_1")) }
      val expected = Map(
        "Seattle" -> Seq("It is 20C in Seattle.", "resp_2"),
        "Boston" -> Seq("It is 24C in Boston.", "resp_text"))
      assert(outputs(continued(input)) === expected)
      // answer's backup then moves to <uid>_previous_answer_1, the backup name of the answer_1 column,
      // which has the same type, so a shared backup would restore the response id as the answer.
      val backup = s"${prompt.uid}_previous_answer"
      val rows = continued(input.withColumn(backup, F.lit("unrelated")))
      assert(outputs(rows) === expected)
      assert(rows("Boston").getAs[String](backup) === "unrelated")
      assert(requests.size() === 2)
      assert(requests.asScala.forall(_.parseJson.asJsObject.fields("previous_response_id") === JsString("resp_1")))
    }
  }

  test("OpenAIPrompt never returns reasoning content as the answer") {
    // Reasoning models behind OpenAI-compatible endpoints can return their raw reasoning text as content.
    val reasoning = """{"type":"reasoning","id":"rs_1","summary":[],""" +
      """"content":[{"type":"reasoning_text","text":"I should call get_weather."}]}"""
    val call = """{"type":"function_call","id":"fc_1","call_id":"call_a","name":"get_weather",""" +
      """"arguments":"{\"city\":\"Seattle\"}","status":"completed"}"""
    val filtered = """{"type":"message","id":"msg_1","role":"assistant","status":"content_filter","content":null}"""
    def response(id: String, incomplete: String, items: String*): String =
      s"""{"id":"$id","object":"response","created_at":"1","model":"gpt-oss","output":[${items.mkString(",")}],
         |"system_fingerprint":null,"usage":null,"incomplete_details":$incomplete}""".stripMargin
    withResponder { body =>
      if (body.contains("Seattle")) response("resp_call", "null", reasoning, call)
      else if (body.contains("Denver")) response("resp_cut", """{"reason":"max_output_tokens"}""", reasoning)
      else response("resp_filtered", "null", reasoning, filtered)
    } { (url, _) =>
      val prompt = weatherPrompt(url)
      val rows = byCity(prompt.transform(Seq("Seattle", "Denver").toDF("city")))
      assert(rows("Seattle").getAs[String]("answer") == null) //scalastyle:ignore null
      assert(rows("Seattle").getAs[Seq[Row]]("tool_calls").map(_.getAs[String]("call_id")) === Seq("call_a"))
      assert(rows("Seattle").getAs[Row](prompt.getErrorCol) == null) //scalastyle:ignore null
      assert(rows("Denver").getAs[String]("answer") == null) //scalastyle:ignore null
      assert(rows("Denver").getAs[Row](prompt.getErrorCol).getAs[String]("response") === "max_output_tokens")

      // Without tools the answer is still the last output item's text, as before tool calling was added.
      val plain = new OpenAIPrompt()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setApiType("responses")
        .setPromptTemplate("What is the weather in {city}?")
        .setOutputCol("answer")
        .setConcurrency(1)
      val boston = plain.transform(Seq("Boston").toDF("city")).collect().head
      assert(boston.getAs[String]("answer") == null) //scalastyle:ignore null
      assert(boston.getAs[Row](plain.getErrorCol).getAs[String]("response") === "content_filter")
    }
  }
}
