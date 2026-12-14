// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.spark.sql.{DataFrame, Row, functions => F}
import org.apache.spark.sql.types.DataType
import spray.json._

import java.net.{InetSocketAddress, ServerSocket}
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.JavaConverters._
import scala.io.Source

class OpenAIChatCompletionToolsIntegrationSuite extends TestBase {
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

  private def withServer(test: (String, ConcurrentLinkedQueue[String]) => Unit): Unit =
    withResponder(_ => ToolTestFixtures.ChatToolCallResponseJson)(test)

  private def withResponder(response: String => String)
                           (test: (String, ConcurrentLinkedQueue[String]) => Unit): Unit = {
    val port = freePort()
    val requests = new ConcurrentLinkedQueue[String]()
    val server = HttpServer.create(new InetSocketAddress("localhost", port), 10)
    server.createContext("/v1/chat/completions", (exchange: HttpExchange) => {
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

  test("Chat executor sends valid row tools and isolates malformed rows") {
    withServer { (url, requests) =>
      val transformer = new OpenAIChatCompletion()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setMessagesCol("messages")
        .setToolsCol("row_tools")
        .setToolChoice("auto")
        .setToolCallsCol("tool_calls")
        .setOutputCol("out")
        .setConcurrency(1)
      val df = Seq(
        (1, Seq(OpenAIMessage("user", "valid request")), ToolTestFixtures.WeatherToolJson),
        (2, Seq(OpenAIMessage("user", "invalid request")), "[{")
      ).toDF("id", "messages", "row_tools")

      val rows = transformer.transform(df).orderBy("id").collect()
      val call = rows.head.getAs[Seq[Row]]("tool_calls").head
      assert(call.getAs[String]("call_id") === "call_a")
      assert(call.getAs[String]("name") === "get_weather")
      assert(rows.head.getAs[Row](transformer.getErrorCol) == null) //scalastyle:ignore null
      assert(rows(1).getAs[Row]("out") == null) //scalastyle:ignore null
      assert(rows(1).getAs[Row](transformer.getErrorCol).getAs[String]("response")
        .contains("tools must be a JSON array"))

      val bodies = requests.iterator().asScala.toSeq
      assert(bodies.nonEmpty)
      assert(bodies.forall(_.contains("valid request")))
      assert(!bodies.exists(_.contains("invalid request")))
      val payload = bodies.head.parseJson.asJsObject
      val tool = payload.fields("tools").asInstanceOf[JsArray].elements.head.asJsObject
      assert(tool.fields("function").asJsObject.fields("name") === JsString("get_weather"))
    }
  }

  private def chatResponse(body: String): String =
    if (body.contains("\"tool_call_id\"")) {
      ToolTestFixtures.ChatTextResponseJson.replace("It is 24C in Boston.", "It is 20C in Seattle.")
    } else if (body.contains("Boston")) {
      ToolTestFixtures.ChatTextResponseJson
    } else {
      ToolTestFixtures.ChatFunctionAndCustomCallJson
    }

  private def byCity(df: DataFrame): Map[String, Row] =
    df.collect().map(row => row.getAs[String]("city") -> row).toMap

  test("OpenAIPrompt completes the Chat tool round trip in one stage") {
    withResponder(chatResponse) { (url, requests) =>
      val customTool = Map("type" -> "custom", "custom" -> Map("name" -> "run_sql"))
      val prompt = new OpenAIPrompt()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setPromptTemplate("What is the weather in {city}?")
        .setSystemPrompt("Be brief.")
        .setTools(Seq(ToolTestFixtures.WeatherToolMap, customTool))
        .setToolCallsCol("tool_calls")
        .setOutputCol("answer")
        .setConcurrency(1)
      val cities = Seq("Seattle", "Boston").toDF("city")
      val asked = prompt.transform(cities).cache()
      assert(asked.schema.fieldNames.toSeq === Seq("city", "answer", "tool_calls", prompt.getErrorCol))
      val first = byCity(asked)
      assert(first("Seattle").getAs[String]("answer") == null) //scalastyle:ignore null
      assert(first("Seattle").getAs[Seq[Row]]("tool_calls") === Seq(
        Row("call_a", "get_weather", """{"city":"Seattle"}"""), Row("call_b", "run_sql", "SELECT 1")))
      assert(first("Seattle").getAs[Row](prompt.getErrorCol) == null) //scalastyle:ignore null
      assert(first("Boston").getAs[String]("answer") === "It is 24C in Boston.")
      assert(first("Boston").isNullAt(first("Boston").fieldIndex("tool_calls")))
      assert(requests.size() === 2)
      val firstTools = requests.asScala.head.parseJson.asJsObject.fields("tools").asInstanceOf[JsArray].elements
      assert(firstTools.map(_.asJsObject.fields("type")) === Seq(JsString("function"), JsString("custom")))
      assert(firstTools.head.asJsObject.fields.contains("function"))

      // Extra fields on each result, such as name and arguments, are ignored.
      val results = asked.withColumn("tool_results", F.transform(F.col("tool_calls"),
        call => call.withField("output", F.when(call.getField("name") === "run_sql", F.lit(1))
          .otherwise(F.lit(20)))))
      val answered = byCity(prompt.setToolResultsCol("tool_results").transform(results))
      assert(answered("Seattle").getAs[String]("answer") === "It is 20C in Seattle.")
      assert(answered("Seattle").isNullAt(answered("Seattle").fieldIndex("tool_calls")))
      assert(answered("Seattle").getAs[Row](prompt.getErrorCol) == null) //scalastyle:ignore null
      assert(answered("Boston").getAs[String]("answer") === "It is 24C in Boston.")
      assert(requests.size() === 3)

      val messages = requests.asScala.last.parseJson.asJsObject.fields("messages").asInstanceOf[JsArray]
        .elements.map(_.asJsObject)
      assert(messages.map(_.fields("role")) === Seq("system", "user", "assistant", "tool", "tool").map(JsString(_)))
      assert(messages(1).fields("content") === JsString("What is the weather in Seattle?"))
      val assistant = messages(2)
      assert(!assistant.fields.contains("content"))
      assert(assistant.fields("tool_calls") === JsArray(
        JsObject("id" -> JsString("call_a"), "type" -> JsString("function"), "function" -> JsObject(
          "name" -> JsString("get_weather"), "arguments" -> JsString("""{"city":"Seattle"}"""))),
        JsObject("id" -> JsString("call_b"), "type" -> JsString("custom"), "custom" -> JsObject(
          "name" -> JsString("run_sql"), "input" -> JsString("SELECT 1")))))
      assert(messages.drop(3).map(message => (message.fields("tool_call_id"), message.fields("content"))) ===
        Seq(JsString("call_a") -> JsString("20"), JsString("call_b") -> JsString("1")))
      asked.unpersist()
    }
  }

  test("a continuation pass resolves existing output columns case-insensitively") {
    withResponder(chatResponse) { (url, requests) =>
      val prompt = new OpenAIPrompt()
        .setUrl(url)
        .setDeploymentName("gpt-5.1")
        .setSubscriptionKey("local-stub-key")
        .setPromptTemplate("What is the weather in {city}?")
        .setTools(ToolTestFixtures.WeatherToolJson)
        .setToolCallsCol("tool_calls")
        .setOutputCol("answer")
        .setToolResultsCol("tool_results")
        .setConcurrency(1)
      val needsTool = F.col("city") === "Seattle"
      val call = F.struct(F.lit("call_a").as("call_id"), F.lit("get_weather").as("name"), F.lit("{}").as("arguments"))
      val input = Seq("Seattle", "Boston").toDF("city")
        .withColumn("Answer", F.when(!needsTool, F.lit("It is 24C in Boston.")))
        .withColumn("TOOL_CALLS", F.when(needsTool, F.array(call)))
        .withColumn("tool_results", F.when(needsTool,
          F.array(F.struct(F.lit("call_a").as("call_id"), F.lit("20").as("output")))))
      val output = prompt.transform(input)
      assert(DataType.equalsStructurally(output.schema, prompt.transformSchema(input.schema), ignoreNullability = true))
      assert(output.schema.fieldNames.toSeq === Seq("city", "answer", "tool_calls", "tool_results", prompt.getErrorCol))
      val rows = byCity(output)
      assert(rows("Seattle").getAs[String]("answer") === "It is 20C in Seattle.")
      assert(rows("Boston").getAs[String]("answer") === "It is 24C in Boston.")
      assert(requests.size() === 1)
    }
  }

  private def continuationPrompt(url: String, toolCallsCol: String): OpenAIPrompt = new OpenAIPrompt()
    .setUrl(url)
    .setDeploymentName("gpt-5.1")
    .setSubscriptionKey("local-stub-key")
    .setPromptTemplate("What is the weather in {city}?")
    .setTools(ToolTestFixtures.WeatherToolJson)
    .setToolCallsCol(toolCallsCol)
    .setOutputCol("answer")
    .setToolResultsCol("tool_results")
    .setConcurrency(1)

  /** Seattle answers its tool call; Boston has no tool results, so it sends no request. */
  private def continuationInput(toolCallsCol: String): DataFrame = {
    val needsTool = F.col("city") === "Seattle"
    val call = F.struct(F.lit("call_a").as("call_id"), F.lit("get_weather").as("name"), F.lit("{}").as("arguments"))
    Seq("Seattle", "Boston").toDF("city")
      .withColumn("answer", F.when(!needsTool, F.lit("It is 24C in Boston.")))
      .withColumn(toolCallsCol, F.when(needsTool, F.array(call)))
      .withColumn("tool_results", F.when(needsTool,
        F.array(F.struct(F.lit("call_a").as("call_id"), F.lit("20").as("output")))))
  }

  /** Runs a continuation pass, checks its schema against transformSchema and returns its rows by city. */
  private def continued(prompt: OpenAIPrompt, input: DataFrame): Map[String, Row] = {
    val output = prompt.transform(input)
    val schema = prompt.transformSchema(input.schema)
    assert(output.columns.toSeq === schema.fieldNames.toSeq)
    assert(DataType.equalsStructurally(output.schema, schema, ignoreNullability = true))
    byCity(output)
  }

  private def answers(rows: Map[String, Row]): Map[String, String] =
    rows.map { case (city, row) => city -> row.getAs[String]("answer") }

  private val continuedAnswers = Map("Seattle" -> "It is 20C in Seattle.", "Boston" -> "It is 24C in Boston.")

  test("a continuation pass keeps each output when the input already uses a backup column name") {
    withResponder(chatResponse) { (url, requests) =>
      val prompt = continuationPrompt(url, "answer_1")
      val input = continuationInput("answer_1")
      assert(answers(continued(prompt, input)) === continuedAnswers)
      // answer's backup then moves to <uid>_previous_answer_1, the backup name of the answer_1 column.
      val backup = s"${prompt.uid}_previous_answer"
      val rows = continued(prompt, input.withColumn(backup, F.lit("unrelated")))
      assert(answers(rows) === continuedAnswers)
      assert(rows("Boston").isNullAt(rows("Boston").fieldIndex("answer_1")))
      assert(rows("Boston").getAs[String](backup) === "unrelated")
      assert(requests.size() === 2)
    }
  }

  // The messages column is written after the pass names its flag and backup columns.
  Seq("hasToolResults", "previous_answer").foreach { internal =>
    test(s"a continuation pass works when messagesCol has the name of its <uid>_$internal column") {
      withResponder(chatResponse) { (url, requests) =>
        val prompt = continuationPrompt(url, "tool_calls")
        val rows = continued(prompt.setMessagesCol(s"${prompt.uid}_$internal"), continuationInput("tool_calls"))
        assert(answers(rows) === continuedAnswers)
        assert(requests.size() === 1)
      }
    }
  }
}
