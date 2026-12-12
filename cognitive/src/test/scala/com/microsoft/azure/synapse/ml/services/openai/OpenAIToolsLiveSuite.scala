// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.base.Flaky
import org.apache.spark.sql.{Row, functions => F}
import org.scalactic.source.Position
import org.scalatest.Tag
import spray.json.{JsonParser => SprayJsonParser}

import scala.util.Try

/** Credential-gated smoke tests. Offline suites must never mix in OpenAIAPIKey. */
class OpenAIToolsLiveSuite extends Flaky with OpenAIAPIKey {
  import spark.implicits._

  private def toolsDeployment: String =
    sys.env.getOrElse("OPENAI_DEPLOYMENT_TOOLS", deploymentName)

  private lazy val hasCredentials: Boolean = Try(openAIAPIKey).toOption.exists(_.trim.nonEmpty)

  override def test(testName: String, testTags: Tag*)(testFun: => Any)(implicit pos: Position): Unit =
    super.test(testName, testTags: _*) {
      assume(hasCredentials, "OpenAI tool-calling live tests require OPENAI_API_KEY_3 or Key Vault access")
      testFun
    }

  private def weatherPrompt(apiType: String): OpenAIPrompt = {
    val prompt = new OpenAIPrompt()
      .setSubscriptionKey(openAIAPIKey)
      .setCustomServiceName(openAIServiceName)
      .setDeploymentName(toolsDeployment)
      .setApiType(apiType)
      .setPromptTemplate("{note} What is the weather in {city}? Call get_weather unless the note answers it.")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setParallelToolCalls(false)
      .setToolCallsCol("tool_calls")
      .setOutputCol("answer")
    // Reasoning deployments accept Chat Completions function tools only with reasoning_effort=none.
    if (apiType == "responses") prompt.setResponseIdCol("response_id") else prompt.setReasoningEffort("none")
  }

  private def roundTripInOneStage(apiType: String): Unit = {
    val prompt = weatherPrompt(apiType)
    val cities = Seq(("Seattle", ""), ("Boston", "Note: it is 24 C and sunny in Boston right now."))
      .toDF("city", "note")
    val asked = prompt.transform(cities).cache()
    val first = asked.collect().map(row => row.getAs[String]("city") -> row).toMap
    first.values.foreach(row => assert(row.getAs[Row](prompt.getErrorCol) == null, row)) //scalastyle:ignore null
    val seattleCalls = first("Seattle").getAs[scala.collection.Seq[Row]]("tool_calls")
    assert(seattleCalls.map(_.getAs[String]("name")).contains("get_weather"), first("Seattle"))
    assert(SprayJsonParser(seattleCalls.head.getAs[String]("arguments")).asJsObject.fields.contains("city"))

    val results = asked.withColumn("tool_results", F.transform(F.col("tool_calls"), call => F.struct(
      call.getField("call_id").as("call_id"),
      F.struct(F.lit(20).as("temperatureC"), F.lit("sunny").as("conditions")).as("output"))))
    if (apiType == "responses") prompt.setPreviousResponseIdCol("response_id")
    val answered = prompt.setToolResultsCol("tool_results").transform(results).collect()
    answered.foreach { row =>
      assert(row.getAs[Row](prompt.getErrorCol) == null, row) //scalastyle:ignore null
      assert(Option(row.getAs[String]("answer")).exists(_.nonEmpty), row)
    }
    assert(answered.find(_.getAs[String]("city") == "Seattle").get.getAs[String]("answer").contains("20"))
    asked.unpersist()
  }

  test("OpenAIPrompt completes a real Responses tool round trip in one stage") {
    roundTripInOneStage("responses")
  }

  test("OpenAIPrompt completes a real Chat Completions tool round trip in one stage") {
    roundTripInOneStage("chat_completions")
  }

  test("OpenAIResponses continues a stored response with tool results") {
    val turn1 = new OpenAIResponses()
      .setSubscriptionKey(openAIAPIKey)
      .setCustomServiceName(openAIServiceName)
      .setDeploymentName(toolsDeployment)
      .setMessagesCol("messages")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setToolChoice("required")
      .setStore(true)
      .setOutputCol("response")

    val asked = turn1.transform(Seq(
      Seq(OpenAIMessage("user", "What is the weather in Seattle?"))
    ).toDF("messages")).cache()
    val call = asked.collect().head.getAs[Seq[Row]](turn1.getToolCallsCol).head
    assert(call.getAs[String]("name") === "get_weather")

    val results = asked.select(
      F.col("response.id").as("response_id"),
      F.transform(F.col(turn1.getToolCallsCol), call => F.struct(
        call.getField("call_id").as("call_id"),
        F.lit("""{"tempC":20}""").as("output"),
        F.lit("completed").as("status"))).as("tool_results"))
    val turn2 = new OpenAIResponses()
      .setSubscriptionKey(openAIAPIKey)
      .setCustomServiceName(openAIServiceName)
      .setDeploymentName(toolsDeployment)
      .setToolResultsCol("tool_results")
      .setPreviousResponseIdCol("response_id")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setOutputCol("response2")
    val answer = turn2.transform(results)
      .select(turn2.getOutputMessageText("response2").as("text"))
      .collect().head.getString(0)
    assert(answer.contains("20"))
    asked.unpersist()
  }

  test("OpenAIChatCompletion continues a conversation that carries tool calls and results") {
    val systemMessage = OpenAIChatMessage(
      "system",
      content = Some("Treat tool results as authoritative and report their exact values."))
    val userMessage = OpenAIChatMessage(
      "user",
      content = Some("What is the weather in Seattle?"))
    val turn1 = new OpenAIChatCompletion()
      .setSubscriptionKey(openAIAPIKey)
      .setCustomServiceName(openAIServiceName)
      .setDeploymentName(toolsDeployment)
      .setMessagesCol("messages")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setToolChoiceFunction("get_weather")
      .setMaxCompletionTokens(500)
      .setReasoningEffort("none")
      .setOutputCol("response")

    val first = turn1.transform(Seq(Seq(systemMessage, userMessage)).toDF("messages")).collect().head
    assert(first.getAs[Row](turn1.getErrorCol) == null) //scalastyle:ignore null
    val call = first.getAs[Seq[Row]](turn1.getToolCallsCol).head
    val callId = call.getAs[String]("call_id")
    val name = call.getAs[String]("name")
    val arguments = call.getAs[String]("arguments")
    assert(name === "get_weather")

    val continuation = Seq(
      systemMessage,
      userMessage,
      OpenAIChatMessage(
        "assistant",
        tool_calls = Some(Seq(OpenAIChatToolCall(callId, OpenAIChatFunctionCall(name, arguments))))),
      OpenAIChatMessage(
        "tool",
        content = Some("""{"city":"Seattle","temperatureC":20,"conditions":"sunny"}"""),
        tool_call_id = Some(callId))
    )
    val turn2 = new OpenAIChatCompletion()
      .setSubscriptionKey(openAIAPIKey)
      .setCustomServiceName(openAIServiceName)
      .setDeploymentName(toolsDeployment)
      .setMessagesCol("messages")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setToolChoice("none")
      .setMaxCompletionTokens(500)
      .setReasoningEffort("none")
      .setOutputCol("response2")
    val completed = turn2.transform(Seq(continuation).toDF("messages"))
      .select(
        turn2.getOutputMessageText("response2").as("text"),
        F.col(turn2.getErrorCol).as("error"))
      .collect().head
    assert(completed.getAs[Row]("error") == null) //scalastyle:ignore null
    assert(completed.getAs[String]("text").contains("20"))
  }
}
