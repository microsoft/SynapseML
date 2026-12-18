// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.services.aifoundry.AIFoundryChatCompletion
import org.apache.http.util.EntityUtils
import org.apache.spark.sql.types.{ArrayType, DataType, StructType}
import org.apache.spark.sql.{Row, functions => F}
import spray.json._

class OpenAIChatCompletionToolsSuite extends TestBase {
  import spark.implicits._

  test("Foundry inherited column defaults use the same UID without leaking it into Python") {
    val first: OpenAIChatCompletion = new AIFoundryChatCompletion("foundry_one")
    val second: OpenAIChatCompletion = new AIFoundryChatCompletion("foundry_two")
    assert(first.getOutputCol === "foundry_one_output")
    assert(first.getErrorCol === "foundry_one_error")
    assert(first.generatedPythonClass === second.generatedPythonClass)
  }

  test("Chat Completions nests function tools and named tool choice on the wire") {
    val transformer = new OpenAIChatCompletion()
      .setMessagesCol("messages")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setToolChoiceFunction("get_weather")
      .setParallelToolCalls(false)
    val row = Seq(
      Seq(OpenAIMessage("user", "Weather in Seattle?"))
    ).toDF("messages").collect().head

    val payload = EntityUtils.toString(transformer.prepareEntity(row).get)
      .parseJson.asJsObject
    val tool = payload.fields("tools").asInstanceOf[JsArray].elements.head.asJsObject
    assert(tool.fields.keySet === Set("type", "function"))
    assert(tool.fields("type") === JsString("function"))
    assert(tool.fields("function").asJsObject.fields("name") === JsString("get_weather"))
    val choice = payload.fields("tool_choice").asJsObject
    assert(choice.fields("function").asJsObject.fields("name") === JsString("get_weather"))
    assert(payload.fields("parallel_tool_calls") === JsBoolean(false))
  }

  test("Chat Completions preserves assistant tool calls and tool result messages") {
    val messages = Seq(
      OpenAIChatMessage("user", content = Some("Weather in Seattle?")),
      OpenAIChatMessage(
        "assistant",
        tool_calls = Some(Seq(
          OpenAIChatToolCall(
            "call_a",
            OpenAIChatFunctionCall("get_weather", """{"city":"Seattle"}"""))
        ))),
      OpenAIChatMessage(
        "tool",
        content = Some("""{"tempC":20}"""),
        tool_call_id = Some("call_a"))
    )
    val row = Seq(messages).toDF("messages").collect().head
    val transformer = new OpenAIChatCompletion().setMessagesCol("messages")

    val payload = EntityUtils.toString(transformer.prepareEntity(row).get)
      .parseJson.asJsObject
    val encoded = payload.fields("messages").asInstanceOf[JsArray].elements
    assert(encoded.head.asJsObject.fields.keySet === Set("role", "content"))
    val assistant = encoded(1).asJsObject
    val call = assistant.fields("tool_calls").asInstanceOf[JsArray].elements.head.asJsObject
    assert(!assistant.fields.contains("content"))
    assert(call.fields("id") === JsString("call_a"))
    assert(call.fields("type") === JsString("function"))
    assert(call.fields("function").asJsObject.fields("arguments") ===
      JsString("""{"city":"Seattle"}"""))
    val tool = encoded(2).asJsObject
    assert(tool.fields("role") === JsString("tool"))
    assert(tool.fields("tool_call_id") === JsString("call_a"))
    assert(tool.fields("content") === JsString("""{"tempC":20}"""))
  }

  test("Chat tool calls project to the clean shared shape") {
    def calls(json: String): Row = Seq(1).toDF("id")
      .select(F.from_json(F.lit(json), OpenAIResponseSchemas.Chat).as("value"))
      .withColumn("tool_calls", OpenAIToolColumns.chatToolCalls("value"))
      .collect()
      .head
    val parsed = calls(ToolTestFixtures.ChatToolCallResponseJson)
    assert(parsed.getAs[Seq[Row]]("tool_calls") ===
      Seq(Row("call_a", "get_weather", """{"city":"Seattle"}""")))
    assert(calls(ToolTestFixtures.ChatFunctionAndCustomCallJson).getAs[Seq[Row]]("tool_calls") === Seq(
      Row("call_a", "get_weather", """{"city":"Seattle"}"""),
      Row("call_b", "run_sql", "SELECT 1")))
    assert(calls(ToolTestFixtures.ChatTextResponseJson).isNullAt(1))
    val transformer = new OpenAIChatCompletion()
    assert(!transformer.isContentFiltered(parsed.getAs[Row]("value")))
    assert(transformer.getFilterReason(parsed.getAs[Row]("value")) === "tool_calls")
  }

  test("Chat adds the tool calls column automatically whenever tools are set") {
    val transformer = new OpenAIChatCompletion()
      .setMessagesCol("messages")
      .setOutputCol("out")
      .setTools(ToolTestFixtures.WeatherToolJson)
    val inputSchema = Seq(
      Seq(OpenAIMessage("user", "Weather in Seattle?"))
    ).toDF("messages").schema

    val output = transformer.transformSchema(inputSchema)
    assert(DataType.equalsStructurally(output("out").dataType, OpenAIResponseSchemas.Chat, ignoreNullability = true))
    assert(transformer.getToolCallsCol === transformer.uid + "_toolCalls")
    assert(output(transformer.getToolCallsCol).dataType === OpenAIToolColumns.ToolCallStructType)
    assert(transformer.setToolCallsCol("calls").transformSchema(inputSchema)("calls").dataType ===
      OpenAIToolColumns.ToolCallStructType)
    val withoutTools = new OpenAIChatCompletion().setMessagesCol("messages").setOutputCol("out")
    assert(withoutTools.transformSchema(inputSchema).fieldNames.toSet ===
      Set("messages", "out", withoutTools.getErrorCol))
    val message = OpenAIResponseSchemas.Chat("choices").dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType]("message").dataType.asInstanceOf[StructType]
    assert(message.fieldNames.contains("tool_calls"))
  }

  test("Chat generated Python exposes the supported tool surface") {
    val transformer = new OpenAIChatCompletion()
    assert(!transformer.hasParam("maxToolCalls"))
    assert(!transformer.hasParam("toolResultsCol"))
    val generated = transformer.generatedPythonClass
    assert(generated.contains("def setTools("))
    assert(generated.contains("def setToolChoice("))
    assert(generated.contains("def addFunctionTool("))
    assert(generated.contains("def setToolCallsCol("))
    assert(generated.contains("""value = self._openai_tool_json(value, "tools")"""))
    Seq("def setMaxToolCalls(", "def toolCallsColumn(", "def replayItemsColumn(")
      .foreach(removed => assert(!generated.contains(removed), removed))
  }

  test("Chat toolCallsCol cannot overwrite a public column but replaces an input column in place") {
    val inputSchema = Seq(
      (Seq(OpenAIMessage("user", "Weather in Seattle?")), "existing")
    ).toDF("messages", "calls").schema
    def chat: OpenAIChatCompletion = new OpenAIChatCompletion()
      .setMessagesCol("messages")
      .setOutputCol("out")
      .setTools(ToolTestFixtures.WeatherToolJson)
    val error = intercept[IllegalArgumentException] {
      chat.setToolCallsCol("out").transformSchema(inputSchema)
    }
    assert(error.getMessage.contains("toolCallsCol 'out'"))
    val replacing = chat.setToolCallsCol("calls")
    val replaced = replacing.transformSchema(inputSchema)
    assert(replaced.fieldNames.toSeq === Seq("messages", "calls", replacing.getErrorCol, "out"))
    assert(replaced("calls").dataType === OpenAIToolColumns.ToolCallStructType)
  }
}
