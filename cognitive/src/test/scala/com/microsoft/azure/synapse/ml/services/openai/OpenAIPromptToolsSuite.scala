// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.io.http.ErrorUtils
import com.microsoft.azure.synapse.ml.services.ai.AIPrompt
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.{Encoders, Row}
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.types.{ArrayType, DataType, IntegerType, StringType, StructField, StructType}

class OpenAIPromptToolsSuite extends TestBase {
  private val inputSchema = StructType(Seq(StructField("city", StringType)))

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // OpenAIPrompt resolves schemas through the active SparkSession, so start it before any test runs.
    require(!spark.sparkContext.isStopped)
  }

  private def configuredPrompt: OpenAIPrompt = new OpenAIPrompt()
    .setApiType("responses")
    .setPromptTemplate("Weather in {city}?")
    .setDeploymentName("gpt-5.1")
    .setTools(ToolTestFixtures.WeatherToolJson)
    .setToolChoice("auto")
    .setParallelToolCalls(true)
    .setMaxToolCalls(4)

  /** The schema after a first pass with tool calls, answer and response id columns. */
  private val firstPassSchema = StructType(Seq(
    StructField("city", StringType),
    StructField("answer", StringType),
    StructField("tool_calls", OpenAIToolColumns.ToolCallStructType),
    StructField("response_id", StringType),
    StructField("error", ErrorUtils.ErrorSchema)))

  private def resultsType(output: DataType): ArrayType = ArrayType(StructType(Seq(
    StructField("call_id", StringType), StructField("output", output), StructField("name", StringType))))

  private def continuation(apiType: String, previousId: Boolean = true): OpenAIPrompt = {
    val prompt = new OpenAIPrompt()
      .setApiType(apiType)
      .setPromptTemplate("Weather in {city}?")
      .setDeploymentName("gpt-5.1")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setOutputCol("answer")
      .setToolCallsCol("tool_calls")
      .setErrorCol("error")
      .setToolResultsCol("tool_results")
    if (apiType != "responses") prompt
    else if (previousId) prompt.setResponseIdCol("response_id").setPreviousResponseIdCol("response_id")
    else prompt.setResponseIdCol("response_id")
  }

  private val callSchema = OpenAIToolColumns.ToolCallStructType.elementType.asInstanceOf[StructType]

  private def call(id: String, name: String, arguments: String): Row =
    new GenericRowWithSchema(Array[Any](id, name, arguments), callSchema)

  private def promptMessage(role: String, text: String): Row = new GenericRowWithSchema(
    Array[Any](role, Seq(Map("type" -> "text", "text" -> text)), null), //scalastyle:ignore null
    Encoders.product[OpenAICompositeMessage].schema)

  test("Prompt forwards tool params and output columns to Responses by name") {
    val prompt = configuredPrompt.setToolCallsCol("tool_calls").setToolResultsCol("tool_results")
    val child = prompt.getOpenAIChatService.asInstanceOf[OpenAIResponses]
    assert(child.getTools === prompt.getTools)
    assert(child.getToolChoice === "auto")
    assert(child.getParallelToolCalls)
    assert(child.getMaxToolCalls === 4)
    assert(child.getToolCallsCol === "tool_calls")
    assert(child.getToolResultsCol === "tool_results")
    assert(child.getStore)

    val columns = new OpenAIPrompt()
      .setApiType("responses")
      .setToolsCol("tools_json")
      .setToolChoiceCol("choice_json")
      .setParallelToolCallsCol("parallel")
      .setMaxToolCallsCol("max_calls")
      .getOpenAIChatService.asInstanceOf[OpenAIResponses]
    assert(columns.getToolsCol === "tools_json")
    assert(columns.getToolChoiceCol === "choice_json")
    assert(columns.getParallelToolCallsCol === "parallel")
    assert(columns.getMaxToolCallsCol === "max_calls")
  }

  test("Prompt forwards tools to Chat Completions") {
    val prompt = new OpenAIPrompt()
      .setPromptTemplate("Weather in {city}?")
      .setDeploymentName("gpt-5.1")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setToolChoiceFunction("get_weather")
      .setParallelToolCalls(false)
      .setToolCallsCol("tool_calls")
      .setOutputCol("answer")
    val child = prompt.getOpenAIChatService.asInstanceOf[OpenAIChatCompletion]
    assert(OpenAIToolUtils.parseTools(child.getTools) ===
      OpenAIToolUtils.parseTools(prompt.getTools))
    assert(!child.getParallelToolCalls)
    assert(child.getToolCallsCol === "tool_calls")
    assert(prompt.transformSchema(inputSchema).fieldNames.toSeq ===
      Seq("city", "answer", "tool_calls", prompt.getErrorCol))
  }

  test("Prompt adds the tool calls column automatically whenever tools are set") {
    val prompt = configuredPrompt.setOutputCol("answer").setResponseIdCol("response_id")
    val schema = prompt.transformSchema(inputSchema)
    assert(prompt.getToolCallsCol === prompt.uid + "_toolCalls")
    assert(schema.fieldNames.toSeq ===
      Seq("city", "answer", prompt.getToolCallsCol, "response_id", prompt.getErrorCol))
    assert(schema(prompt.getToolCallsCol).dataType === OpenAIToolColumns.ToolCallStructType)
    assert(schema("answer").dataType === StringType)

    val rowTools = new OpenAIPrompt().setApiType("chat_completions").setPromptTemplate("{city}")
      .setDeploymentName("gpt-5.1").setToolsCol("tools_json").setToolCallsCol("calls")
    assert(rowTools.transformSchema(inputSchema.add("tools_json", StringType)).fieldNames.contains("calls"))

    val withoutTools = new OpenAIPrompt().setApiType("responses").setPromptTemplate("{city}")
      .setDeploymentName("gpt-5.1").setOutputCol("answer").setToolCallsCol("calls")
    assert(withoutTools.transformSchema(inputSchema).fieldNames.toSeq ===
      Seq("city", "answer", withoutTools.getErrorCol))
  }

  test("Prompt stores Responses tool turns by default so they can be continued") {
    assert(configuredPrompt.getOpenAIChatService.asInstanceOf[OpenAIResponses].getStore)
    assert(!configuredPrompt.setStore(false).getOpenAIChatService.asInstanceOf[OpenAIResponses].getStore)
    val withoutTools = new OpenAIPrompt().setApiType("responses").setPromptTemplate("{city}")
      .setDeploymentName("gpt-5.1")
    assert(!withoutTools.getOpenAIChatService.asInstanceOf[OpenAIResponses].getStore)
    assert(!withoutTools.transformSchema(inputSchema).fieldNames.contains(withoutTools.getResponseIdCol))
    val chat = new OpenAIPrompt().setPromptTemplate("{city}").setDeploymentName("gpt-5.1")
      .setTools(ToolTestFixtures.WeatherToolJson)
    assert(!chat.transformSchema(inputSchema).fieldNames.contains(chat.getResponseIdCol))
  }

  test("maxToolCalls requires the Responses API") {
    val prompt = new OpenAIPrompt().setPromptTemplate("{city}").setMaxToolCalls(2)
    val error = intercept[IllegalArgumentException] {
      prompt.transformSchema(inputSchema)
    }
    assert(error.getMessage.contains("maxToolCalls requires apiType='responses'"))
  }

  test("Prompt rejects tool calling on AI Foundry chat endpoints") {
    val prompt = new OpenAIPrompt()
      .setAIFoundryCustomServiceName("foundry-project")
      .setModel("gpt-5.1")
      .setPromptTemplate("{city}")
      .setTools(ToolTestFixtures.WeatherToolJson)
    val error = intercept[IllegalArgumentException] {
      prompt.transformSchema(inputSchema)
    }
    assert(error.getMessage.contains("AI Foundry chat endpoints"))
  }

  test("a continuation pass updates existing output columns in place") {
    Seq("responses", "chat_completions").foreach { apiType =>
      val input = firstPassSchema.add("tool_results", resultsType(StringType))
      val schema = continuation(apiType).transformSchema(input)
      assert(schema.fieldNames.toSeq === Seq("city", "answer", "tool_calls", "response_id", "tool_results", "error"),
        apiType)
      assert(schema("tool_calls").dataType === OpenAIToolColumns.ToolCallStructType, apiType)
      assert(schema("answer").dataType === StringType, apiType)
    }
  }

  test("tool results accept any output type, optional status and extra fields") {
    Seq(StringType, IntegerType, new StructType().add("temperatureC", IntegerType)).foreach { output =>
      Seq("responses", "chat_completions").foreach { apiType =>
        continuation(apiType).transformSchema(firstPassSchema.add("tool_results", resultsType(output)))
      }
    }
  }

  test("continuation passes validate their setup before sending requests") {
    def rejects(prompt: OpenAIPrompt, schema: StructType, message: String): Unit = {
      val error = intercept[IllegalArgumentException](prompt.transformSchema(schema))
      assert(error.getMessage.contains(message), error.getMessage)
    }
    val input = firstPassSchema.add("tool_results", resultsType(StringType))
    rejects(continuation("responses").clearTools(), input, "toolResultsCol needs the tools from the first pass")
    rejects(continuation("chat_completions").clearTools(), input, "toolResultsCol needs the tools")
    rejects(continuation("responses", previousId = false), input, "set previousResponseIdCol")
    rejects(continuation("responses").setStore(false), input, "do not set store=False")
    rejects(continuation("chat_completions"), StructType(input.filterNot(_.name == "tool_calls")),
      "rebuilds the conversation from toolCallsCol 'tool_calls'")
    rejects(continuation("responses"), StructType(input.filterNot(_.name == "tool_results")),
      "Column 'tool_results' was not found")
    rejects(continuation("responses"), firstPassSchema.add("tool_results", StringType),
      "toolResultsCol must be an array of structs with call_id and output")
    rejects(continuation("responses"), firstPassSchema.add("tool_results", ArrayType(StructType(Seq(
      StructField("id", StringType), StructField("output", StringType))))), "with call_id and output")
    rejects(continuation("responses").setToolResultsCol("answer"), input, "toolResultsCol 'answer'")
    rejects(continuation("responses").setToolCallsCol("answer"), input, "toolCallsCol 'answer'")
    val stringCalls = StructType(input.map(field =>
      if (field.name == "tool_calls") StructField("tool_calls", StringType) else field))
    rejects(continuation("chat_completions"), stringCalls,
      "toolCallsCol must be an array of structs with string call_id, name and arguments fields")
  }

  test("tool columns must not collide with the response id or usage columns") {
    def rejects(prompt: OpenAIPrompt, message: String): Unit = {
      val error = intercept[IllegalArgumentException](prompt.transformSchema(inputSchema))
      assert(error.getMessage.contains(message), error.getMessage)
    }
    rejects(configuredPrompt.setResponseIdCol("calls").setToolCallsCol("calls"),
      "toolCallsCol 'calls' must be different from responseIdCol 'calls'")
    rejects(configuredPrompt.setUsageCol("calls").setToolCallsCol("calls"),
      "toolCallsCol 'calls' must be different from usageCol 'calls'")
    rejects(configuredPrompt.setToolResultsCol("response_id").setResponseIdCol("response_id")
      .setPreviousResponseIdCol("response_id"), "toolResultsCol 'response_id' must be different from responseIdCol")
    // Without tools these columns keep their existing, unchecked behavior.
    new OpenAIPrompt().setApiType("responses").setPromptTemplate("{city}").setDeploymentName("gpt-5.1")
      .setStore(true).setResponseIdCol("shared").setToolCallsCol("shared").transformSchema(inputSchema)
  }

  test("Prompt tool params survive save and load") {
    val prompt = configuredPrompt
      .setToolCallsCol("tool_calls")
      .setToolResultsCol("tool_results")
    val path = tmpDir.resolve("prompt-tools").toString
    prompt.write.overwrite().save(path)
    val loaded = OpenAIPrompt.load(path)
    assert(loaded.getApiType === "responses")
    assert(OpenAIToolUtils.parseTools(loaded.getTools) ===
      OpenAIToolUtils.parseTools(prompt.getTools))
    assert(loaded.getMaxToolCalls === 4)
    assert(loaded.getToolCallsCol === "tool_calls")
    assert(loaded.getToolResultsCol === "tool_results")
  }

  test("Prompt generated Python exposes the tool setters without column helpers") {
    val generated = new OpenAIPrompt().generatedPythonClass
    Seq(
      "def setTools(",
      "def setToolsCol(",
      "def setToolChoice(",
      "def setMaxToolCalls(",
      "def setToolCallsCol(",
      "def setToolResultsCol(",
      "def getToolsAsList("
    ).foreach(method => assert(generated.contains(method), method))
    Seq("def setResponseStructCol(", "def _resolveToolResponseStructCol(", "def toolCallsColumn(",
      "def replayItemsColumn(").foreach(removed => assert(!generated.contains(removed), removed))
    assert(generated.contains("""value = self._openai_tool_json(value, "tools")"""))
  }

  test("AIPrompt rejects inherited OpenAIPrompt tool settings") {
    val prompt = new AIPrompt().setApiType("responses").setUrl("http://localhost:1/v1")
      .setModel("model").setInputCol("city")
    val settings: Seq[(String, AIPrompt => AIPrompt)] = Seq(
      "tools" -> (_.setTools(ToolTestFixtures.WeatherToolJson)),
      "toolChoice" -> (_.setToolChoice("auto")),
      "parallelToolCalls" -> (_.setParallelToolCalls(false)),
      "maxToolCalls" -> (_.setMaxToolCalls(2)),
      "toolCallsCol" -> (_.setToolCallsCol("calls")),
      "toolResultsCol" -> (_.setToolResultsCol("results")))
    settings.foreach { case (name, configure) =>
      val error = intercept[IllegalArgumentException] {
        configure(prompt.copy(ParamMap.empty)).transformSchema(inputSchema)
      }
      assert(error.getMessage.contains(s"$name is not supported by AIPrompt"), error.getMessage)
    }
  }

  test("Chat continuation rebuilds the conversation from the prompt, tool calls and results") {
    val user = promptMessage("user", "Weather in Seattle?")
    val system = promptMessage("system", "Be brief.")
    val calls = Seq(call("call_a", "get_weather", """{"city":"Seattle"}"""), call("call_b", "run_sql", "SELECT 1"))
    val results = Seq(ToolTestFixtures.toolResult("call_b", "1"), ToolTestFixtures.toolResult("call_a", "20"))
    val tools = """[{"type":"function","name":"get_weather","parameters":{"type":"object"}},
                  |{"type":"custom","custom":{"name":"run_sql"}}]""".stripMargin
    val rebuilt = OpenAIPromptTools.chatTurnMessages(Seq(system, user), calls, results, tools)
    assert(rebuilt.map(_.role) === Seq("system", "user", "assistant", "tool", "tool"))
    val assistant = rebuilt(2)
    assert(assistant.content == null) //scalastyle:ignore null
    val rebuiltCalls = assistant.tool_calls.get
    assert(rebuiltCalls.map(call => (call.id, call.`type`)) === Seq(("call_a", "function"), ("call_b", "custom")))
    assert(rebuiltCalls.head.function.get.arguments === """{"city":"Seattle"}""")
    assert(rebuiltCalls(1).custom.get === OpenAIChatCustomCall("run_sql", "SELECT 1"))
    assert(rebuilt.drop(3).map(message => (message.tool_call_id.get, message.content.head("text"))) ===
      Seq(("call_a", "20"), ("call_b", "1")))

    def rowError(calls: Seq[Row], results: Seq[Row]): String =
      OpenAIPromptTools.chatTurn(Seq(user), calls, results, tools)._2
    assert(rowError(Seq.empty, results).contains("toolCallsCol has no tool calls"))
    assert(rowError(calls.take(1), results).contains("unknown: call_b"))
    assert(rowError(calls, results.take(1)).contains("missing: call_a"))
    assert(rowError(Seq(call(" ", "get_weather", "{}")), results).contains("without a call_id"))
    assert(OpenAIPromptTools.chatTurn(null, calls, results, tools) === ((null, null))) //scalastyle:ignore null
  }

  test("Chat continuation accepts the mutable collections Spark 4.1 Rows can carry") {
    val mutableContent = scala.collection.mutable.ArraySeq[scala.collection.Map[String, String]](
      scala.collection.mutable.Map("type" -> "text", "text" -> "Weather in Seattle?"))
    val user = new GenericRowWithSchema(Array[Any]("user", mutableContent, null), //scalastyle:ignore null
      Encoders.product[OpenAICompositeMessage].schema)
    val calls = Seq(call("call_a", "get_weather", """{"city":"Seattle"}"""))
    val results = Seq(ToolTestFixtures.toolResult("call_a", "20"))
    val tools = """[{"type":"function","name":"get_weather","parameters":{"type":"object"}}]"""
    val rebuilt = OpenAIPromptTools.chatTurnMessages(Seq(user), calls, results, tools)
    assert(rebuilt.map(_.role) === Seq("user", "assistant", "tool"))
    assert(rebuilt.head.content === Seq(Map("type" -> "text", "text" -> "Weather in Seattle?")))
  }
}
