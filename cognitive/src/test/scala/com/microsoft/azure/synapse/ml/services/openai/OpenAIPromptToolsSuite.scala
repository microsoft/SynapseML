// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.services.ai.AIPrompt
import org.apache.spark.sql.types.{DataType, StringType, StructField, StructType}

class OpenAIPromptToolsSuite extends TestBase {
  import spark.implicits._

  private val inputSchema = StructType(Seq(StructField("city", StringType)))

  private def assertResponseType(actual: DataType, expected: DataType): Unit =
    assert(DataType.equalsStructurally(actual, expected, ignoreNullability = true), actual.simpleString)

  private def configuredPrompt: OpenAIPrompt = new OpenAIPrompt()
    .setApiType("responses")
    .setPromptTemplate("Weather in {city}?")
    .setDeploymentName("gpt-5.1")
    .setTools(ToolTestFixtures.WeatherToolJson)
    .setToolChoice("auto")
    .setParallelToolCalls(true)
    .setMaxToolCalls(4)

  test("Prompt forwards tool params to Responses by name") {
    val prompt = configuredPrompt.setToolCallsCol("tool_calls").setResponseStructCol("response_struct")
    val child = prompt.getOpenAIChatService.asInstanceOf[OpenAIResponses]
    assert(child.getTools === prompt.getTools)
    assert(child.getToolChoice === "auto")
    assert(child.getParallelToolCalls)
    assert(child.getMaxToolCalls === 4)
    assert(!child.isSet(child.toolCallsCol))
    assert(!child.hasParam("responseStructCol"))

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

  test("Prompt forwards tools and structured outputs to Chat Completions") {
    val prompt = new OpenAIPrompt()
      .setPromptTemplate("Weather in {city}?")
      .setDeploymentName("gpt-5.1")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setToolChoiceFunction("get_weather")
      .setParallelToolCalls(false)
      .setToolCallsCol("tool_calls")
      .setResponseStructCol("response_struct")
    val child = prompt.getOpenAIChatService.asInstanceOf[OpenAIChatCompletion]
    assert(OpenAIToolUtils.parseTools(child.getTools) ===
      OpenAIToolUtils.parseTools(prompt.getTools))
    assert(!child.getParallelToolCalls)

    val schema = prompt.transformSchema(inputSchema)
    assert(schema("tool_calls").dataType === OpenAIToolColumns.ToolCallStructType)
    assertResponseType(schema("response_struct").dataType, OpenAIResponseSchemas.Chat)
    assert(schema.fieldNames.last === prompt.getErrorCol)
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

  test("Prompt opt-in schema retains structured calls and parsed response") {
    val prompt = configuredPrompt
      .setToolCallsCol("tool_calls")
      .setResponseStructCol("response_struct")
      .setOutputCol("answer")
      .setErrorCol("error")

    val schema = prompt.transformSchema(inputSchema)
    assert(schema("tool_calls").dataType === OpenAIToolColumns.ToolCallStructType)
    assertResponseType(schema("response_struct").dataType, OpenAIResponseSchemas.Responses)
    assert(schema("answer").dataType === StringType)
    assert(schema.fieldNames.last === "error")

    val defaultPrompt = new OpenAIPrompt()
      .setApiType("responses")
      .setPromptTemplate("{city}")
      .setDeploymentName("gpt-5.1")
    val defaultSchema = defaultPrompt.transformSchema(inputSchema)
    assert(!defaultSchema.fieldNames.contains("tool_calls"))
    assert(!defaultSchema.fieldNames.contains("response_struct"))
    assert(defaultSchema.fieldNames.last === defaultPrompt.getErrorCol)
  }

  test("Prompt output column collisions fail before execution") {
    val prompt = new OpenAIPrompt()
      .setApiType("responses")
      .setPromptTemplate("{city}")
      .setDeploymentName("gpt-5.1")
      .setToolCallsCol("CITY")
    val error = intercept[IllegalArgumentException] {
      prompt.transformSchema(inputSchema)
    }
    assert(error.getMessage.contains("Column 'CITY' already exists"))

    val transformError = intercept[IllegalArgumentException] {
      new OpenAIPrompt()
        .setApiType("responses")
        .setPromptTemplate("{city}")
        .setToolCallsCol("tool_calls")
        .transform(Seq(("Seattle", "existing")).toDF("city", "tool_calls"))
    }
    assert(transformError.getMessage.contains("Column 'tool_calls' already exists"))

    val publicCollision = intercept[IllegalArgumentException] {
      new OpenAIPrompt()
        .setApiType("responses")
        .setPromptTemplate("{city}")
        .setOutputCol("result")
        .setResponseStructCol("result")
        .transformSchema(inputSchema)
    }
    assert(publicCollision.getMessage.contains("responseStructCol 'result'"))
  }

  test("Prompt tools and output params survive save and load") {
    val prompt = configuredPrompt
      .setToolCallsCol("tool_calls")
      .setResponseStructCol("response_struct")
    val path = tmpDir.resolve("prompt-tools").toString
    prompt.write.overwrite().save(path)
    val loaded = OpenAIPrompt.load(path)
    assert(loaded.getApiType === "responses")
    assert(OpenAIToolUtils.parseTools(loaded.getTools) ===
      OpenAIToolUtils.parseTools(prompt.getTools))
    assert(loaded.getMaxToolCalls === 4)
    assert(loaded.getToolCallsCol === "tool_calls")
    assert(loaded.getResponseStructCol === "response_struct")
  }

  test("Prompt generated Python exposes tools and opt-in outputs") {
    val generated = new OpenAIPrompt().generatedPythonClass
    Seq(
      "def setTools(",
      "def setToolsCol(",
      "def setToolChoice(",
      "def setMaxToolCalls(",
      "def setToolCallsCol(",
      "def setResponseStructCol(",
      "def getToolsAsList(",
      "def _resolveToolResponseStructCol("
    ).foreach(method => assert(generated.contains(method), method))
    assert(generated.contains("""value = self._openai_tool_json(value, "tools")"""))
    assert(generated.contains("if self.isSet(self.responseStructCol):"))
    assert(generated.contains(
      "self._transfer_params_to_java()\n        " +
        "return Column(self._java_obj.toolCallsColumn(structCol))"))
    assert(!generated.contains(
      "self._java_obj.toolCallsColumn(outputCol or self.getOutputCol())"))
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
      "responseStructCol" -> (_.setResponseStructCol("response")))
    settings.foreach { case (name, configure) =>
      val error = intercept[IllegalArgumentException] {
        configure(prompt.copy(org.apache.spark.ml.param.ParamMap.empty)).transformSchema(inputSchema)
      }
      assert(error.getMessage.contains(s"$name is not supported by AIPrompt"), error.getMessage)
    }
  }
}
