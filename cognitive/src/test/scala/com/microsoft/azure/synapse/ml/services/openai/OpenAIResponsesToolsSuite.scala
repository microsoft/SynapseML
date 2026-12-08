// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.fuzzing.{TestObject, TransformerFuzzing}
import org.apache.http.util.EntityUtils
import org.apache.spark.ml.util.MLReadable
import org.apache.spark.sql.{DataFrame, Row, functions => F}
import org.apache.spark.sql.types._
import spray.json._

class OpenAIResponsesToolsSuite extends TransformerFuzzing[OpenAIResponses] {
  override val compareDataInSerializationTest: Boolean = false
  override def ignoreExperimentFuzzing: Boolean = true

  import spark.implicits._

  private def configured: OpenAIResponses = new OpenAIResponses()
    .setUrl("http://localhost:1/v1")
    .setDeploymentName("gpt-5.1")
    .setSubscriptionKey("offline-dummy")
    .setMessagesCol("messages")
    .setOutputCol("out")
    .setTools(ToolTestFixtures.WeatherToolJson)
    .setToolChoice("auto")

  private def messagesDf: DataFrame =
    Seq(Seq(OpenAIMessage("user", "Weather in Seattle?"))).toDF("messages")

  private def responseFrame(json: String): DataFrame =
    spark.read.schema(OpenAIResponseSchemas.Responses).json(Seq(json).toDS)

  private def wrappedResponse(json: String): DataFrame = {
    val response = responseFrame(json)
    response.select(F.struct(response.columns.map(F.col): _*).as("out"))
  }

  private def entityJson(entity: org.apache.http.HttpEntity): JsObject =
    EntityUtils.toString(entity).parseJson.asJsObject

  test("Responses output and toolCallsCol schemas expose function calls") {
    val output = configured.setToolCallsCol("calls").transformSchema(messagesDf.schema)
    assert(DataType.equalsStructurally(
      output("out").dataType, OpenAIResponseSchemas.Responses, ignoreNullability = true))
    assert(output("calls").dataType === OpenAIToolColumns.ToolCallStructType)
    val item = OpenAIResponseSchemas.Responses("output").dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType]
    Seq("call_id", "name", "arguments", "phase").foreach(name => assert(item.fieldNames.contains(name), name))
  }

  test("tool params serialize as JSON values with wire names") {
    val transformer = configured
      .setParallelToolCalls(true)
      .setMaxToolCalls(3)
      .setMaxCompletionTokens(800)
      .setReasoningEffort("low")

    val params = transformer.getOptionalParams(ToolTestFixtures.dynamicRow())
    val payload = entityJson(transformer.getStringEntity(
      Seq(ToolTestFixtures.message("user", "Weather?")),
      params))

    val tool = payload.fields("tools").asInstanceOf[JsArray].elements.head.asJsObject
    assert(tool.fields("name") === JsString("get_weather"))
    assert(!tool.fields.contains("function"))
    assert(payload.fields("tool_choice") === JsString("auto"))
    assert(payload.fields("parallel_tool_calls") === JsBoolean(true))
    assert(payload.fields("max_tool_calls") === JsNumber(3))
    assert(payload.fields("max_output_tokens") === JsNumber(800))
    assert(payload.fields("reasoning").asJsObject.fields("effort") === JsString("low"))
    assert(payload.fields("store") === JsBoolean(false))
    assert(!payload.fields.contains("conversation"))
  }

  test("column-bound tools and tool choice are resolved per row") {
    val transformer = new OpenAIResponses()
      .setDeploymentName("gpt-5.1")
      .setToolsCol("row_tools")
      .setToolChoiceCol("row_choice")
      .setParallelToolCallsCol("row_parallel")
      .setMaxToolCallsCol("row_max")
      .setConversationCol("row_conversation")

    val row = ToolTestFixtures.dynamicRow(
      ("row_tools", StringType, ToolTestFixtures.WeatherToolJson),
      ("row_choice", StringType, """{"type":"function","function":{"name":"get_weather"}}"""),
      ("row_parallel", BooleanType, false),
      ("row_max", IntegerType, 2),
      ("row_conversation", StringType, "conv_1")
    )
    val params = transformer.getOptionalParams(row)
    assert(params("tools").isInstanceOf[JsArray])
    assert(params("tool_choice") === JsObject("type" -> JsString("function"), "name" -> JsString("get_weather")))
    assert(params("parallel_tool_calls") === false)
    assert(params("max_tool_calls") === 2)
    assert(params("conversation") === "conv_1")

    val blank = ToolTestFixtures.dynamicRow(
      ("row_tools", StringType, " "),
      ("row_choice", StringType, "")
    )
    val blankTransformer = new OpenAIResponses()
      .setToolsCol("row_tools")
      .setToolChoiceCol("row_choice")
    val blankParams = blankTransformer.getOptionalParams(blank)
    assert(!blankParams.contains("tools"))
    assert(!blankParams.contains("tool_choice"))
  }

  test("Scala and Java setters validate tool shapes and bounds") {
    val javaTool = new java.util.LinkedHashMap[String, Object]()
    javaTool.put("type", "function")
    javaTool.put("name", "java_weather")
    javaTool.put("parameters", null) //scalastyle:ignore null
    javaTool.put("strict", null) //scalastyle:ignore null
    val javaTools = new java.util.ArrayList[java.util.Map[String, Object]]()
    javaTools.add(javaTool)
    val transformer = new OpenAIResponses().setTools(javaTools)
    assert(OpenAIToolUtils.parseTools(transformer.getTools).elements.head
      .asJsObject.fields("name") === JsString("java_weather"))

    val javaChoice = new java.util.LinkedHashMap[String, Object]()
    javaChoice.put("type", "function")
    javaChoice.put("name", "java_weather")
    transformer.setToolChoice(javaChoice)
    assert(transformer.getToolChoice.parseJson.asJsObject.fields("name") ===
      JsString("java_weather"))

    Seq(0, -1).foreach(value =>
      assertThrows[IllegalArgumentException](new OpenAIResponses().setMaxToolCalls(value)))
    assertThrows[IllegalArgumentException](new OpenAIResponses().setConversation(" "))
    assertThrows[IllegalArgumentException](new OpenAIResponses().setToolChoice(" "))
  }

  test("tools Java state distinguishes unset scalar and column modes") {
    val transformer = new OpenAIResponses()
    assert(transformer.getToolsParamMode === "unset")
    transformer.setTools(Seq(ToolTestFixtures.WeatherToolMap))
    assert(transformer.getToolsParamMode === "scalar")
    transformer
      .addFunctionTool("get_forecast", "forecast", ToolTestFixtures.EmptyObjectSchema)
      .addFunctionTool("get_alerts", "alerts", ToolTestFixtures.EmptyObjectSchema, strict = false)
    val tools = OpenAIToolUtils.parseTools(transformer.getTools).elements
    assert(tools.flatMap(OpenAIToolUtils.functionName) === Seq("get_weather", "get_forecast", "get_alerts"))
    assert(tools.map(_.asJsObject.fields("strict")) === Seq(JsTrue, JsTrue, JsFalse))
    transformer.setToolsCol("row_tools")
    assert(transformer.getToolsParamMode === "column")
  }

  test("Scala addFunctionTool rejects column-bound tools instead of switching modes") {
    val transformer = new OpenAIResponses().setToolsCol("row_tools")
    val error = intercept[IllegalArgumentException] {
      transformer.addFunctionTool("get_forecast", "forecast", Map("type" -> "object"))
    }
    assert(error.getMessage.contains("column-bound"))
    assert(transformer.getToolsParamMode === "column")
    assert(transformer.getToolsCol === "row_tools")
  }

  test("prepareEntity appends replay items and function outputs after messages") {
    val transformer = new OpenAIResponses()
      .setDeploymentName("gpt-5.1")
      .setMessagesCol("messages")
      .setInputItemsCol("items")
      .setFunctionCallOutputsCol("outputs")
      .setPreviousResponseIdCol("response_id")
      .setTools(ToolTestFixtures.WeatherToolJson)

    val messages = Seq(ToolTestFixtures.message("user", "Weather?"))
    val items =
      """[{"type":"reasoning","id":"rs_1","encrypted_content":"E"},
        |{"type":"function_call","id":"fc_1","call_id":"call_a","name":"get_weather",
        |"arguments":"{\"city\":\"Seattle\"}"}]""".stripMargin
    val outputs = Seq(
      ToolTestFixtures.functionOutput("call_a", """{"tempC":20}""", " completed "))
    val row = ToolTestFixtures.dynamicRow(
      ("messages", ToolTestFixtures.MessagesArrayType, messages),
      ("items", StringType, items),
      ("outputs", OpenAIToolColumns.FunctionCallOutputStructType, outputs),
      ("response_id", StringType, "resp_1")
    )

    val entity = EntityUtils.toString(transformer.prepareEntity(row).get)
    val prepared = entity.parseJson.asJsObject
    val input = prepared.fields("input").asInstanceOf[JsArray].elements
    assert(input.map(item => item.asJsObject.fields.get("type").orElse(item.asJsObject.fields.get("role"))) ===
      Seq(Some(JsString("user")), Some(JsString("reasoning")), Some(JsString("function_call")),
        Some(JsString("function_call_output"))))
    // Replay items keep their original key order on the wire.
    assert(entity.contains("""{"type":"reasoning","id":"rs_1","encrypted_content":"E"}"""))
    assert(input(3).asJsObject.fields("status") === JsString("completed"))
    assert(prepared.fields("previous_response_id") === JsString("resp_1"))
  }

  test("continuation-only payload assembly never requires messagesCol") {
    val transformer = new OpenAIResponses()
      .setDeploymentName("gpt-5.1")
      .setFunctionCallOutputsCol("outputs")
      .setPreviousResponseIdCol("response_id")
      .setTools(ToolTestFixtures.WeatherToolJson)
    val outputs = Seq(ToolTestFixtures.functionOutput("call_a", "ok"))
    val row = ToolTestFixtures.dynamicRow(
      ("outputs", OpenAIToolColumns.FunctionCallOutputStructType, outputs),
      ("response_id", StringType, "resp_1")
    )
    val input = entityJson(transformer.prepareEntity(row).get)
      .fields("input").asInstanceOf[JsArray].elements
    assert(input.size === 1)
    assert(input.head.asJsObject.fields("type") === JsString("function_call_output"))
    assert(!transformer.shouldSkip(row))

    val noOutputs = ToolTestFixtures.dynamicRow(
      ("outputs", OpenAIToolColumns.FunctionCallOutputStructType, Seq.empty[Row]),
      ("response_id", StringType, "resp_1"))
    assert(transformer.shouldSkip(noOutputs))
  }

  test("assistant messages use output_text and existing content parts remain untouched") {
    val transformer = new OpenAIResponses()
    val payload = entityJson(transformer.getStringEntity(
      Seq(
        ToolTestFixtures.message("user", "u"),
        ToolTestFixtures.message("assistant", "a")
      ),
      Map.empty))
    val input = payload.fields("input").asInstanceOf[JsArray].elements
    assert(input.head.asJsObject.fields("content").asInstanceOf[JsArray]
      .elements.head.asJsObject.fields("type") === JsString("input_text"))
    assert(input(1).asJsObject.fields("content").asInstanceOf[JsArray]
      .elements.head.asJsObject.fields("type") === JsString("output_text"))
  }

  test("widened response schema preserves tool, reasoning and usage fields") {
    val row = responseFrame(ToolTestFixtures.MixedResponseJson).collect().head
    val output = row.getAs[Seq[Row]]("output")
    assert(output(1).getAs[String]("encrypted_content") === "encrypted")
    assert(output(1).getAs[Seq[Row]]("summary").head.getAs[String]("text") === "stateless")
    assert(output(2).getAs[String]("phase") === "commentary")
    assert(output(3).getAs[String]("call_id") === "call_a")
    assert(output(3).getAs[String]("arguments") === """{"city":"Seattle"}""")
    val usage = row.getAs[Row]("usage")
    assert(usage.getAs[Row]("input_tokens_details").getAs[Long]("cache_write_tokens") === 2L)
  }

  test("public response DTO schemas remain backward compatible") {
    assert(ResponsesModelResponse.schema.fieldNames ===
      Array("id", "object", "created_at", "model", "output", "system_fingerprint", "usage"))
    val choiceType = ResponsesModelResponse.schema("output").dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType]
    assert(choiceType.fieldNames === Array("content", "status"))
    val message = ChatModelResponse.schema("choices").dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType]("message").dataType.asInstanceOf[StructType]
    assert(message.fieldNames === Array("role", "content", "name"))
  }

  test("tool-call responses have null text and are not content-filter errors") {
    val transformer = new OpenAIResponses()
    val text = wrappedResponse(ToolTestFixtures.MixedResponseJson)
      .select(transformer.getOutputMessageText("out").as("text"))
      .collect().head.getAs[String]("text")
    assert(text == null) //scalastyle:ignore null

    val toolRow = responseFrame(ToolTestFixtures.ToolCallResponseJson).collect().head
    assert(!transformer.isContentFiltered(toolRow))

    val filtered =
      """{
        |"id":"r","object":"response","created_at":"1","model":"m",
        |"output":[{"type":"message","status":"incomplete","content":[]}],
        |"system_fingerprint":null,"usage":null,
        |"incomplete_details":{"reason":"content_filter"}
        |}""".stripMargin
    val filteredRow = responseFrame(filtered).collect().head
    assert(transformer.isContentFiltered(filteredRow))
    assert(transformer.getFilterReason(filteredRow) === "content_filter")
  }

  test("toolCallsColumn and replayItemsColumn are structured and deterministic") {
    val callsDf = wrappedResponse(ToolTestFixtures.MixedResponseJson)
      .select(OpenAIToolColumns.toolCallsColumn("out").as("calls"))
    val calls = callsDf.collect().head.getAs[Seq[Row]]("calls")
    assert(calls.size === 1)
    assert(calls.head === Row("call_a", "fc_1", "function_call", "get_weather",
      """{"city":"Seattle"}""", "completed", 0))
    assert(callsDf.schema("calls").dataType === OpenAIToolColumns.ToolCallStructType)

    val oldSetting = spark.conf.getOption("spark.sql.jsonGenerator.ignoreNullFields")
    try {
      Seq("true", "false").foreach { setting =>
        spark.conf.set("spark.sql.jsonGenerator.ignoreNullFields", setting)
        val replay = wrappedResponse(ToolTestFixtures.MixedResponseJson)
          .select(OpenAIToolColumns.replayItemsColumn("out").as("items"))
          .collect().head.getString(0).parseJson.asInstanceOf[JsArray]
        assert(replay.elements.size === 3)
        assert(!replay.elements.exists(_.asJsObject.fields.get("id").contains(
          JsString("rs_drop"))))
        assert(replay.elements.exists(_.asJsObject.fields.get("id").contains(
          JsString("rs_keep"))))
        assert(replay.elements.forall(_.asJsObject.fields.values.forall(_ != JsNull)))
      }
    } finally {
      oldSetting match {
        case Some(value) => spark.conf.set("spark.sql.jsonGenerator.ignoreNullFields", value)
        case None => spark.conf.unset("spark.sql.jsonGenerator.ignoreNullFields")
      }
    }
  }

  test("driver validation rejects invalid continuation and output configurations") {
    val schema = StructType(Seq(
      StructField("messages", ToolTestFixtures.MessagesArrayType),
      StructField("items", StringType),
      StructField("outputs", OpenAIToolColumns.FunctionCallOutputStructType),
      StructField("response_id", StringType)
    ))
    def rejects(transformer: OpenAIResponses, message: String): Unit = {
      val error = intercept[IllegalArgumentException](transformer.transformSchema(schema))
      assert(error.getMessage.contains(message), error.getMessage)
    }

    rejects(new OpenAIResponses().setToolChoice("required").setMessagesCol("messages"),
      "toolChoice requires tools")
    rejects(new OpenAIResponses().setTools(Seq(ToolTestFixtures.WeatherToolMap))
      .setToolChoiceFunction("unknown").setMessagesCol("messages"), "unknown function 'unknown'")
    rejects(new OpenAIResponses().setFunctionCallOutputsCol("outputs").setTools(ToolTestFixtures.WeatherToolJson),
      "functionCallOutputsCol requires previousResponseId")
    rejects(new OpenAIResponses().setFunctionCallOutputsCol("outputs").setPreviousResponseIdCol("response_id"),
      "Tools are not carried across turns")
    rejects(new OpenAIResponses().setInputItemsCol("items").setFunctionCallOutputsCol("outputs")
      .setTools(ToolTestFixtures.WeatherToolJson), "stateless replay must resend")
    rejects(new OpenAIResponses().setMessagesCol("items").setInputItemsCol("items"),
      "messagesCol 'items' must be different from inputItemsCol 'items'")
    rejects(new OpenAIResponses().setConversation("conv").setPreviousResponseId("resp").setMessagesCol("messages"),
      "mutually exclusive")
    rejects(new OpenAIResponses(), "Set at least one of messagesCol")
    rejects(configured.setToolCallsCol("Items"), "Column 'Items' already exists")
    rejects(configured.setToolCallsCol("out"), "toolCallsCol 'out'")
    rejects(new OpenAIResponses().setMessagesCol("messages").setInputItemsCol("items").setOutputCol("items"),
      "outputCol 'items' must be different from inputItemsCol 'items'")
    rejects(new OpenAIResponses().setMessagesCol("messages").setInputItemsCol("outputs"),
      "inputItemsCol must have type string")
    rejects(new OpenAIResponses().setMessagesCol("messages").setToolsCol("outputs"),
      "tools column 'outputs' must have type string")
    rejects(new OpenAIResponses().setMessagesCol("messages").setTools("[]").setToolChoice("required"),
      "requires at least one tool")
    new OpenAIResponses().setMessagesCol("messages").setTools("[]").setToolChoice("auto").transformSchema(schema)
  }

  test("setTools distinguishes blank text from an empty JSON array") {
    assert(new OpenAIResponses().setTools("[]").getTools === "[]")

    Seq(null, "", " \t").foreach { value => //scalastyle:ignore null
      val error = intercept[IllegalArgumentException] {
        new OpenAIResponses().setTools(value)
      }
      assert(error.getMessage.contains("tools must be a non-blank JSON array string"))
    }
  }

  test("continuation schema validation checks field names but ignores order and nullability") {
    def validate(element: StructType): Unit = new OpenAIResponses()
      .setFunctionCallOutputsCol("outputs")
      .setPreviousResponseIdCol("response_id")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .transformSchema(StructType(Seq(
        StructField("outputs", ArrayType(element, containsNull = true)),
        StructField("response_id", StringType))))

    validate(StructType(Seq(
      StructField("status", StringType),
      StructField("output", StringType),
      StructField("call_id", StringType))))
    Seq(
      Seq("id", "output", "status"),
      Seq("call_id", "output")
    ).foreach { names =>
      val error = intercept[IllegalArgumentException] {
        validate(StructType(names.map(StructField(_, StringType))))
      }
      assert(error.getMessage.contains("functionCallOutputsCol must have type"))
    }
  }

  test("Azure and continuation compatibility checks warn without failing") {
    val schema = StructType(Seq(
      StructField("messages", ToolTestFixtures.MessagesArrayType),
      StructField("response_id", StringType),
      StructField("items", StringType),
      StructField("outputs", OpenAIToolColumns.FunctionCallOutputStructType)
    ))
    new OpenAIResponses()
      .setUrl("https://example.openai.azure.com/")
      .setMessagesCol("messages")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .transformSchema(schema)
    new OpenAIResponses()
      .setMessagesCol("messages")
      .setPreviousResponseIdCol("response_id")
      .setStore(false)
      .transformSchema(schema)
    new OpenAIResponses()
      .setMessagesCol("messages")
      .setInputItemsCol("items")
      .setFunctionCallOutputsCol("outputs")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .setStore(true)
      .transformSchema(schema)
    assert(new OpenAIResponses().setTools(ToolTestFixtures.WeatherToolJson)
      .strictParallelWarning(Some("https://example.openai.azure.com/")).nonEmpty)
    Seq(
      new OpenAIResponses().setTools(ToolTestFixtures.WeatherToolJson).setParallelToolCalls(false),
      new OpenAIResponses().setTools(ToolTestFixtures.WeatherToolJson).setParallelToolCallsCol("parallel")
    ).foreach(transformer => assert(transformer.strictParallelWarning(Some("https://x.openai.azure.com/")).isEmpty))
  }

  test("tool params survive save and load without initialization hazards") {
    val transformer = configured
      .addFunctionTool("get_forecast", "forecast", ToolTestFixtures.EmptyObjectSchema)
      .addFunctionTool("get_alerts", "alerts", ToolTestFixtures.EmptyObjectSchema)
      .setParallelToolCalls(false)
      .setMaxToolCalls(2)
      .setConversation("conv_1")
      .setToolCallsCol("calls")
    val path = tmpDir.resolve("responses-tools").toString
    transformer.write.overwrite().save(path)
    val loaded = OpenAIResponses.load(path)
    assert(OpenAIToolUtils.parseTools(loaded.getTools).elements.flatMap(
      OpenAIToolUtils.functionName) ===
      Seq("get_weather", "get_forecast", "get_alerts"))
    assert(loaded.getToolChoice === "auto")
    assert(!loaded.getParallelToolCalls)
    assert(loaded.getMaxToolCalls === 2)
    assert(loaded.getConversation === "conv_1")
    assert(loaded.getToolCallsCol === "calls")

    val empty = new OpenAIResponses()
    assert(empty.sharedTextParams.forall(_ != null))
    val names = empty.sharedTextParams.map(_.name).toSet
    Seq("parallelToolCalls", "maxToolCalls", "conversation").foreach(name => assert(names.contains(name), name))
    assert(!names.contains("tools"))
    assert(!names.contains("toolChoice"))
  }

  test("generated Python exposes ergonomic tool and continuation methods") {
    val generated = new OpenAIResponses().generatedPythonClass
    Seq(
      "def setTools(",
      "def setToolsCol(",
      "def setToolChoice(",
      "def setParallelToolCalls(",
      "def setMaxToolCalls(",
      "def setConversation(",
      "def setInputItemsCol(",
      "def setFunctionCallOutputsCol(",
      "def setToolCallsCol(",
      "def addFunctionTool(",
      "def getToolsAsList(",
      "def replayItemsColumn("
    ).foreach(method => assert(generated.contains(method), method))
    assert(generated.contains("""value = self._openai_tool_json(value, "tools")"""))
    assert(generated.contains("""value = self._openai_tool_json(value, "toolChoice")"""))
    assert(generated.contains("mode = self._java_obj.getToolsParamMode()"))
    assert(generated.contains("return self.setTools(tools)"))
    assert(generated.contains(
      "self._java_obj.toolCallsColumn(outputCol or self.getOutputCol())"))
  }

  override def testObjects(): Seq[TestObject[OpenAIResponses]] =
    Seq(new TestObject(configured, messagesDf))

  override def reader: MLReadable[_] = OpenAIResponses
}
