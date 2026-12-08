// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.openai

import com.microsoft.azure.synapse.ml.core.test.fuzzing.{TestObject, TransformerFuzzing}
import com.microsoft.azure.synapse.ml.core.utils.ModelEquality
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

  test("tool calls column is added automatically whenever tools are set") {
    val defaultSchema = configured.transformSchema(messagesDf.schema)
    assert(DataType.equalsStructurally(
      defaultSchema("out").dataType, OpenAIResponseSchemas.Responses, ignoreNullability = true))
    val transformer = configured
    assert(transformer.getToolCallsCol === transformer.uid + "_toolCalls")
    assert(transformer.transformSchema(messagesDf.schema)(transformer.getToolCallsCol).dataType ===
      OpenAIToolColumns.ToolCallStructType)
    assert(configured.setToolCallsCol("calls").transformSchema(messagesDf.schema)("calls").dataType ===
      OpenAIToolColumns.ToolCallStructType)
    val rowTools = new OpenAIResponses().setMessagesCol("messages").setOutputCol("out")
      .setToolsCol("row_tools").setToolCallsCol("calls")
    assert(rowTools.transformSchema(messagesDf.withColumn("row_tools", F.lit("[]")).schema)
      .fieldNames.contains("calls"))

    val withoutTools = new OpenAIResponses().setMessagesCol("messages").setOutputCol("out").setToolCallsCol("calls")
    assert(withoutTools.transformSchema(messagesDf.schema).fieldNames.toSet ===
      Set("messages", "out", withoutTools.getErrorCol))

    // A continuation pass replaces an existing tool-calls column in place.
    val existing = messagesDf.withColumn("calls", F.lit("old"))
    val replaced = configured.setToolCallsCol("calls").transformSchema(existing.schema)
    assert(replaced.fieldNames.count(_ == "calls") === 1)
    assert(replaced.fieldNames.indexOf("calls") === 1)
    assert(replaced("calls").dataType === OpenAIToolColumns.ToolCallStructType)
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

  test("prepareEntity appends replay items and tool results after messages") {
    val transformer = new OpenAIResponses()
      .setDeploymentName("gpt-5.1")
      .setMessagesCol("messages")
      .setInputItemsCol("items")
      .setToolResultsCol("outputs")
      .setPreviousResponseIdCol("response_id")
      .setTools(ToolTestFixtures.WeatherToolJson)

    val messages = Seq(ToolTestFixtures.message("user", "Weather?"))
    val items =
      """[{"type":"reasoning","id":"rs_1","encrypted_content":"E"},
        |{"type":"function_call","id":"fc_1","call_id":"call_a","name":"get_weather",
        |"arguments":"{\"city\":\"Seattle\"}"}]""".stripMargin
    val outputs = Seq(
      ToolTestFixtures.toolResult("call_a", """{"tempC":20}""", " completed "))
    val row = ToolTestFixtures.dynamicRow(
      ("messages", ToolTestFixtures.MessagesArrayType, messages),
      ("items", StringType, items),
      ("outputs", ToolTestFixtures.ToolResultsType, outputs),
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
      .setToolResultsCol("outputs")
      .setPreviousResponseIdCol("response_id")
      .setTools(ToolTestFixtures.WeatherToolJson)
    val outputs = Seq(ToolTestFixtures.toolResult("call_a", "ok"))
    val row = ToolTestFixtures.dynamicRow(
      ("outputs", ToolTestFixtures.ToolResultsType, outputs),
      ("response_id", StringType, "resp_1")
    )
    val input = entityJson(transformer.prepareEntity(row).get)
      .fields("input").asInstanceOf[JsArray].elements
    assert(input.size === 1)
    assert(input.head.asJsObject.fields("type") === JsString("function_call_output"))
    assert(!transformer.shouldSkip(row))

    val noOutputs = ToolTestFixtures.dynamicRow(
      ("outputs", ToolTestFixtures.ToolResultsType, Seq.empty[Row]),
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
    val output = row.getAs[scala.collection.Seq[Row]]("output")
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

  test("output text accompanies tool calls, and tool-call responses are not content-filter errors") {
    val transformer = new OpenAIResponses().setTools(ToolTestFixtures.WeatherToolJson)
    val text = wrappedResponse(ToolTestFixtures.MixedResponseJson)
      .select(transformer.getOutputMessageText("out").as("text"))
      .collect().head.getAs[String]("text")
    assert(text === "Working")
    val toolOnly = wrappedResponse(ToolTestFixtures.ToolCallResponseJson)
      .select(transformer.getOutputMessageText("out").as("text"))
      .collect().head.getAs[String]("text")
    assert(toolOnly == null) //scalastyle:ignore null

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

  test("tool calls use the clean shape and replay items stay deterministic") {
    val callsDf = wrappedResponse(ToolTestFixtures.MixedResponseJson)
      .select(OpenAIToolColumns.responsesToolCalls("out").as("calls"))
    val calls = callsDf.collect().head.getAs[scala.collection.Seq[Row]]("calls")
    assert(calls === Seq(Row("call_a", "get_weather", """{"city":"Seattle"}""")))
    assert(DataType.equalsStructurally(callsDf.schema("calls").dataType, OpenAIToolColumns.ToolCallStructType,
      ignoreNullability = true))
    val textOnly = wrappedResponse(ToolTestFixtures.MessageResponseJson)
      .select(OpenAIToolColumns.responsesToolCalls("out").as("calls")).collect().head
    assert(textOnly.isNullAt(0))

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
    val replaySchema = configured.setReplayItemsCol("replay").transformSchema(messagesDf.schema)
    assert(replaySchema("replay").dataType === StringType)
    val existingReplay = messagesDf.withColumn("replay", F.lit(1)).schema
    assert(configured.setReplayItemsCol("replay").transformSchema(existingReplay)
      .fieldNames.count(_ == "replay") === 1)
  }

  test("driver validation rejects invalid continuation and output configurations") {
    val schema = StructType(Seq(
      StructField("messages", ToolTestFixtures.MessagesArrayType),
      StructField("items", StringType),
      StructField("outputs", ToolTestFixtures.ToolResultsType),
      StructField("response_id", StringType),
      StructField("count", IntegerType)
    ))
    def rejects(transformer: OpenAIResponses, message: String): Unit = {
      val error = intercept[IllegalArgumentException](transformer.transformSchema(schema))
      assert(error.getMessage.contains(message), error.getMessage)
    }

    rejects(new OpenAIResponses().setToolChoice("required").setMessagesCol("messages"),
      "toolChoice requires tools")
    rejects(new OpenAIResponses().setTools(Seq(ToolTestFixtures.WeatherToolMap))
      .setToolChoiceFunction("unknown").setMessagesCol("messages"), "unknown function 'unknown'")
    rejects(new OpenAIResponses().setToolResultsCol("outputs").setTools(ToolTestFixtures.WeatherToolJson),
      "toolResultsCol requires previousResponseId")
    rejects(new OpenAIResponses().setToolResultsCol("outputs").setPreviousResponseIdCol("response_id"),
      "Tools are not carried across turns")
    rejects(new OpenAIResponses().setInputItemsCol("items").setToolResultsCol("outputs")
      .setTools(ToolTestFixtures.WeatherToolJson), "stateless replay must resend")
    rejects(new OpenAIResponses().setMessagesCol("items").setInputItemsCol("items"),
      "messagesCol 'items' must be different from inputItemsCol 'items'")
    rejects(new OpenAIResponses().setConversation("conv").setPreviousResponseId("resp").setMessagesCol("messages"),
      "mutually exclusive")
    rejects(new OpenAIResponses(), "Set at least one of messagesCol")
    rejects(configured.setToolCallsCol("out"), "toolCallsCol 'out'")
    rejects(new OpenAIResponses().setMessagesCol("messages").setInputItemsCol("items").setOutputCol("items"),
      "outputCol 'items' must be different from inputItemsCol 'items'")
    rejects(new OpenAIResponses().setMessagesCol("messages").setInputItemsCol("outputs"),
      "inputItemsCol must have type string")
    rejects(new OpenAIResponses().setMessagesCol("messages").setToolsCol("outputs"),
      "tools column 'outputs' must have type string")
    rejects(new OpenAIResponses().setMessagesCol("messages").setTools("[]").setToolChoice("required"),
      "requires at least one tool")
    rejects(new OpenAIResponses().setMessagesCol("messages").setConversationCol("count"),
      "conversation column 'count' must have type string; got int")
    rejects(new OpenAIResponses().setToolResultsCol("outputs").setPreviousResponseIdCol("count")
      .setTools(ToolTestFixtures.WeatherToolJson), "previousResponseId column 'count' must have type string; got int")
    rejects(new OpenAIResponses().setMessagesCol("messages").setConversationCol("response_id")
      .setErrorCol("response_id"), "errorCol 'response_id' must be different from conversationCol 'response_id'")
    rejects(new OpenAIResponses().setToolResultsCol("outputs").setPreviousResponseIdCol("response_id")
      .setErrorCol("response_id").setTools(ToolTestFixtures.WeatherToolJson),
      "errorCol 'response_id' must be different from previousResponseIdCol 'response_id'")
    // Like other service columns, column-bound settings must use the input's exact column name.
    rejects(new OpenAIResponses().setMessagesCol("messages").setToolsCol("ITEMS"),
      "tools column 'ITEMS' must use the input column's exact name 'items'")
    rejects(new OpenAIResponses().setMessagesCol("messages").setConversationCol("RESPONSE_ID"),
      "conversation column 'RESPONSE_ID' must use the input column's exact name 'response_id'")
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

  test("tool results accept any output type, optional status and extra fields") {
    def validate(element: StructType): Unit = new OpenAIResponses()
      .setToolResultsCol("outputs")
      .setPreviousResponseIdCol("response_id")
      .setTools(ToolTestFixtures.WeatherToolJson)
      .transformSchema(StructType(Seq(
        StructField("outputs", ArrayType(element, containsNull = true)),
        StructField("response_id", StringType))))

    validate(StructType(Seq(
      StructField("status", StringType),
      StructField("output", StringType),
      StructField("call_id", StringType))))
    validate(StructType(Seq(
      StructField("call_id", StringType),
      StructField("name", StringType),
      StructField("output", new StructType().add("temperatureC", IntegerType)))))
    validate(StructType(Seq(StructField("call_id", StringType), StructField("output", DoubleType))))
    Seq(Seq("id", "output", "status"), Seq("call_id", "status")).foreach { names =>
      val error = intercept[IllegalArgumentException] {
        validate(StructType(names.map(StructField(_, StringType))))
      }
      assert(error.getMessage.contains("toolResultsCol must be an array of structs with call_id and output"))
    }

    val results = Seq(
      (Seq(("call_a", Map("temperatureC" -> 20), "get_weather")), 7.5, Seq(1, 2))
    ).toDF("struct_results", "number", "list")
      .select(
        F.transform(F.col("struct_results"), r => F.struct(r.getField("_1").as("call_id"),
          r.getField("_2").as("output"), r.getField("_3").as("name"))).as("map_results"),
        F.array(F.struct(F.lit("call_b").as("call_id"), F.col("number").as("output"))).as("number_results"),
        F.array(F.struct(F.lit("call_c").as("call_id"), F.col("list").as("output"),
          F.lit(" done ").as("status"))).as("list_results"))
    def normalized(column: String): Seq[Row] = results.select(OpenAIToolColumns.normalizedToolResults(
      F.col(column), OpenAIToolColumns.toolResultsElement("toolResultsCol", results.schema(column).dataType))
      .as("r")).collect().head.getAs[scala.collection.Seq[Row]]("r").toSeq
    assert(normalized("map_results") === Seq(Row("call_a", """{"temperatureC":20}""", null))) //scalastyle:ignore null
    assert(normalized("number_results") === Seq(Row("call_b", "7.5", null))) //scalastyle:ignore null
    assert(normalized("list_results") === Seq(Row("call_c", "[1,2]", " done ")))
    assert(OpenAIToolColumns.toFunctionCallOutputs(normalized("list_results")).head("status") === "done")
  }

  test("Azure and continuation compatibility checks warn without failing") {
    val schema = StructType(Seq(
      StructField("messages", ToolTestFixtures.MessagesArrayType),
      StructField("response_id", StringType),
      StructField("items", StringType),
      StructField("outputs", ToolTestFixtures.ToolResultsType)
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
      .setToolResultsCol("outputs")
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
      .setToolResultsCol("results")
      .setReplayItemsCol("replay")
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
    assert(loaded.getToolResultsCol === "results")
    assert(loaded.getReplayItemsCol === "replay")

    val empty = new OpenAIResponses()
    assert(empty.sharedTextParams.forall(_ != null))
    val names = empty.sharedTextParams.map(_.name).toSet
    Seq("parallelToolCalls", "maxToolCalls", "conversation").foreach(name => assert(names.contains(name), name))
    assert(!names.contains("tools"))
    assert(!names.contains("toolChoice"))
  }

  test("a stage rebuilt from its explicit params with a new uid still matches the saved stage") {
    // Generated Python and R tests rebuild stages this way, so the uid-based toolCallsCol default must not count.
    val original = configured
    val rebuilt = new OpenAIResponses()
    original.extractParamMap().toSeq.filter(pair => original.isSet(pair.param))
      .foreach(pair => rebuilt.set(rebuilt.getParam(pair.param.name), pair.value))
    assert(rebuilt.getToolCallsCol !== original.getToolCallsCol)
    val originalPath = tmpDir.resolve("responses-tools-original").toString
    val rebuiltPath = tmpDir.resolve("responses-tools-rebuilt").toString
    original.write.overwrite().save(originalPath)
    rebuilt.write.overwrite().save(rebuiltPath)
    ModelEquality.assertEqual(classOf[OpenAIResponses].getName, originalPath, rebuiltPath)
  }

  test("generated Python exposes the tool setters without column helpers") {
    val generated = new OpenAIResponses().generatedPythonClass
    Seq(
      "def setTools(",
      "def setToolsCol(",
      "def setToolChoice(",
      "def setParallelToolCalls(",
      "def setMaxToolCalls(",
      "def setConversation(",
      "def setInputItemsCol(",
      "def setToolResultsCol(",
      "def setReplayItemsCol(",
      "def setToolCallsCol(",
      "def addFunctionTool(",
      "def getToolsAsList("
    ).foreach(method => assert(generated.contains(method), method))
    Seq("def toolCallsColumn(", "def replayItemsColumn(", "def setFunctionCallOutputsCol(",
      "_resolveToolResponseStructCol").foreach(removed => assert(!generated.contains(removed), removed))
    assert(generated.contains("""value = self._openai_tool_json(value, "tools")"""))
    assert(generated.contains("""value = self._openai_tool_json(value, "toolChoice")"""))
    assert(generated.contains("mode = self._java_obj.getToolsParamMode()"))
    assert(generated.contains("return self.setTools(tools)"))
  }

  override def testObjects(): Seq[TestObject[OpenAIResponses]] =
    Seq(new TestObject(configured, messagesDf))

  override def reader: MLReadable[_] = OpenAIResponses
}
