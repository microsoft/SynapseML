# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import contextlib
import json
import os
import shutil
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pyspark.sql import functions as F

from synapse.ml.core.init_spark import init_spark
from synapse.ml.services.openai import OpenAIPrompt, OpenAIResponses

spark = init_spark()


WEATHER_TOOL = {
    "type": "function",
    "name": "get_weather",
    "description": "Get the current weather for a city.",
    "parameters": {
        "type": "object",
        "properties": {"city": {"type": "string"}},
        "required": ["city"],
        "additionalProperties": False,
    },
    "strict": True,
}

EMPTY_OBJECT_SCHEMA = {
    "type": "object",
    "properties": {},
    "required": [],
    "additionalProperties": False,
}


def _response(response_id, output):
    return {
        "id": response_id,
        "object": "response",
        "created_at": "1",
        "model": "gpt-5.1",
        "output": output,
        "usage": None,
        "status": "completed",
    }


def _text(text):
    return {
        "type": "message",
        "id": "msg_1",
        "role": "assistant",
        "status": "completed",
        "content": [{"type": "output_text", "text": text}],
    }


def _stub_reply(request):
    """Answers like a model: Seattle needs the tool, Boston is answered directly."""
    items = request["input"]
    if any(item.get("type") == "function_call_output" for item in items):
        return _response("resp_2", [_text("It is 20 C in Seattle.")])
    if "Boston" in json.dumps(items):
        return _response("resp_text", [_text("It is 24 C in Boston.")])
    call = {
        "type": "function_call",
        "id": "fc_1",
        "call_id": "call_a",
        "name": "get_weather",
        "arguments": '{"city":"Seattle"}',
        "status": "completed",
    }
    return _response("resp_1", [call])


@contextlib.contextmanager
def _stub_server(reply):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers["Content-Length"])
            request = json.loads(self.rfile.read(length).decode("utf-8"))
            requests.append(request)
            body = json.dumps(reply(request)).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("localhost", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://localhost:{server.server_address[1]}/v1", requests
    finally:
        server.shutdown()
        server.server_close()


class TestOpenAIResponsesTools(unittest.TestCase):
    def test_python_tool_setters_round_trip_json(self):
        transformer = (
            OpenAIResponses()
            .setTools([WEATHER_TOOL])
            .addFunctionTool(
                "get_forecast",
                "Get a forecast.",
                EMPTY_OBJECT_SCHEMA,
            )
            .addFunctionTool(
                "get_alerts",
                "Get weather alerts.",
                EMPTY_OBJECT_SCHEMA,
            )
            .setToolChoice({"type": "function", "name": "get_weather"})
            .setParallelToolCalls(False)
            .setMaxToolCalls(2)
        )
        tools = transformer.getToolsAsList()
        self.assertEqual(
            [tool["name"] for tool in tools],
            ["get_weather", "get_forecast", "get_alerts"],
        )
        self.assertEqual(tools[0]["parameters"]["required"], ["city"])
        self.assertEqual(json.loads(transformer.getToolChoice())["name"], "get_weather")
        self.assertFalse(transformer.getParallelToolCalls())
        self.assertEqual(transformer.getMaxToolCalls(), 2)

        nullable = OpenAIResponses().setTools(
            {
                "type": "function",
                "name": "nullable",
                "parameters": None,
                "strict": None,
            }
        )
        self.assertIsNone(nullable.getToolsAsList()[0]["parameters"])
        self.assertIsNone(nullable.getToolsAsList()[0]["strict"])

    def test_python_type_errors_and_column_setters(self):
        transformer = OpenAIResponses()
        self.assertEqual(transformer.getToolsAsList(), [])
        for value in (5, None):
            with self.assertRaises(TypeError):
                transformer.setTools(value)
        for value in (["auto"], 3):
            with self.assertRaises(TypeError):
                transformer.setToolChoice(value)

        transformer.setToolsCol("tools_json")
        transformer.setToolChoiceCol("choice_json")
        transformer.setParallelToolCallsCol("parallel")
        transformer.setMaxToolCallsCol("max_calls")
        transformer.setInputItemsCol("items")
        transformer.setToolResultsCol("results")
        transformer.setReplayItemsCol("replay")
        transformer.setToolCallsCol("calls")
        self.assertEqual(transformer.getToolsCol(), "tools_json")
        self.assertEqual(transformer.getToolChoiceCol(), "choice_json")
        self.assertEqual(transformer.getParallelToolCallsCol(), "parallel")
        self.assertEqual(transformer.getMaxToolCallsCol(), "max_calls")
        self.assertEqual(transformer.getInputItemsCol(), "items")
        self.assertEqual(transformer.getToolResultsCol(), "results")
        self.assertEqual(transformer.getReplayItemsCol(), "replay")
        self.assertEqual(transformer.getToolCallsCol(), "calls")
        with self.assertRaisesRegex(ValueError, "column-bound.*tools_json"):
            transformer.getToolsAsList()

    def test_save_load_and_removed_column_helpers(self):
        transformer = (
            OpenAIResponses()
            .setTools([WEATHER_TOOL])
            .addFunctionTool(
                "get_forecast",
                "Get a forecast.",
                EMPTY_OBJECT_SCHEMA,
            )
            .setToolChoice("auto")
            .setMaxToolCalls(2)
            .setConversation("conv_1")
            .setToolCallsCol("calls")
        )
        path = os.path.join(
            os.getcwd(), "target", "python-test-openai-responses-tools-model"
        )
        shutil.rmtree(path, ignore_errors=True)
        try:
            transformer.write().overwrite().save(path)
            loaded = OpenAIResponses.load(path)
            self.assertEqual(
                [tool["name"] for tool in loaded.getToolsAsList()],
                ["get_weather", "get_forecast"],
            )
            self.assertEqual(loaded.getToolChoice(), "auto")
            self.assertEqual(loaded.getMaxToolCalls(), 2)
            self.assertEqual(loaded.getConversation(), "conv_1")
            self.assertEqual(loaded.getToolCallsCol(), "calls")
        finally:
            shutil.rmtree(path, ignore_errors=True)

        for stage in (OpenAIPrompt(), OpenAIResponses()):
            for removed in (
                "toolCallsColumn",
                "replayItemsColumn",
                "setResponseStructCol",
                "setFunctionCallOutputsCol",
            ):
                self.assertFalse(hasattr(stage, removed), removed)

    def test_prompt_surface_and_responses_only_validation(self):
        prompt = (
            OpenAIPrompt()
            .setApiType("responses")
            .setTools([WEATHER_TOOL])
            .setToolCallsCol("tool_calls")
            .setToolResultsCol("tool_results")
        )
        self.assertEqual(prompt.getToolsAsList()[0]["name"], "get_weather")
        self.assertEqual(prompt.getToolCallsCol(), "tool_calls")
        self.assertEqual(prompt.getToolResultsCol(), "tool_results")

        invalid = OpenAIPrompt().setPromptTemplate("{city}").setMaxToolCalls(1)
        with self.assertRaisesRegex(Exception, "requires apiType='responses'"):
            invalid.transform(spark.createDataFrame([("Seattle",)], ["city"]))

    def test_prompt_completes_the_tool_round_trip_in_one_stage(self):
        with _stub_server(_stub_reply) as (url, requests):
            cities = spark.createDataFrame([("Seattle",), ("Boston",)], ["city"])
            prompt = (
                OpenAIPrompt()
                .setUrl(url)
                .setSubscriptionKey("local-stub-key")
                .setDeploymentName("gpt-5.1")
                .setApiType("responses")
                .setPromptTemplate("What is the weather in {city}?")
                .setTools([WEATHER_TOOL])
                .setToolCallsCol("tool_calls")
                .setResponseIdCol("response_id")
                .setOutputCol("answer")
            )
            asked = prompt.transform(cities).cache()
            first = {row.city: row for row in asked.collect()}
            self.assertIsNone(first["Seattle"].answer)
            self.assertEqual(
                [tuple(call) for call in first["Seattle"].tool_calls],
                [("call_a", "get_weather", '{"city":"Seattle"}')],
            )
            self.assertEqual(first["Seattle"].response_id, "resp_1")
            self.assertEqual(first["Boston"].answer, "It is 24 C in Boston.")
            self.assertIsNone(first["Boston"].tool_calls)
            self.assertEqual(len(requests), 2)

            results = asked.withColumn(
                "tool_results",
                F.transform(
                    "tool_calls",
                    lambda call: F.struct(
                        call.call_id.alias("call_id"),
                        F.struct(F.lit(20).alias("temperatureC")).alias("output"),
                    ),
                ),
            )
            answered = (
                prompt.setPreviousResponseIdCol("response_id")
                .setToolResultsCol("tool_results")
                .transform(results)
            )
            final = {row.city: row for row in answered.collect()}
            self.assertEqual(final["Seattle"].answer, "It is 20 C in Seattle.")
            self.assertIsNone(final["Seattle"].tool_calls)
            self.assertEqual(final["Seattle"].response_id, "resp_2")
            self.assertEqual(final["Boston"].answer, "It is 24 C in Boston.")
            self.assertEqual(len(requests), 3)
            self.assertEqual(requests[-1]["previous_response_id"], "resp_1")
            self.assertEqual(
                requests[-1]["input"],
                [
                    {
                        "type": "function_call_output",
                        "call_id": "call_a",
                        "output": '{"temperatureC":20}',
                    }
                ],
            )
            asked.unpersist()


if __name__ == "__main__":
    unittest.main()
