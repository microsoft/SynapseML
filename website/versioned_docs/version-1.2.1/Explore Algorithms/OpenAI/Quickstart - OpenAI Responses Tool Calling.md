---
title: Quickstart - OpenAI Responses Tool Calling
hide_title: true
status: stable
---
# Quickstart: OpenAI tool calling with `OpenAIPrompt`

Tool calling lets a model ask your pipeline to run a function, such as a weather lookup, before it answers. One `OpenAIPrompt` stage handles the whole round trip:

1. **Ask.** Set `tools`. Rows the model can answer directly get text in `outputCol`. Rows that need a tool get the requested calls in a tool-calls column instead.
2. **Run the tools.** Use ordinary Spark code on that column. SynapseML never runs your functions.
3. **Answer.** Call the same stage again with `setToolResultsCol`. Rows with results go back to the model and get their final answer; the other rows keep the answer they already have and send no request.

This quickstart uses the Responses API. [OpenAI tool use](../OpenAI_ToolUse) walks through the same flow with Python tool functions and with Chat Completions.

## Safety and execution semantics

- **SynapseML never runs your tools.** It sends the tool definitions, returns the calls the model asks for, and sends back the results you provide.
- **Tool definitions are trusted configuration.** Do not build `tools` or `toolsCol` from untrusted row data: hosted or MCP tools can cause provider-side network access and cost.
- **Model-produced arguments are untrusted.** Parse them with a fixed schema, run only the tools you declared, and bound the size of every result.
- **Spark plus HTTP is at-least-once.** Task retries, speculation, executor loss, or recomputing an uncached lineage can repeat paid requests. Cache or checkpoint each pass before reusing it, disable speculation around paid stages, and make external side effects idempotent by `call_id`.

## Configure the service

Replace the service and deployment names with your own. The deployment needs a model that supports tool calling.


```python
from pyspark.sql import functions as F
from synapse.ml.core.platform import find_secret
from synapse.ml.services.openai import OpenAIPrompt

service_name = "synapseml-openai-3"
deployment_name = "gpt-6-luna"
key = find_secret(
    secret_name="openai-api-key-3", keyvault="mmlspark-build-keys"
)  # Replace this line with your key as a string when appropriate.

assert key is not None and service_name is not None and deployment_name is not None
```

## Define a tool and the questions

A function tool has a name, a description, and a JSON schema for its arguments. Strict schemas list every property in `required` and set `additionalProperties` to `False`. The first question needs the weather tool; the second one does not.


```python
weather_tool = {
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

questions = spark.createDataFrame(
    [
        ("What is the weather in Seattle right now?",),
        ("Which US state is Boston in?",),
    ],
    ["question"],
)
```

## Pass 1: ask

Because `tools` is set, the output gets a tool-calls column named by `setToolCallsCol`. Each entry has the shape `STRUCT<call_id, name, arguments>`, where `arguments` is the model's JSON text. The column is null on rows that the model answered in text, and `answer` is null on rows that wait for a tool.

With `apiType="responses"` and tools, the stage stores each response (`store=True`) and writes its id to `responseIdCol` so the next pass can continue it. Azure OpenAI rejects parallel tool calls with strict function schemas, so this example turns them off.


```python
prompt = (
    OpenAIPrompt()
    .setSubscriptionKey(key)
    .setCustomServiceName(service_name)
    .setDeploymentName(deployment_name)
    .setApiType("responses")
    .setPromptTemplate("{question}")
    .setTools([weather_tool])
    .setParallelToolCalls(False)
    .setToolCallsCol("tool_calls")
    .setResponseIdCol("response_id")
    .setOutputCol("answer")
)

asked = prompt.transform(questions).cache()  # Cache this paid pass before reusing it.
asked.select("question", "answer", "tool_calls").show(truncate=False)
```

## Run the tools

A tool result needs the `call_id` of the call it answers and an `output`. The output can be a string, a struct, a map, or a number; anything other than a string is sent as JSON. An optional `status` field is forwarded and other fields are ignored, so `call.withField("output", ...)` also works.

This stand-in weather service parses the arguments with a fixed schema and runs only the declared `get_weather` tool. Replace it with a lookup table join or a call to your own service.


```python
def get_weather(call):
    city = F.from_json(call["arguments"], "city STRING")["city"]
    temperature = F.when(city == "Seattle", 20).when(city == "Boston", 24)
    return F.struct(
        call["call_id"].alias("call_id"),
        F.struct(city.alias("city"), temperature.alias("temperatureC")).alias("output"),
    )


weather_calls = F.filter("tool_calls", lambda call: call["name"] == "get_weather")
results = asked.withColumn("tool_results", F.transform(weather_calls, get_weather))
```

## Pass 2: send the results back

Set `previousResponseIdCol` to the column that holds the response ids and `toolResultsCol` to the results. Both columns can be the same as the first pass's output columns: the stage reads the previous id and writes the new one in place. Tools are not remembered between requests, so the stage sends them again.

Rows whose results are null or empty send no request and keep their existing `answer`, `tool_calls`, and `response_id` values, so you can pass the whole DataFrame back. If the model asks for another tool, `tool_calls` is filled again: run the tools and call `transform` once more.


```python
answered = (
    prompt.setPreviousResponseIdCol("response_id")
    .setToolResultsCol("tool_results")
    .transform(results)
    .cache()
)
answered.select("question", "answer", "tool_calls").show(truncate=False)
```

## Advanced: the lower-level stages

`OpenAIResponses` and `OpenAIChatCompletion` keep the raw response struct in `outputCol` and add the same tool-calls column whenever tools are set. `OpenAIResponses` continues a turn with `toolResultsCol` plus `previousResponseIdCol` or `conversation`. For a stateless turn with `store=False`, add `replayItemsCol` to the first pass, then send the original messages, that column as `inputItemsCol`, and the tool results. `OpenAIChatCompletion` accepts assistant messages with `tool_calls` and `tool` messages with `tool_call_id` in `messagesCol`.


```python
answered.unpersist()
asked.unpersist()
```
