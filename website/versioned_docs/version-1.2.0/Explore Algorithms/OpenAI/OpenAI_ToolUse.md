---
title: OpenAI_ToolUse
hide_title: true
status: stable
---
# Azure OpenAI tool calling for big data

Tool calling lets an OpenAI model ask your application to run a trusted function, such as a weather lookup, before it answers. With SynapseML, one `OpenAIPrompt` stage handles the whole round trip for a DataFrame of prompts:

1. **Ask.** Rows the model can answer directly get text in `outputCol`. Rows that need a tool get the requested calls in a `tool_calls` column.
2. **Run the tools** with ordinary Python or Spark code. SynapseML never runs your functions.
3. **Answer.** Call the same stage again with `setToolResultsCol`. Rows with results get their final answer; the other rows are passed through unchanged without a request.

This tutorial shows the flow with the Responses API and with Chat Completions.

## Prerequisites and notebook import

You need an Azure OpenAI resource, a tool-capable model deployment, and Spark with SynapseML installed. The examples use a `gpt-6-luna` deployment; replace it with a compatible deployment available in your resource.

- [Download this notebook](https://github.com/microsoft/SynapseML/blob/master/docs/Explore%20Algorithms/OpenAI/OpenAI_ToolUse.ipynb) by selecting **Raw** and saving the file.
- Import it into [Synapse Analytics](https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-development-using-notebooks), [Azure Databricks](https://learn.microsoft.com/azure/databricks/notebooks/notebooks-manage), or [Microsoft Fabric](https://learn.microsoft.com/fabric/data-engineering/how-to-use-notebook).
- Follow the [SynapseML installation guide](https://microsoft.github.io/SynapseML/docs/Get%20Started/Install%20SynapseML/) for your Spark environment.

## Configure Azure OpenAI

Fill in the service and deployment names for your resource. The secret helper is convenient in Microsoft-hosted notebook environments; replace it with your normal secret-management integration when needed.


```python
import json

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

## Safety and execution semantics

- **SynapseML never runs your tools.** It sends the tool definitions, returns the calls the model asks for, and sends back the results you provide.
- **Tool definitions are trusted configuration.** Do not build `tools` or `toolsCol` from untrusted row data: hosted or MCP tools can cause provider-side network access and cost.
- **Model-produced arguments are untrusted.** Parse them with a fixed schema, run only the tools you declared, and bound the size of every result.
- **Spark plus HTTP is at-least-once.** Task retries, speculation, executor loss, or recomputing an uncached lineage can repeat paid requests. Cache or checkpoint each pass before reusing it, disable speculation around paid stages, and make external side effects idempotent by `call_id`.

## Define a tool and sample questions

SynapseML accepts the flat function-tool definition below for both APIs and converts it to each API's wire format. Strict schemas must list every property in `required` and set `additionalProperties=False` on every object. Azure OpenAI rejects parallel tool calls with strict function schemas, so both examples turn them off.

The first question needs the weather tool; the second one does not.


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

## Run tools with ordinary Python

The `tool_calls` column holds an array of `STRUCT<call_id, name, arguments>` per row, or null when the model answered in text. The UDF below turns those calls into tool results:

- It runs only the functions listed in `tools_by_name`, so the model cannot call anything else.
- It parses `arguments` as JSON and reports bad arguments back to the model instead of failing the job.
- Each result keeps the call's `call_id`. Its `output` here is a JSON string; structs, maps, and numbers also work and are sent as JSON.

Replace `get_weather` with a call to your own service. Make functions with side effects idempotent by `call_id`, because Spark can retry tasks.


```python
def get_weather(city):
    # Stand-in for a weather service.
    temperatures = {"Seattle": 20, "Boston": 24}
    return {"city": city, "temperatureC": temperatures.get(city)}


tools_by_name = {"get_weather": get_weather}


@F.udf("array<struct<call_id:string,output:string>>")
def run_tools(tool_calls):
    if tool_calls is None:
        return None
    results = []
    for call in tool_calls:
        tool = tools_by_name.get(call["name"])
        try:
            if tool is None:
                raise ValueError(f"unknown tool {call['name']}")
            output = tool(**json.loads(call["arguments"]))
        except Exception as error:
            output = {"error": str(error)}
        results.append((call["call_id"], json.dumps(output)[:4000]))
    return results
```

## Responses API

The first pass sends the questions with the tool. With `apiType="responses"` and tools, the stage stores each response (`store=True`) and writes its id to `responseIdCol`.


```python
responses_prompt = (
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

responses_asked = responses_prompt.transform(questions).cache()
responses_asked.select("question", "answer", "tool_calls").show(truncate=False)
```

The second pass sends each row's tool results with `previous_response_id`, which carries the rest of the conversation. `previousResponseIdCol` can be the same column as `responseIdCol`: the stage reads the old id and writes the new one. Rows without results send no request and keep their answer.


```python
responses_answered = (
    responses_prompt.setPreviousResponseIdCol("response_id")
    .setToolResultsCol("tool_results")
    .transform(responses_asked.withColumn("tool_results", run_tools("tool_calls")))
    .cache()
)
responses_answered.select("question", "answer", "tool_calls").show(truncate=False)
```

If the model asks for another tool, `tool_calls` is filled again. Repeat the second pass until no row has tool calls, with a limit on the number of rounds. Each round is cached and counted before the previous round is released, so earlier paid requests are not sent again:


```python
current = responses_answered
for _ in range(3):
    if current.where(F.col("tool_calls").isNotNull()).isEmpty():
        break
    previous = current
    current = responses_prompt.transform(
        previous.withColumn("tool_results", run_tools("tool_calls"))
    ).cache()
    current.count()  # Materialize this round before releasing the previous one.
    if previous is not responses_answered:
        previous.unpersist()
current.select("question", "answer").show(truncate=False)
```

## Chat Completions API

The same two passes work with `apiType="chat_completions"`. Chat Completions has no stored responses, so the second pass rebuilds the conversation itself: the system prompt, the rendered prompt, the assistant message with the calls from the `tool_calls` column, and one tool message per result. Keep `tool_calls` in the DataFrame you pass back. Only the latest tool round is rebuilt, so use the Responses API when a question needs several rounds of tools.

Reasoning deployments such as `gpt-6-luna` accept function tools on Chat Completions only with `reasoning_effort="none"`; other values return HTTP 400.


```python
chat_prompt = (
    OpenAIPrompt()
    .setSubscriptionKey(key)
    .setCustomServiceName(service_name)
    .setDeploymentName(deployment_name)
    .setApiType("chat_completions")
    .setReasoningEffort("none")
    .setPromptTemplate("{question}")
    .setTools([weather_tool])
    .setParallelToolCalls(False)
    .setToolCallsCol("tool_calls")
    .setOutputCol("answer")
)

chat_asked = chat_prompt.transform(questions).cache()
chat_asked.select("question", "answer", "tool_calls").show(truncate=False)

chat_answered = (
    chat_prompt.setToolResultsCol("tool_results")
    .transform(chat_asked.withColumn("tool_results", run_tools("tool_calls")))
    .cache()
)
chat_answered.select("question", "answer").show(truncate=False)
```

## Advanced: the lower-level stages

`OpenAIResponses` and `OpenAIChatCompletion` keep the raw response struct in `outputCol` and add the same tool-calls column whenever tools are set. `OpenAIResponses` continues a turn with `toolResultsCol` plus `previousResponseIdCol` or `conversation`. For a stateless turn with `store=False`, add `replayItemsCol` to the first pass, then send the original messages, that column as `inputItemsCol`, and the tool results. `OpenAIChatCompletion` accepts assistant messages with `tool_calls` and `tool` messages with `tool_call_id` in `messagesCol`.

## Clean up cached passes


```python
for df in [responses_asked, responses_answered, current, chat_asked, chat_answered]:
    df.unpersist()
```

## Production checklist

- Keep tool definitions in trusted pipeline configuration; do not accept hosted or MCP tool definitions from untrusted rows.
- Parse and validate every model-produced argument, and run only declared tools.
- Make external effects idempotent by `call_id`, and store enough state to resume after executor or driver failure.
- Cache or checkpoint every paid pass before branching or displaying it more than once.
- Bound tool-result size and avoid returning secrets, credentials, or unnecessary source data.
- Inspect the stage's `errorCol` and route failed rows explicitly.

For a shorter version of the Responses flow, see [Quickstart - OpenAI Responses Tool Calling](../Quickstart%20-%20OpenAI%20Responses%20Tool%20Calling).
