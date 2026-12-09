# PR 2626 Option A review 1

- **Reviewer:** independent, read-only `code-review` agent in GitHub Copilot CLI
- **Scope:** the Option A changes (one-stage tool round trip) on top of
  `1e316d38d8`, reviewed against the approved Option A specification
- **Outcome:** one finding (medium); resolved below

## Reviewer report

### Issue: A continuation crashes when an output column differs from the configured name only in letter case

**File:** `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptTools.scala`
(`toolTurn` and `restoreOutputs`)

**Severity:** Medium

**Problem:** `toolTurn` finds the existing output columns (`outputCol`,
`errorCol`, `toolCallsCol`, `usageCol`, `responseIdCol`) without regard to case.
It then keeps the input's own spelling in `field.name`. Later steps write these
columns under the configured names: `generateText`, `addPromptMessages` and the
inner service's `withToolCalls` all call `withColumn(configuredName)`. Spark's
`withColumn` replaces a column that matches case-insensitively and gives it the
new name.

So by the time `restoreOutputs` runs, the input's spelling is gone. Its
exact-name lookup `frame.schema(field.name)` throws. Any `toolResultsCol` pass
fails like this when an existing output column differs from the stage's
configured name only in case, for both API types. One way this happens is
resuming from stored first-pass output: the default names are camelCase, such
as `OpenAIPrompt_<uid>_toolCalls`, and a store that lowercases column names
breaks them.

`transformSchema` resolves these names the same case-insensitive way and
succeeds, so `transformSchema` and `transform` disagree for this input. The rest
of the new code is case-insensitive (`findField`, `resolvedColumnName`), so this
is a gap rather than a deliberate rule.

**Evidence:** The reviewer ran the current classes in a Spark REPL. The input
was `city, Answer, tool_calls, tool_results`, and the chat stage had
`setOutputCol("answer")`, `setToolCallsCol("tool_calls")` and
`setToolResultsCol("tool_results")`:

- `transformSchema` returned
  `Success(struct<city, answer, tool_calls, tool_results, ..._error>)`.
- `transform` threw `java.lang.IllegalArgumentException: Answer does not exist.
  Available: city, answer, tool_calls, tool_results,
  OpenAIPrompt_..._hasToolResults, OpenAIPrompt_..._previous_Answer, ...`.

No test covered an existing output column whose case differs from the
configured name.

**Suggested fix:** Keep the configured name with each saved field, or resolve
the column again with `OpenAIColumnUtils.findField(frame.schema, field.name)`
before reading and replacing it in `restoreOutputs`. Add a test with
differently cased output columns.

Nothing else significant turned up. The reviewer also checked in the same REPL
that column order matches `transformSchema` in each first-pass and
continuation case traced, and that with `dropPrompt=false` the Chat
continuation's message type from `transformSchema` equals the runtime type,
ignoring nullability.

## Resolution

- **What changed:** `restoreOutputs` resolves each saved output column in the
  result case-insensitively with `OpenAIColumnUtils.findField` and reads and
  replaces it under the name the stage wrote. Rows without tool results still
  get their previous values back.
- **Why:** the stage writes its configured column names, so a continuation pass
  must not depend on the input's spelling. This keeps `transform` consistent
  with `transformSchema`.
- **How verified:** the new test "a continuation pass resolves existing output
  columns case-insensitively" in `OpenAIChatCompletionToolsIntegrationSuite`
  passes input columns `Answer` and `TOOL_CALLS` to a stage configured with
  `answer` and `tool_calls`. It checks that the output schema equals
  `transformSchema`, that the tool row gets its final answer, that the text row
  keeps its answer, and that only one request is sent. With the fix, the seven
  tool suites pass (72 tests, 0 failures, including the credential-gated live
  suite), and Scala style reports 0 errors.
- **Files:** `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptTools.scala`,
  `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsIntegrationSuite.scala`
