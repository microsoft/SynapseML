# PR 2626 Option A review 2

- **Reviewer:** independent, read-only `code-review` agent in GitHub Copilot CLI
- **Scope:** the follow-up commits after the Option A redesign,
  `37f312691f..ad8039fb25`: `b893059fab` (Copilot review fixes), `ef04e4e252`
  (Azure Pipelines fixes) and `ad8039fb25` (context and exact-name column
  checks)
- **Outcome:** one finding (medium); resolved below

## Reviewer report

### Issue: Responses answer text can now come from a reasoning item's raw chain of thought

**File:** `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIResponses.scala`
(`getOutputMessageText`, changed in `ef04e4e252`)

**Severity:** Medium

**Problem:** `getOutputMessageText` returns the first text of the last output
item that has any text, whatever the item's type. Master read only the last
output item, and `37f312691f` read only `message` items. Reasoning items from
gpt-oss-style models carry raw chain of thought in
`content: [{"type":"reasoning_text","text":...}]`, which parses into the same
`content.text` field. As a result, the reasoning text can end up in the answer
column. `OpenAIPrompt.generateText` writes the result to `outputCol` and does
not clear it when an error is set.

Both failing cases need an endpoint that returns reasoning `content`, such as
gpt-oss behind an OpenAI-compatible `/v1` URL. OpenAI and Azure OpenAI models
that return only reasoning summaries are not affected.

1. **With tools (a regression against both master and `37f312691f`):** the
   first-pass output is `[reasoning(content: reasoning_text), function_call]`.
   - Master and `37f312691f` return null.
   - `ad8039fb25` returns the chain-of-thought sentence.
   - `isContentFiltered` returns false because a function call is present, so
     the tool-requesting row looks answered with no error.
   - On the `toolResultsCol` pass, rows without results keep that value as
     their answer.
2. **Without tools (a change from master):** the output is
   `[reasoning(content: reasoning_text), message(status: content_filter, content: null)]`.
   This is the shape of the existing test "Responses content filtering uses the
   last output item status reason", plus reasoning content.
   - Master returns a null answer with the `content_filter` error.
   - `ad8039fb25` returns the raw reasoning text next to the `content_filter`
     error.
   - A final message whose only content part is a refusal behaves the same way.

**Evidence:** The reviewer traced the expression for both payloads. For the
reasoning item, the item's texts are the reasoning sentence. For the
`function_call` item or the filtered message, `content` is null, so there are
no texts. The expression therefore returns the reasoning text, while master's
last-item expression returns null for both payloads. Every Responses fixture
in the test suites used `"content": null` for reasoning items, so no test
covered this. The reviewer did not run it.

**Suggested fix:** Read only message output text. One option is to keep only
content parts whose `type` is null or `output_text`; the content part's `type`
exists in both the public `ResponsesModelResponse` schema and the stage's
response schema. The other is to restore the item-type filter and switch the
narrow-schema tests to the stage's real response type. Either way, add tests
with a reasoning item that carries `content`, placed before a `function_call`
and before a filtered or refusal message, and expect null in both.

The reviewer found no other high-confidence issues in
`37f312691f..ad8039fb25`.

## Resolution

- **What changed:** the answer column and the content-filter check now choose
  the answer item the same way. Without tools, it is the last output item,
  exactly as on master. With tools, it is the last `message` item; an item
  without a `type` counts as a message. Text that accompanies tool calls is
  kept, and reasoning content is never the answer. A reply with only reasoning
  content, for example one cut off by `max_output_tokens`, now reports that
  reason as an error instead of a null answer with no error.
- **Why:** raw reasoning must never become the answer, and users who don't set
  tools must keep master's behavior. The item-type filter needs the output
  item's `type` field. The stage's real response schema always has it, and tool
  calls only come back when tools are set, so the filter applies only then, and
  master's narrow-schema tests stay unchanged. Keeping only `output_text`
  content parts was not used. It would also change master's results for
  endpoints that use other part types, and it would still take text from an
  earlier message when the last message was filtered.
- **How verified:**
  - The new test "OpenAIPrompt never returns reasoning content as the answer"
    in `OpenAIResponsesToolsIntegrationSuite` drives `OpenAIPrompt` against a
    local stub server that returns gpt-oss-style reasoning content.
    - With tools, the tool-call row has no answer, its tool call, and no error.
      The reasoning-only row reports `max_output_tokens`.
    - Without tools, the filtered reply has no answer and reports
      `content_filter`, as on master.
  - Before the fix, the new test failed with
    `"I should call get_weather." did not equal null`. After the fix, it
    passes.
  - The unit test for text next to tool calls now sets tools, as production
    does whenever tool calls come back.
  - Test results with the fix:
    - `OpenAIPromptToolsSuite`: 14 tests passed.
    - `OpenAIResponsesToolsSuite`, `OpenAIResponsesToolsIntegrationSuite` and
      the credential-gated `OpenAIToolsLiveSuite`: 39 tests passed. The live
      suite ran its four real round trips against `gpt-6-luna`.
    - Master's six narrow-schema text and content-filter tests in
      `OpenAIResponsesSuite`: passed.
    - Scala style: 0 errors.
- **Files:**
  `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIResponses.scala`,
  `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIToolUtils.scala`,
  `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIResponsesToolsIntegrationSuite.scala`,
  `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIResponsesToolsSuite.scala`
