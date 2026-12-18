---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 3
timestamp: "2026-12-18T18:55:11Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "52d497188d158c945d8c07796c4c8ce6b7873a5e49abebaa1e798043a59c8cde"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-3-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python UID-default codegen, transfer, and override paths in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptPythonOverrides.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPython.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`.
- [x] Inspected website Markdown style stripping and its tests in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`.
- [x] Inspected `DocumentTranslator.pyParamSetter` and its bridge tests in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala` and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`.
- [x] Inspected Fabric workspace runtime alignment and snapshot version validation in `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricTestConstants.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNotebookTests.scala`, and `project/ReleaseVersion.scala`.
- [x] Inspected release state migration, build validation, evidence verification, and JSON depth checks in `scripts/release/release_ops.py`, `scripts/release/release_config.py`, and `scripts/release/test_release_ops.py`.
- [x] Inspected CI wheel packaging, version checks, and `UnicodeNormalize` validation in `pipeline.yaml`, `build.sbt`, `sonatype.sbt`, `tools/ci/get_python_version.sh`, `tools/ci/tests/test_pipeline_yaml.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`.

## Issues

### Issue 1: `OpenAIPrompt` `setParams` writes `None` into `_paramMap` for UID-defaulted `Optional[str]` parameters
- **Severity**: Medium
- **File**: `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptPythonOverrides.scala`
- **Line(s)**: 206-248
- **Description**: `Wrappable.pyParamArg` and `Wrappable.pyStubParamArgs` (`core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, lines 166-178 and 332-344) now generate `=None` defaults and `Optional[str] = ...` stubs in both `__init__` and `setParams` for UID-defaulted parameters. On `OpenAIPrompt` and its subclasses (`AIPrompt`, `AISystemOne`, `OpenAIDecisions`), `outputCol`, `errorCol`, and `responseIdCol` use UID defaults (`OpenAIPrompt.scala`, lines 95 and 283-284). Ordinary stages delegate `setParams` to PySpark's `Params._set`, which ignores `None` values, and `OpenAIPrompt.__init__` passes `skip_none=True`. In contrast, `OpenAIPromptPythonOverrides._set_params_atomically` skips `typeConverter` when `value is None`, then assigns `converted[p] = value` and runs `self._paramMap.update(converted)` for non-service parameters.
- **Risk**: Calling `setParams(outputCol=None)`, `setParams(errorCol=None)`, or `setParams(responseIdCol=None)` on `OpenAIPrompt` or `AIPrompt` stores `None` in `self._paramMap` and overrides the runtime UID default or existing column name. The getter returns `None`, which violates the generated `-> str` stub. Parameter transfer (`_transfer_params_to_java`) then sends Java `null` to `java_param.w(...)` via `_mml_py2java` and breaks JVM column validation during `transform`, `transformSchema`, or `save`.
- **Suggested Fix**: Guard the non-service assignment in `OpenAIPromptPythonOverrides._set_params_atomically` so it writes `converted[p] = value` only when `value is not None`. Add a Python test in `cognitive/src/test/python/synapsemltest/services/openai/test_OpenAIPromptParams.py` that calls `setParams(outputCol=None, errorCol=None, responseIdCol=None)` and verifies that `_paramMap` stays unchanged and the UID defaults remain active.

### Issue 2: `strip_html_styles` misparses single-line backtick spans, indented fence text, and indented HTML blocks
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 15-24
- **Description**: The `_MARKDOWN` regular expression contains three tokenization defects. First, the fence alternative allows backticks in the opening line (`[^\n]*\n`), so a single-line inline code span with three or more backticks at the start of a line, list item, or blockquote (for example, ```` ```<b style="color: red">``` ````) matches as an opening fenced code block instead of an inline code span. Second, the fence alternative accepts arbitrary `[ \t]*` indentation and precedes the indented-code alternative, so a 4-space-indented code line that starts with ```` ``` ```` or `~~~` opens an unclosed fence instead of matching as indented code. Third, the indented-code alternative (`^{_QUOTES}(?: {4}| {0,3}\t)[^\n]*`) matches 4-space- or tab-indented lines inside raw HTML blocks (for example, `<div>\n    <p style="color: red">Text</p>\n</div>`) without requiring a preceding blank line.
- **Risk**: A single-line triple-backtick span or 4-space-indented fence text swallows all subsequent HTML in the cell until EOF or until a later bare closing fence. Unstripped `style="..."` or `<style>` tags remain in exported Markdown and fail Docusaurus MDX compilation. When a later untagged code block follows a single-line triple-backtick span, its opening fence closes the bogus block and its code body becomes prose, so `strip_html_styles` corrupts `style="..."` inside the Python or HTML code sample. Indented HTML lines inside raw HTML blocks keep inline `style="..."` attributes and fail MDX compilation.
- **Suggested Fix**: Split backtick and tilde fences in `_MARKDOWN` so backtick opening lines reject backticks in the info string (`[^\n`]*\n`). Restrict top-level fence indentation to ` {0,3}` so 4-space-indented lines match indented code instead of fences. Match indented code blocks only at start-of-input or after a blank line, not inside raw HTML blocks or immediately after non-blank lines. Add regression tests for all three patterns in `tools/ci/tests/test_website_doctest.py`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Intermediate experiment only

The original findings refer to `24d8612cbc5fd0a57c24d3bafb076fff631a3ec8`.
`tools/docgen/docgen/website_markdown.py` now distinguishes indented code
from HTML in a block. It recognizes CRLF closing fences and inline spans
with three backticks. Five new cases failed before the fix.
All 19 tests in `tools/ci/tests/test_website_doctest.py` passed after it.
Five notebook exports passed, and all 643 existing Markdown cells in 63
notebooks retained the same output.

No change to `OpenAIPromptPythonOverrides.scala`: the proposed change
would discard an explicit argument. PySpark 3.5, 4.0 and 4.1 `Params._set`
skip conversion for `None` but assign it to `_paramMap`. The override
already follows that behavior. Omission and constructor defaults remain
distinct from explicit `setParams` values. `clear` restores the default.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
