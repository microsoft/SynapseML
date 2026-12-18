---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 3
timestamp: "2026-12-17T06:30:15Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "55ab845a896fa0b419decdadad045d35aa73daaccdbe6969483e92f5e8a33010"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-3-gemini-4-neon-ready-43-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala` against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, and sibling `pyParamSetter` overrides (`ContentUnderstandingParams.scala`, `OpenAIToolParams.scala`, `OpenAIPromptPythonOverrides.scala`).
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` for Markdown fence, CRLF, inline code span, and multiline HTML edge cases.
- [x] Audited `scripts/release/release_ops.py`, `scripts/release/release_config.py`, `scripts/release/test_release_ops.py`, and `scripts/release/test_release_config.py` for legacy OSS Maven ledger migration, build adoption, optional GitHub `repository.name`, and JSON depth-guard boundaries.
- [x] Audited `project/ReleaseVersion.scala`, `pipeline.yaml`, `tools/ci/get_sbt_version.sh`, `tools/ci/get_python_version.sh`, `tools/docker/demo/Dockerfile`, and `tools/docker/demo/README.md` for snapshot isolation and shell/input validation edge cases.
- [x] Audited `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, and modified notebooks.
- [ ] Local test execution skipped in read-only review mode; relied on caller-supplied validation evidence (59 Node 24 PR-preview tests passed with no skips, and 115 pipeline/SBT checks passed on unchanged CI source).

## Issues

### Issue 1: Duplicate `setServiceName` generated in Python wrapper and `.pyi` stub
- **Severity**: Medium
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala
- **Line(s)**: 162-175
- **Description**: `DocumentTranslator` mixes in `HasServiceName`, which declares `serviceName` as a stage `Param[String]`. `Wrappable.pythonClass` and `Wrappable.pythonStubClass` already emit `def setServiceName` from `thisStage.params`. Adding `def setServiceName` to `pyAdditionalMethods` causes codegen to emit two `def setServiceName` definitions inside `class DocumentTranslator` in both `DocumentTranslator.py` and `DocumentTranslator.pyi`. `Wrappable.pyStubAdditionalMethods` deduplicates only within `pyAdditionalMethods`, not against `paramSetters`.
- **Risk**: Generated `DocumentTranslator.pyi` contains two unannotated `def setServiceName` declarations in one class body. Static type checkers (`mypy` `no-redef`, `pyright` `reportRedeclaration`) and Python linters (`F811`) reject the generated wrapper and stub.
- **Suggested Fix**: Override `protected def pyParamSetter(p: Param[_]): String` for `p.name == "serviceName"` (matching `ContentUnderstandingParams.scala` and `OpenAIToolParams.scala`) and remove `setServiceName` from `pyAdditionalMethods`.

### Issue 2: `DocumentTranslator.setServiceName(None)` and `setParams(serviceName=None)` corrupt `url`
- **Severity**: Medium
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala
- **Line(s)**: 165-173
- **Description**: `serviceName` is an ordinary `Param[String]`, not a `ServiceParam`. `DocumentTranslator.setParams(serviceName=None)` invokes `self.setServiceName(None)` because `pySetParamsFunc` calls `_set_params_via_setters` with `skip_none=False`. The custom setter calls `self._java_obj.setServiceName(None)` before `self._set(serviceName=value)`. Scala `DocumentTranslator.setServiceName(null)` stores `null` and sets JVM `url` to `https://null.cognitiveservices.azure.com//translator/text/batch/v1.0/batches`. PySpark `self._set(serviceName=None)` ignores `None`, and `self._set(url=self._java_obj.getUrl())` writes that invalid URL into the Python `ParamMap`.
- **Risk**: Calling `setParams(serviceName=None)` or `setServiceName(None)` breaks PySpark's ordinary-`None` no-op contract, overwrites a valid `url`, and leaves JVM and Python `serviceName` state out of sync. Passing a non-string value also fails inside Py4J before PySpark type conversion runs.
- **Suggested Fix**: Return `self` immediately when `value is None`. Validate and convert `value` with `self._set(serviceName=value)` (or `self.serviceName.typeConverter(value)`) before calling `self._java_obj.setServiceName(value)` and updating `url`. Add unit tests for `setParams(serviceName=None)`, `setServiceName(None)`, and invalid non-string input in `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`.

### Issue 3: Markdown fence regex fails on CRLF endings and line-start triple-backtick code spans
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-20
- **Description**: Two boundary defects exist in the `_MARKDOWN` fenced-code branch. First, line 20 matches closing fences with `[ \t]*$` under `re.MULTILINE`. In Python `re`, `$` does not match before `\r`, so a closing fence ending in `\r\n` fails to match and falls through to `|\Z`, consuming the rest of the Markdown cell as code. Second, line 19 matches fence info strings with `[^\n]*\n`, which permits backticks. Under CommonMark §4.5, backtick fence info strings forbid backticks, so a line starting with an inline code span such as ```` ```code``` ```` opens an unclosed fence that swallows the remainder of the cell.
- **Risk**: Any `<style>` block or HTML `style="..."` attribute after a CRLF fenced code block or a line-start triple-backtick inline span stays unstripped in generated website Markdown and breaks Docusaurus MDX v3 builds.
- **Suggested Fix**: Match optional carriage return before `$` on closing fences (`[ \t]*\r?$`). Split backtick and tilde fences so backtick fence info strings forbid backticks (`[^`\n]*\n`). Add CRLF and line-start inline triple-backtick regression tests in `tools/ci/tests/test_website_doctest.py`.

### Issue 4: Unconditional indented-line branch skips indented HTML inside multiline HTML blocks
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 21
- **Description**: Line 21 matches every line starting with four spaces or a tab (`rf"|^{_QUOTES}(?: {{4}}| {{0,3}}\t)[^\n]*"`) as Markdown code, regardless of the preceding line. Under CommonMark §4.4, an indented code block starts only at the start of a block or after a blank line and cannot interrupt an HTML block or paragraph. Indented child elements inside a multiline HTML block in a Markdown cell (for example `<div>\n    <img style="width: 50%"/>\n</div>` or indented `<table>` rows) match line 21 and bypass HTML style stripping.
- **Risk**: Multiline HTML blocks with 4-space- or tab-indented child tags in notebook Markdown cells retain `<style>` elements or string `style="..."` attributes in exported pages and fail Docusaurus MDX v3 compilation.
- **Suggested Fix**: Match indented code blocks only at the start of input or after a blank line (including blank blockquote lines), consuming consecutive indented continuation lines together. Add a test for 4-space- and tab-indented tags inside a multiline HTML block in `tools/ci/tests/test_website_doctest.py`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending