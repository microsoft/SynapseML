---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 4
timestamp: "2026-12-17T06:31:52Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "ce393184ca2b23279ab06c11d8e2f6fd57f23c3b9c2fdd93b525472336de7d5d"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-4-gemini-4-neon-ready-43-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified `DocumentTranslator` parameter inheritance and Python wrapper/stub codegen in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`.
- [x] Verified Markdown and HTML style-stripping regex logic and call sites in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`.
- [x] Verified release JSON depth/encoding checks and legacy OSS Maven ledger migration and repository validation in `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `scripts/release/release_ops.py`, `scripts/release/test_release_ops.py`, and `scripts/release/verify_release.py`.
- [x] Verified Scala/Python stage fixes, Fabric runtime mapping, and CI snapshot isolation in `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, `project/ReleaseVersion.scala`, and `pipeline.yaml`.
- [x] Verified geospatial notebook schema alignment, website install/doc references, version-bump preservation, and GitHub Actions SHA pins across `docs/`, `website/`, `scripts/bump-version.py`, and `.github/workflows/`.

## Issues

### Issue 1: Duplicate setServiceName definitions in generated DocumentTranslator wrapper and stub
- **Severity**: Medium
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala
- **Line(s)**: 162-177
- **Description**: `DocumentTranslator` mixes in `HasServiceName`, which defines `serviceName` as a `Param[String]`. `Wrappable.pythonClass()` emits `def setServiceName` from `pyParamsSetters` and emits a second `def setServiceName` from `pyAdditionalMethods`. `Wrappable.pythonStubClass()` emits `def setServiceName(self: _T, value: str) -> _T: ...` from `paramSetters` and emits an identical second declaration from `pyStubAdditionalMethods` because `pyStubAdditionalMethods` deduplicates only within `pyAdditionalMethods`.
- **Risk**: Code generation writes a shadowed duplicate `setServiceName` method to `DocumentTranslator.py` and duplicate non-overloaded `setServiceName` declarations to `DocumentTranslator.pyi`. Static type checkers such as mypy (`no-redef`) and pyright (`reportRedeclaration`) reject the generated `.pyi` stub, and Python linters flag the redefinition (`F811`).
- **Suggested Fix**: Remove the `pyAdditionalMethods` override in `DocumentTranslator.scala`. Override `protected def pyParamSetter(p: Param[_]): String` to emit the custom `setServiceName` implementation when `p.name == serviceName.name` and delegate other parameters to `super.pyParamSetter(p)`, matching `OpenAIPrompt.scala` and `ContentUnderstandingParams.scala`.

### Issue 2: Fenced-code regex in strip_html_styles consumes trailing HTML to end of cell
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18-20
- **Description**: `_MARKDOWN` matches backtick fences with `(?P<fence>(?P<marker>[`~])(?P=marker){2,})[^\n]*\n`, which permits backticks in backtick-fence info strings. It also places `^{_CONTAINERS}[ \t]*` before the indented-code branch without limiting top-level indentation to three spaces. A line that starts with a triple-backtick inline code span (such as ```` ```code``` ````) or a four-space indented fence opening (such as ````     ```python ````) matches as an unclosed code fence and consumes all remaining text to `\Z`.
- **Risk**: `strip_html_styles` skips `<style>` elements and `style="..."` attributes in all rendered HTML after the matched line. Unstripped inline HTML styles break Docusaurus MDX compilation.
- **Suggested Fix**: Split backtick and tilde fence alternatives so backtick info strings forbid backticks (`[^`\n]*\n`). Restrict opening-fence indentation to at most three spaces (` {0,3}`) when no list container precedes the fence. Add regression tests in `tools/ci/tests/test_website_doctest.py` for line-start triple-backtick inline code spans and four-space indented fence openings followed by styled HTML.

### Issue 3: Indented-line and inline-code branches in strip_html_styles skip valid rendered HTML
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 21-24
- **Description**: Line 21 matches `^{_QUOTES}(?: {4}| {0,3}\t)[^\n]*` on any line with four leading spaces or a tab, including lines inside a multiline HTML block such as `<div>\n    <img style="width: 50%"/>\n</div>`. Line 22 matches inline backtick spans with `.*?` under `re.DOTALL` without handling backslash-escaped backticks (`` \` ``) or stopping at blank lines. An escaped or unmatched backtick pairs with a backtick in a later paragraph and skips rendered HTML between them.
- **Risk**: `strip_html_styles` leaves `style="..."` attributes and `<style>` blocks intact in indented multiline HTML and between paragraphs containing an escaped or unmatched backtick. Unstripped styles fail Docusaurus MDX rendering.
- **Suggested Fix**: Restrict indented code blocks to start only at document start or after a blank line (or quote-prefixed blank line) instead of matching arbitrary indented lines. Exclude escaped backticks before inline code delimiters and forbid blank-line paragraph breaks inside inline code spans (`(?:(?!\n[ \t]*\n).)*?`). Add regression tests in `tools/ci/tests/test_website_doctest.py` for indented multiline HTML and escaped or cross-paragraph backticks.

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