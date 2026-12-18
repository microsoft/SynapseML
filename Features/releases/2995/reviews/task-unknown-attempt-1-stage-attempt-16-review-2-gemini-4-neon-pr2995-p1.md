---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 16
round: 2
timestamp: "2026-12-18T19:53:12Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "c75ebe95a2716a76aaf80982523473046aa327a2598f096d1a39c5823a8619e8"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-16-review-2-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited UID-derived default codegen and runtime hydration across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`; verified `setParams(None)` retains standard PySpark behavior (`skip_none=False`) and checked all `Wrappable` subclass `uid` forwarding and codegen overrides (`ContentUnderstandingParams.scala`, `AIPromptPython.scala`, `OpenAIPromptPythonOverrides.scala`).
- [x] Audited Fabric snapshot isolation and `InternalCompat` Python wheel packaging/verification across `project/ReleaseVersion.scala`, `build.sbt`, `project/build.scala`, `project/CodegenPlugin.scala`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Audited the Markdown/HTML docgen filter and tests across `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, and `.github/workflows/website-deploy.yml`.
- [x] Audited Docusaurus archive link selection, 1.2.1 install metadata, and updated guides/notebooks across `website/src/theme/DocumentationTable/index.js`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versions.json`, `website/test/documentationTable.test.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `README.md`, `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Use with MLFlow/Overview.md`, `docs/Deploy Models/Overview.md`, and `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`.

## Issues

### Issue 1: Markdown block scanner splits CommonMark HTML blocks across code chunks
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 29-63, 76-80
- **Description**: `_code_lines` tracks Markdown containers, fences, and indented code, but does not track CommonMark Type 1 (`<style>...</style>`) or Type 2 (`<!--...-->`) HTML blocks. `strip_html_styles` groups lines by the `code` flag and runs `_INLINE` on each non-code chunk separately. A blank line followed by a four-space-indented CSS rule inside `<style>...</style>` marks that CSS line as code and splits `<style>` and `</style>` into different chunks so `_INLINE` fails to match. A fence delimiter inside a multi-line HTML comment (`<!--\n```html\n-->`) sets `fence` and marks all subsequent rendered HTML in the cell as code.
- **Risk**: `strip_html_styles` leaves raw `<style>` blocks and inline `style="..."` attributes in exported website Markdown. Docusaurus MDX compilation rejects raw CSS braces and string `style` attributes as invalid JSX.
- **Suggested Fix**: Track CommonMark `<style` and `<!--` HTML block state in `_code_lines` before checking fences and indented code. Emit all lines of an active `<style>...</style>` or `<!--...-->` block with `code=False` until the matching closing delimiter appears, and clear that HTML block state only when its enclosing container exits. Add regression tests in `tools/ci/tests/test_website_doctest.py` for multi-line `<style>` blocks with blank and indented lines and for multi-line HTML comments containing fence delimiters.

### Issue 2: Shared Wrappable UID handling leaves duplicate `_resetUid` calls and parallel UID-default overrides
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPython.scala`
- **Line(s)**: `Wrappable.scala:166-185, 515-518`; `ContentUnderstandingParams.scala:195-221`; `AIPromptPython.scala:31-38`
- **Description**: `Wrappable.pyInitFunc` now emits `self._resetUid(java_obj.uid())` when `java_obj is not None`, and `Wrappable.pyParamArg` and `pyParamDefault` now handle UID-derived defaults through `isUidDefault` and `self._set_uid_default`. Two stage-specific Python codegen overrides retain older per-stage workarounds. `ContentUnderstandingPython` reimplements UID-default handling for `outputCol` and `errorCol` with inline JVM expressions instead of `_set_uid_default`, and both `ContentUnderstandingParams.pyInitFunc` and `AIPromptPython.initFunc` emit a second `self._resetUid(java_obj.uid())` call in generated `__init__` methods.
- **Risk**: Keeping two UID-default codegen patterns and duplicate `_resetUid` emissions diverges from the shared `Wrappable` abstraction. Future updates to `_set_uid_default` or Java-object hydration in `Wrappable` and `Utils.py` bypass `ContentUnderstanding`.
- **Suggested Fix**: Remove the redundant `self._resetUid(java_obj.uid())` lines from `ContentUnderstandingParams.scala` and `AIPromptPython.scala`. Remove the superseded `pyParamArg` and `pyParamDefault` overrides from `ContentUnderstandingPython` so `ContentUnderstanding` inherits `Wrappable`'s `isUidDefault` and `_set_uid_default` generation, and update the generated-source assertion in `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSuite.scala` to expect `self._set_uid_default("outputCol")`.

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

## Driver resolution on `9d9bf472de918eb1b8a35fc840d1ed1b62f245c4`

The filter in `tools/docgen/docgen/website_markdown.py` separates
paragraphs and retains multiline style blocks and comments. The scanner
checks list width, quotes, headings, breaks, and matching fence markers.
It preserves code after an escaped backtick and handles unquoted styles.
Sixteen new cases failed before this change. All 54 website doctests and
nine real exports passed. Output stayed identical for all 643 existing
Markdown cells across 63 notebooks.

The second UID assignment is redundant, but it does not assign a different
UID. Both paths read `java_obj.uid()` from the same Java object. On
PySpark 3.5, 4.0 and 4.1 a second assignment preserved parameter parents,
explicit and default maps, explicit `None` and `clear` behavior. The three
UID regression tests also passed on each of these provisional runtimes.
The prompt wrapper imports defaults on Java transfer. ContentUnderstanding
has its own transfer method that refreshes defaults from the Java object,
including the output and error columns. It does not depend on the shared
default-name set for that transfer. Keep these stage hooks unchanged here:
consolidating them is a code-generation cleanup, not a fix for parameter
loss, and would change the runtime inputs to a coordinated release. This
decision does not claim qualification of the final wheel.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
