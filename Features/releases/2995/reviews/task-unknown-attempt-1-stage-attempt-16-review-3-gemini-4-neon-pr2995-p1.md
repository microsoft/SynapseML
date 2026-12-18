---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 16
round: 3
timestamp: "2026-12-18T19:54:48Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "d89b36dfdea39df7be824e9660fc292371b2fc2275bbed5b850a3baab96ab09d"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-16-review-3-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js` for Markdown/HTML state-machine boundaries, container nesting, fenced/indented code transitions, and HTML block handling.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py` for UID default generation, `setParams(None)`, `copy()`, `_from_java()`, save/load round-trips, and compatibility with custom `pyInitFunc`/`pyParamDefault` overrides (`OpenAIPromptPythonOverrides.scala`, `AIPromptPython.scala`, `ContentUnderstandingParams.scala`) and hand-written Python subclasses (`UDFTransformer.py`, `SimpleHTTPTransformer.py`, `ImageTransformer.py`, `ImageFeaturizer.py`).
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, `build.sbt`, `sonatype.sbt`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py` for Fabric snapshot ID validation, release-tag precedence, `dynverSeparator` / PEP 440 normalization parity, single-wheel selection, and `check_oss_python` version and content guards.
- [x] Inspected `website/src/theme/DocumentationTable/index.js`, `website/docusaurus.config.js`, `website/package.json`, `website/src/installArtifacts.js`, `website/test/published-spark-ports.lock`, and `website/test/{guideExamples,installDocs}.test.js` for Docusaurus 3.10.2 `useActiveVersion()` fallback handling and release-lock checks.
- [x] Inspected documentation, notebook, and Docker updates across `README.md`, `start`, `tools/docker/{demo,minimal}/Dockerfile`, `tools/docker/demo/init_notebook.py`, `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `docs/Use with MLFlow/Overview.md`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Deploy Models/Overview.md`, and `docs/Quick Examples/` for training-only `StringIndexer` fitting with `handleInvalid="keep"`, credential-free MLflow persistence, `AnalyzeText` setter signatures, retired `RecognizeText` removal, and Binder setup instructions.
- [ ] Local test execution not performed (read-only code review mode).

## Issues

### Issue 1: Multi-line HTML blocks split across blank and indented lines in strip_html_styles
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 31-88
- **Description**: `_code_lines` classifies each line without tracking open `<style>` blocks or `<!-- ... -->` HTML comments. When a blank line precedes a four-space-indented line inside `<style>` or `<!-- ... -->`, line 61 yields that line with `code=True`. `groupby` on line 85 then splits the HTML construct across separate chunks. `_INLINE.sub` runs on each non-code chunk alone and fails to match the split `<style>...</style>` or `<!--...-->` pair. A fence marker inside an open HTML comment or `<style>` block also sets `fence` on line 59 and marks all following lines as `code=True` until a matching closing fence appears.
- **Risk**: Unstripped `<style>` blocks leave raw CSS braces in exported notebook Markdown and break Docusaurus MDX compilation. Split `<!-- ... -->` comments cause `_INLINE.sub` to remove `style` attributes inside commented HTML or skip rendered HTML after an unclosed fence marker inside a comment.
- **Suggested Fix**: Track open multi-line `<style>` and `<!--` HTML blocks in `_code_lines` and yield their lines with `code=False` until the closing `</style>` or `-->` token appears, while skipping fence and indented-code detection inside those open blocks. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `<style>` and `<!-- ... -->` blocks that contain blank lines, four-space indentation, and fence markers.

### Issue 2: Container exit resets can_indent and misclassifies lazy continuation lines as indented code
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 36-46, 61
- **Description**: When a line exits a blockquote or a wide list item (such as `100. ` with `indent=5`), the `else` branch in `_code_lines` unconditionally sets `can_indent = True` on line 44. For a four-space-indented lazy paragraph continuation without a preceding blank line (for example, `> Intro\n    <p style="color: red">Example</p>` or `100. Intro\n    <p style="color: red">Example</p>`), line 61 treats the line as an indented code block and yields `code=True`. Under CommonMark, an indented code block cannot interrupt an active paragraph; these lines are rendered HTML.
- **Risk**: `strip_html_styles` leaves raw HTML `style="..."` string attributes in rendered Markdown paragraphs, which breaks Docusaurus MDX compilation.
- **Suggested Fix**: Remove `can_indent = True` from line 44 in `tools/docgen/docgen/website_markdown.py` so exiting an open paragraph keeps `can_indent` set to `False`, while blank lines, empty markers, fenced blocks, and indented code lines preserve `can_indent = True`. Add regression cases for blockquote and wide list-item lazy continuations in `tools/ci/tests/test_website_doctest.py`.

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

## Driver resolution on `9d9bf472de918eb1b8a35fc840d1ed1b62f245c4`

The filter in `tools/docgen/docgen/website_markdown.py` separates
paragraphs and retains multiline style blocks and comments. The scanner
checks list width, quotes, headings, breaks, and matching fence markers.
It preserves code after an escaped backtick and handles unquoted styles.
Sixteen new cases failed before this change. All 54 website doctests and
nine real exports passed. Output stayed identical for all 643 existing
Markdown cells across 63 notebooks.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
