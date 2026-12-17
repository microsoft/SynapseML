---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-17T06:05:11Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "2954770f2534be2d6e0a1f733aa5c179e3cd35e6ad74e36ef799104f3e3f20a2"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-4-gemini-4-neon-ready-40-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `project/ReleaseVersion.scala`, `build.sbt`, `project/build.scala`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` enforces `[1-9][0-9]*-[1-9][0-9]*` (rejecting empty/unexpanded macros), yields PEP 440 local versions via `BuildUtils.pythonizedVersion`, preserves `mayOverwrite` for `maven`/`pip`/`rrr`, yields to `SYNAPSEML_RELEASE_TAG`, logs `fabric_snapshot_id` with `unavailable` fallback, and preserves `condition: false` on `FabricE2E` for the Spark 4.0 port.
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`: verified `nbformat` v4 `cell.source` and `output.data["text/html"]` handling and traced every regex branch in `_HTML`, `_MARKDOWN`, and `_ATTRIBUTE`, finding three concrete Markdown parsing defects in `website_markdown.py` (Issues 1–3).
- [x] Audited `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `Quickstart - Flooding Risk.ipynb`, `Quickstart - Analyze Celebrity Quotes.ipynb`, `Overview.ipynb`, `Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `OpenAI/Quickstart - Understand and Search Forms.ipynb`, `Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, `Regression/Quickstart - Data Cleaning.ipynb`, and `Get Started/Set up Cognitive Services.ipynb` against `Geocoders.scala`, `AzMapsSearchSchemas.scala`, `CheckPointInPolygon.scala`, `AzureMapsSuite.scala`, `FormOntologyLearner.scala`, `HuggingFaceCausalLMTransform.py`, and `Platform.py`: verified 0-based `get(..., 0)` and 1-based `try_element_at(..., 1)` ANSI-safe indexing, `FlattenBatch` unbatching, typed `@udf` chat schema, and least-privilege `find_secret` documentation.
- [x] Audited `docs/Quick Examples/transformers/cognitive/_*.md` and `docs/Quick Examples/estimators/core/_Recommendation.md` against `SAR.scala`: confirmed all 38 Scala `sys.env(...)` fixes eliminate `Serializable` LUB errors with zero `sys.env.getOrElse` remaining, `"jaccard"` matches `SAR.scala`, and `_ContentUnderstanding.md` `DocTable` props and Scala source path match.
- [x] Audited `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/{Developer Setup,Docker Setup,Dotnet Setup,Quickstart - LightGBM in Dotnet}.md`, `docs/Use with MLFlow/Overview.md`, `tools/docker/demo/{README.md,Dockerfile,init_notebook.py}`, `tools/ci/get_python_version.sh`, `environment.yml`, `.github/workflows/{codeql,scorecards}.yml`, and `website/{docusaurus.config.js,sidebars.js,src/installArtifacts.js,src/pages/index.js,src/theme/DocumentationTable/index.js,test/installDocs.test.js,test/guideExamples.test.js,test/notebookCode.test.js}`: verified relative links, anchors, shell expansion of `py4j-*.zip`, preserved `1.2.0` / `1.2.0-spark4.0` non-bumped versions, JDK 17 / Scala 2.13 / Spark 4.0.1 port settings, and consistent CodeQL v4.39.6 SHA pins.
- [x] Reviewed caller-supplied local validation evidence (59 Node 24 PR-preview tests passed with no skips; 114 pipeline/SBT checks passed on unchanged CI source); no commands were executed during this read-only review.

## Issues

### Issue 1: Fenced code block closing regex fails on CRLF line endings
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-20
- **Description**: In `_MARKDOWN`, the opening fence pattern matches `\r\n` through `[^\n]*\n`, while the closing fence pattern ends with `[ \t]*$`. In Python `re` with `re.MULTILINE`, `$` matches before `\n` or at end of string, not before `\r`. On CRLF input such as ```` ```python\r\nx = 1\r\n```\r\n<img style="width: 50%"/> ````, the closing fence fails to match. The non-greedy `.*?` advances to `\Z` and consumes the rest of the cell as one code block.
- **Risk**: Every `<style>` block and inline `style="..."` attribute after a fenced code block in a CRLF Markdown cell remains unstripped. Docusaurus MDX v3 rejects raw CSS `<style>` blocks and string `style` attributes, which breaks website builds.
- **Suggested Fix**: Match an optional carriage return before `$` in the closing fence pattern (`[ \t]*\r?$`) and add a CRLF regression test in `tools/ci/tests/test_website_doctest.py`.

### Issue 2: Backtick fence regex allows backticks in info strings and misparses inline code spans
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-20
- **Description**: In `_MARKDOWN`, the opening fence pattern `(?P<fence>(?P<marker>[`~])(?P=marker){2,})[^\n]*\n` accepts backticks in the info string of a backtick fence. CommonMark §4.5 forbids backticks in backtick fence info strings. Because the fence branch precedes the inline code span branch, a line starting with a three-or-more-backtick inline code span (for example, ```` ``` ``x`` ```\n ````) matches as an opening fenced code block instead of an inline code span.
- **Risk**: When no later matching closing fence appears, the false fence consumes to `\Z` and leaves subsequent `<style>` blocks and `style="..."` attributes unstripped, which breaks MDX v3 builds. When a later fenced code block without an info string appears, its opening fence closes the false fence; `strip_html_styles` then strips `style="..."` and `<style>` inside that code block and treats its real closing fence as an unclosed block.
- **Suggested Fix**: Split backtick and tilde fenced code block branches in `_MARKDOWN`. Use ``[^`\n]*\n`` for backtick fence openings so backticks do not match in the info string, keep `[^\n]*\n` for tilde fences, and add regression tests for both unstripped HTML and inverted fence parity in `tools/ci/tests/test_website_doctest.py`.

### Issue 3: Indented-code regex skips rendered HTML indented inside HTML blocks or paragraphs
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 21
- **Description**: In `_MARKDOWN`, the indented-code branch `^{_QUOTES}(?: {4}| {0,3}\t)[^\n]*` treats every line with four leading spaces or a leading tab as code. CommonMark §4.4 and §4.6 forbid an indented code block from interrupting a paragraph or an HTML block. On indented HTML inside a block or paragraph continuation (such as `<div>\n    <img src="photo.png" style="width: 50%"/>\n</div>`), `strip_html_styles` matches the indented `<img>` line as code and returns it unchanged.
- **Risk**: Inline `style="..."` attributes and `<style>` tags on indented lines inside Markdown HTML blocks or continuations remain unstripped. This regresses prior `channels.py` stripping behavior and breaks Docusaurus MDX v3 builds.
- **Suggested Fix**: Require an indented code block in `_MARKDOWN` to begin at start of text (`\A`) or after a blank line (`^{_QUOTES}[ \t]*\r?\n`) and consume consecutive indented lines separated by optional blank lines using `[^\r\n]*`. Add a regression test for indented HTML inside `<div>...</div>` in `tools/ci/tests/test_website_doctest.py`.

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

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending