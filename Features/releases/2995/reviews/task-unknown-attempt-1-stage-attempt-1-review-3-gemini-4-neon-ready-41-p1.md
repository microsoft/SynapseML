---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 3
timestamp: "2026-12-17T06:16:36Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "11e6d8958754e3d143edcff3e465c67a643d2584970f5bafabe606670b6ca73f"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-3-gemini-4-neon-ready-41-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala`, `pipeline.yaml`, `templates/sbt_cache.yml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation (`[1-9][0-9]*-[1-9][0-9]*`), PEP 440 conversion via `BuildUtils.pythonizedVersion`, snapshot overwrite policy in `ReleaseVersion.mayOverwrite`, `SYNAPSEML_RELEASE_TAG` precedence, absence of `target/` caching in `templates/sbt_cache.yml`, job-scoped isolation to `FabricE2E`, and safe `${SYNAPSEML_FABRIC_SNAPSHOT_ID:-unavailable}` fallback in `run-metadata.txt`.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/core.py`, and `tools/ci/tests/test_website_doctest.py`: audited regex backtracking, multiprocessing safety under `ParallelChannel`, CRLF/CommonMark fence handling, indented HTML block handling, and notebook output MIME coverage; identified three concrete robustness gaps recorded below.
- [x] Inspected `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/theme/DocumentationTable/index.js`, `website/src/pages/index.js`, `website/sidebars.js`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, and `website/test/installDocs.test.js`: verified external `href` footer links, versioned/unversioned `Overview.md` relative link resolution, `DocTable` default release version behavior, and notebook code-preservation checks.
- [x] Inspected `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/Geocoders.scala`, `AzMapsSearchSchemas.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/MiniBatchTransformer.scala`: verified `FlattenBatch` transpose null-column handling and Spark 3.5/4.x ANSI-safe `pyspark.sql.functions.get(..., 0)` null behavior on empty or null results.
- [x] Inspected `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceCausalLMTransform.py`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`, `docs/Use with MLFlow/Overview.md`, `docs/Quick Examples/transformers/cognitive/_*.md`, `docs/Get Started/Set up Cognitive Services.ipynb`, and `core/src/main/python/synapse/ml/core/platform/Platform.py`: verified explicit UDF return schema, `"jaccard"` setter match, Scala `sys.env("...")` fail-fast behavior, and `find_secret` platform documentation accuracy.
- [x] Inspected `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `environment.yml`, `.gitattributes`, `docs/Reference/Developer Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`: verified relative doc links, LF normalization via `.gitattributes`, local Docker build/run shell commands, and consistent `github/codeql-action/*` SHA pins (`v4.39.6`).
- [x] Reviewed caller-supplied validation evidence (59 Node 24 PR-preview tests passed with no skips; 114 pipeline/SBT checks passed on unchanged CI source); no commands were executed during this read-only review.

## Issues

### Issue 1: Fenced code regex fails on CRLF endings and line-leading backtick code spans
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18-20
- **Description**: `_MARKDOWN` matches closing code fences with `[ \t]*$` and opening fence info strings with `[^\n]*\n`. In Python `re.MULTILINE`, `$` does not match before `\r`, so a CRLF closing fence (` ```\r\n`) fails to close the block. Also, CommonMark forbids backticks in backtick fence info strings, but `[^\n]*\n` accepts them, so `_MARKDOWN` treats a line-leading inline code span such as `` ```a`b``` `` or `` - ```code``` `` as an unclosed code fence. In both cases, the regex falls back to `\Z` and consumes the rest of the cell as code.
- **Risk**: `strip_html_styles` leaves all subsequent `<style>` blocks and `style="..."` attributes in the cell intact. Docusaurus MDX v3 compiles string `style` attributes into invalid React props and fails the website build.
- **Suggested Fix**: Allow an optional carriage return before the end of opening and closing fence lines (`\r?\n` and `[ \t]*\r?$`). Separate backtick fences from tilde fences so backtick info strings forbid backtick characters (``[^`\r\n]*\r?\n``). Add regression tests in `tools/ci/tests/test_website_doctest.py` for CRLF fences and line-leading backtick inline code spans.

### Issue 2: Indented code rule skips rendered HTML inside multiline HTML blocks
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 21
- **Description**: `_MARKDOWN` matches every line that starts with four spaces or a tab as an indented code block (`^{_QUOTES}(?: {4}| {0,3}\t)[^\n]*`). Under CommonMark and MDX, an indented code block cannot interrupt an open HTML block or paragraph. Standard indented HTML such as `<table>\n  <tr>\n    <td style="text-align: left">Cell</td>\n  </tr>\n</table>` or `<div>\n    <img style="width: 50%"/>\n</div>` triggers this branch instead of `_HTML`.
- **Risk**: `strip_html_styles` leaves `<style>` blocks and `style="..."` attributes untouched on four-space or tab-indented lines inside rendered HTML blocks. Unlike the previous post-export regex pass, this regression lets string `style` props reach Docusaurus MDX v3 and break website builds.
- **Suggested Fix**: Recognize indented code blocks only at the start of input or after a blank line, and do not treat indented lines inside an open HTML block as code. Replace the unconditional line rule with a line-aware scanner or blank-line-anchored indented-block rule, and add a regression test in `tools/ci/tests/test_website_doctest.py` with four-space indented `<td>` and `<img>` elements inside multiline HTML.

### Issue 3: `WebsiteChannel.process` skips `text/markdown` outputs and fails on null output `data`
- **Severity**: Low
- **File**: tools/docgen/docgen/channels.py
- **Line(s)**: 43-48
- **Description**: `WebsiteChannel.process` sanitizes only `data["text/html"]` on notebook cell outputs and calls `output.get("data", {})`. When a code cell emits a `text/markdown` display output without `text/html`, `nbconvert.MarkdownExporter` writes that `text/markdown` payload directly into the generated page without stripping HTML styles. Also, if a notebook output sets `"data": null`, `output.get("data", {})` returns `None` and `"text/html" in data` raises `TypeError`.
- **Risk**: Rendered `<style>` blocks or `style="..."` attributes inside `text/markdown` notebook outputs pass through to Docusaurus MDX v3 and break website builds. A null `data` field aborts `WebsiteChannel` conversion.
- **Suggested Fix**: Normalize missing or null output data with `data = output.get("data") or {}`. Strip `data["text/markdown"]` with `strip_html_styles(data["text/markdown"], markdown=True)` in addition to `data["text/html"]`. Add unit tests covering `text/markdown` outputs and null `data` payloads.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driving agent resolution
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driving agent resolution
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driving agent resolution
- **How verified**: Pending