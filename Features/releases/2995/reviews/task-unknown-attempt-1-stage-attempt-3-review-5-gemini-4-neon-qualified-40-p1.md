---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 5
timestamp: "2026-12-17T08:09:34Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "0164389e7768d4bce3f34b754f55080f27e608d088b3603998a5c011acd00677"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-5-gemini-4-neon-qualified-40-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `project/ReleaseVersion.scala` against `scripts/release/test_release_version.py` and `project/build.scala` for `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, `BuildUtils.pythonizedVersion`, `ReleaseVersion.mayOverwrite("maven", ...)`, and release-tag precedence.
- [x] Audited `pipeline.yaml` (`FabricE2E` variables and evidence collector) against `tools/ci/tests/test_pipeline_yaml.py` (`test_fabric_snapshot_is_private_to_one_build_and_job_attempt`, `FabricE2E` variable assertions, and 24-case `snapshot_id` parametrization in `test_fabric_preflight_scripts_preserve_exit_codes_and_evidence`).
- [x] Audited `tools/docgen/docgen/website_markdown.py` and `tools/docgen/docgen/channels.py` branch-by-branch against `tools/ci/tests/test_website_doctest.py`, `pipeline.yaml` (`CIHelpers`), `.github/workflows/pr-validation.yml`, and `.github/workflows/website-deploy.yml`.
- [x] Audited `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and `website/test/notebookCode.test.js` against the modified docs, notebooks, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/src/installArtifacts.js`, `README.md`, `website/doctest.py`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/nbtest/DatabricksUtilities.scala`.
- [x] Reviewed supplied local validation evidence (60 Node 24 PR-preview tests, 114 pipeline/SBT checks on unchanged CI source, 41 docgen tests with notebook conversion; no live release/publisher tests); this read-only review did not execute commands.

## Issues

### Issue 1: End-to-end docgen channel test never runs in CI
- **Severity**: Medium
- **File**: tools/ci/tests/test_website_doctest.py
- **Line(s)**: 17-29, 336-340
- **Description**: `test_website_channel_process_sanitizes_notebook_end_to_end` skips whenever any of the eight `_DOCGEN_DEPS` packages is missing. In `pipeline.yaml` (`CIHelpers`, lines 118-131), the job installs only `pytest` and `pyyaml` before it runs `tools/ci/tests/`, so this test always skips. Neither `.github/workflows/pr-validation.yml` (line 84) nor `.github/workflows/website-deploy.yml` (lines 38-60) runs `test_website_doctest.py`, although `website-deploy.yml` already installs all docgen runtime dependencies. Meanwhile, `website/test/notebookCode.test.js` verifies only code-cell preservation and does not assert style removal or raw-cell sanitization.
- **Risk**: Automated CI never executes the end-to-end test for `WebsiteChannel.process` in `tools/docgen/docgen/channels.py`. Regressions in `nbformat` loading, `MarkdownExporter` conversion, raw HTML/Markdown/LaTeX handling, or `text/markdown` output sanitization pass every CI workflow.
- **Suggested Fix**: Install `pytest` in `.github/workflows/website-deploy.yml` alongside the existing docgen dependencies and run `python -m pytest tools/ci/tests/test_website_doctest.py -q`. Add `tools/ci/tests/test_website_doctest.py` to the workflow path triggers. Reject skipped docgen tests in that job by failing when `_HAS_DOCGEN_DEPS` is false under an explicit CI environment flag.

### Issue 2: New Markdown sanitizer branches lack tests and fail on blockquoted multiline HTML
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 8-17, 171-181, 206-294, 307-342
- **Description**: `tools/ci/tests/test_website_doctest.py` leaves major branches of `tools/docgen/docgen/website_markdown.py` untested. No test exercises multiline HTML tags or multiline inline code spans (`_MD_LINE_CONT`, `_MD_WS`, `_MD_QUOTED`, lines 8-17). Because `_strip_markdown_html_styles` keeps leading `>` markers in `pending` lines and `_MD_WS` rejects `>` on continuation lines, blockquoted multiline HTML tags leave `style` attributes intact. Tests also omit blockquote exit from `raw_html` (lines 173-174), mid-paragraph ordered list markers other than `1.` or `1)` (lines 207-215), empty list items (lines 220-226, 250-253), list items with five or more separating spaces (lines 227-235, 255-259), thematic breaks and ATX headings that reset `can_start_indented` (lines 270-274), single-line and unclosed `<style>` or `<!--` blocks in Markdown mode (lines 279-293), `execute_result` outputs (lines 336-342), and non-string `raw_mimetype` or malformed cell payloads (lines 314, 331).
- **Risk**: Untested state-machine branches hide parser regressions across CommonMark block boundaries. Blockquoted multiline HTML tags retain string `style` attributes and break Docusaurus MDX compilation on converted notebooks.
- **Suggested Fix**: Add unit tests in `tools/ci/tests/test_website_doctest.py` covering plain and blockquoted multiline HTML tags, multiline inline code spans, empty and five-space-separated list items, mid-paragraph ordered list markers, thematic breaks and ATX headings followed by indented code, single-line and unclosed `<style>` and `<!--` blocks, blockquote exit from `raw_html`, `execute_result` outputs, and malformed `raw_mimetype` or field values. Update `_MD_WS` and continuation handling in `tools/docgen/docgen/website_markdown.py` so blockquoted multiline HTML tags strip `style` attributes.

### Issue 3: Notebook code preservation test relies on unordered substring matching and skips in CI
- **Severity**: Low
- **File**: website/test/notebookCode.test.js
- **Line(s)**: 9-26
- **Description**: `website/test/notebookCode.test.js` asserts `markdown.includes(code.replaceAll('\r\n', '\n').trim())` against the entire converted Markdown document. This assertion ignores fenced code block boundaries and cell order. A corrupted, un-fenced, or dropped code cell passes whenever its trimmed text appears as a substring in another cell or in prose. The test also skips unconditionally when `website/docs` does not exist, even under CI.
- **Risk**: Conversion regressions that break code fences, drop repeated short cells, or stop generating `website/docs` pass the test suite without failure.
- **Suggested Fix**: Parse fenced code blocks from each generated Markdown page and assert that every non-empty notebook code cell matches a corresponding code block in order. Fail instead of skipping when `process.env.CI` is set and `website/docs` is missing.

### Issue 4: Scala cognitive quick examples and excluded geospatial notebooks lack regression tests
- **Severity**: Low
- **File**: website/test/guideExamples.test.js
- **Line(s)**: 1-145
- **Description**: This PR fixes Scala type errors (`sys.env.getOrElse(..., None)` to `sys.env(...)`) in seven files under `docs/Quick Examples/transformers/cognitive/` and rewrites executable cells in `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb` and `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb` (removing retired `CheckPointInPolygon` calls, adding `FlattenBatch()`, and switching `.getItem(0)` to `get(..., 0)`). `website/doctest.py` executes only Python code blocks and never validates Scala blocks, and `core/src/test/scala/com/microsoft/azure/synapse/ml/nbtest/DatabricksUtilities.scala` excludes both geospatial notebooks from Databricks runs. `website/test/guideExamples.test.js` guards the other documentation fixes in this PR but adds no checks for these Scala snippets or geospatial notebooks.
- **Risk**: Future documentation edits reintroduce uncompilable Scala `sys.env.getOrElse(..., None)` calls, Python syntax errors, or retired `CheckPointInPolygon` invocations in excluded notebooks with no automated failure.
- **Suggested Fix**: Add tests in `website/test/guideExamples.test.js` that reject `sys.env.getOrElse(..., None)` in Scala blocks across `docs/Quick Examples/` and compile all code cells in `Geospatial Services.ipynb` and `Quickstart - Flooding Risk.ipynb` while asserting `FlattenBatch()` usage, `get(..., 0)` extraction, and absence of `CheckPointInPolygon` calls in code cells.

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