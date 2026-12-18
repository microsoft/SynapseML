---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 5
timestamp: "2026-12-17T06:02:33Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "9c0c8e0727dbd208b042ed0e09bfcc9e89830b9f3e5db68ed2ae15e19054a6ab"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-5-gemini-4-neon-ready-40-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala` (lines 11-20) alongside `scripts/release/test_release_version.py` (lines 95-115); verified valid IDs, snapshot suffix stripping, `BuildUtils.pythonizedVersion`, `mayOverwrite("maven", ...)`, 17 invalid ID cases, and `SYNAPSEML_RELEASE_TAG` precedence.
- [x] Inspected `pipeline.yaml` (lines 596, 713) alongside `tools/ci/tests/test_pipeline_yaml.py` (lines 487-501, 712-726, 950-1035); verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` job-level isolation, `FabricE2E` disabled policy on `spark4.0`, and Bash evidence collection across populated, empty, and unset snapshot IDs.
- [x] Inspected `tools/docgen/docgen/channels.py` (lines 37-50), `tools/docgen/docgen/website_markdown.py` (lines 1-43), `tools/ci/tests/test_website_doctest.py` (lines 20-59), and `website/test/notebookCode.test.js` (lines 1-27); searched `docs/` and confirmed zero notebooks contain cell outputs (`"output_type"` or `"text/html"`), leaving the `outputs`/`text/html` branch in `WebsiteChannel.process` unexercised.
- [x] Inspected `website/test/guideExamples.test.js` (lines 1-145), `website/test/installDocs.test.js` (lines 36-44), `website/docusaurus.config.js`, `website/src/pages/index.js`, `.github/workflows/website-deploy.yml`, and `.github/workflows/pr-validation.yml`; noted caller-supplied validation evidence (59 Node 24 PR-preview tests passed with no skips; 114 pipeline/SBT checks passed; no tests executed during this read-only review).

## Issues

### Issue 1: `WebsiteChannel.process` notebook sanitization and `text/html` output branch have no test coverage
- **Severity**: Medium
- **File**: tools/docgen/docgen/channels.py
- **Line(s)**: 37-50
- **Description**: No unit or integration test calls `WebsiteChannel.process` or exercises its notebook cell and output loop. `tools/ci/tests/test_website_doctest.py` tests only `strip_html_styles` in isolation. `website/test/notebookCode.test.js` verifies only code-cell preservation in `website/docs/**/*.md` and never asserts that markdown HTML `style` attributes or `<style>` blocks are absent. In addition, no notebook under `docs/` contains cell outputs (`"output_type"` or `"text/html"`), so lines 43-48 never execute in any test or in `.github/workflows/website-deploy.yml`.
- **Risk**: A regression in `channels.py` (such as skipping `outputs`, passing `markdown=True` for `text/html`, or mishandling `stream` and `error` outputs without `data`) passes all test suites and breaks Docusaurus MDX builds when a notebook adds HTML output.
- **Suggested Fix**: Extract a pure-Python notebook-node sanitization helper into `tools/docgen/docgen/website_markdown.py` and call it from `WebsiteChannel.process`. Add a pytest test in `tools/ci/tests/test_website_doctest.py` covering a notebook fixture with markdown HTML styles, code cells containing `<style>` and `style=`, `display_data` and `execute_result` `text/html` outputs (indented HTML and `<style>`), and `stream` outputs without `data`. Add an assertion in `website/test/notebookCode.test.js` confirming that rendered markdown HTML `style` attributes are removed from generated `website/docs/**/*.md`.

### Issue 2: Closing-fence regex fails on CRLF line endings and lacks a CRLF test
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 20
- **Description**: `_MARKDOWN` matches closing fence lines with `^{_QUOTES}[ \t]*(?P=fence)(?P=marker)*[ \t]*$`. In Python `re` with `re.MULTILINE`, `$` matches only before `\n` or end of string, not before `\r\n`. When markdown uses CRLF line endings, the closing fence fails to match, `.*?` consumes through `\Z`, and `strip_html_styles` leaves all subsequent rendered HTML `style` attributes and `<style>` blocks unstripped. `tools/ci/tests/test_website_doctest.py` tests only LF (`\n`) inputs even though `website/test/notebookCode.test.js` (lines 18, 23) normalizes `\r\n`.
- **Risk**: Windows-authored or CRLF-normalized markdown cells that contain a fenced code block followed by HTML `style="..."` pass unstripped HTML styles into MDX and fail website rendering.
- **Suggested Fix**: Change `[ \t]*$` to `[ \t]*\r?$` on line 20 of `tools/docgen/docgen/website_markdown.py`. Add a CRLF (`\r\n`) fenced-code test case in `tools/ci/tests/test_website_doctest.py` verifying that code inside the fence stays intact and HTML styles after the closing fence are removed.

### Issue 3: Explicit regex branches in `strip_html_styles` lack unit tests
- **Severity**: Low
- **File**: tools/ci/tests/test_website_doctest.py
- **Line(s)**: 20-59
- **Description**: `tools/docgen/docgen/website_markdown.py` implements several explicit regex branches that have zero test coverage in `tools/ci/tests/test_website_doctest.py`:
  1. HTML comments (`<!--.*?-->`, line 9).
  2. `style="..."` nested inside another attribute's quoted value (`|{_QUOTED}` in `_ATTRIBUTE`, line 27); existing `data-style="keep"` tests only the `(?<=\s)` lookbehind.
  3. `<style>` attributes, case-insensitivity, tag-name boundary, and `markdown=False` CSS removal (`<style(?=[\s>])[^>]*>.*?</style\s*>`, line 10, such as `<STYLE type="text/css">...</STYLE >`, `<styled style="color: red">`, and `<style scoped>` with `markdown=False`).
  4. Multi-backtick inline code spans (line 22) and unclosed fences (`|\Z`, line 20).
- **Risk**: Future edits to `_HTML`, `_MARKDOWN`, or `_ATTRIBUTE` break HTML comment preservation, quoted attribute safety, `<style>` attribute or case handling, or multi-backtick code spans without failing pytest.
- **Suggested Fix**: Add focused unit test cases in `tools/ci/tests/test_website_doctest.py` covering HTML comments containing `style=` and `<style>`, another quoted attribute containing `style="..."` (for example, `<img title='a style="color: red"' style="width: 50%"/>`), `<styled style="color: red">`, `<STYLE type="text/css">...</STYLE >` and `<style scoped>` under `markdown=False`, multi-backtick inline code spans, and unclosed fences.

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