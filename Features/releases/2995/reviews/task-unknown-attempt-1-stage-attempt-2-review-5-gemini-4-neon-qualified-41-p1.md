---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 5
timestamp: "2026-12-17T08:07:20Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "1440718f791254123e8a693376495f4437510e2f8fd8f4f65987a1c3d0758b36"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-5-gemini-4-neon-qualified-41-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Fabric snapshot isolation logic and sbt regression assertions in `project/ReleaseVersion.scala` and `scripts/release/test_release_version.py` (valid IDs, 17 invalid ID shapes, `BuildUtils.pythonizedVersion`, `ReleaseVersion.mayOverwrite`, and release-tag precedence).
- [x] Inspected pipeline isolation and Bash preflight/evidence tests in `pipeline.yaml` and `tools/ci/tests/test_pipeline_yaml.py` (`test_fabric_snapshot_is_private_to_one_build_and_job_attempt` and `test_fabric_preflight_scripts_preserve_exit_codes_and_evidence` across `snapshot_id` in `["123-2", "", None]` and all cleanup/E2E/native states).
- [x] Inspected new HTML style sanitizer and tests in `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`, cross-checking CI execution in `pipeline.yaml`, `.github/workflows/website-deploy.yml`, and `.github/workflows/pr-validation.yml`.
- [x] Inspected documentation and website assertions in `website/test/guideExamples.test.js` and `website/test/installDocs.test.js` against the updated guides, notebooks, `README.md`, `website/docusaurus.config.js`, and `website/src/pages/index.js`.
- [x] Reviewed supplied local validation evidence without executing commands (60 Node 24 PR-preview tests, 114 pipeline/SBT checks, and 41 docgen tests reported passed on shared sources; no live release or publisher tests).

## Issues

### Issue 1: End-to-end WebsiteChannel notebook sanitization test skips in every CI job
- **Severity**: Medium
- **File**: `tools/ci/tests/test_website_doctest.py`
- **Line(s)**: 17-29, 354-444
- **Description**: `test_website_channel_process_sanitizes_notebook_end_to_end` is the only test that exercises `WebsiteChannel.process` in `tools/docgen/docgen/channels.py` through `nbformat` and `nbconvert`. The decorator skips this test when any package in `_DOCGEN_DEPS` is absent. No CI workflow executes this test with `_DOCGEN_DEPS` installed. The `CIHelpers` job in `pipeline.yaml` (lines 121-136) installs only `pytest` and `pyyaml`, so `CIHelpers` always skips this test. `.github/workflows/website-deploy.yml` (lines 38-64) installs all eight `_DOCGEN_DEPS` packages, but it does not install `pytest` or run `tools/ci/tests/test_website_doctest.py`. `.github/workflows/pr-validation.yml` (lines 90-98) runs only `scripts/release`, `scripts/test_bump_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- **Risk**: CI misses regressions in `WebsiteChannel.process` and `nbconvert` output handling for raw cells, `text/html` outputs, and `text/markdown` outputs. `website/test/notebookCode.test.js` verifies only unchanged `code` cells and does not check style removal in rendered cells or outputs.
- **Suggested Fix**: Install `pytest` in `.github/workflows/website-deploy.yml` after `Install docgen dependencies` and run `python -m pytest tools/ci/tests/test_website_doctest.py -q` with zero skipped tests enforced, or run `tools/ci/tests/test_website_doctest.py` in a CI job that installs `tools/docgen` runtime dependencies.

### Issue 2: Edge-case Markdown block and multiline parsing paths in `website_markdown.py` lack unit tests
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 8-10, 15-17, 148-150, 172-173, 208-209, 214-221, 226-243, 248-257, 269-274, 284-285, 293-294
- **Description**: `tools/ci/tests/test_website_doctest.py` does not exercise several explicit parser branches in `tools/docgen/docgen/website_markdown.py`:
  1. Blank lines inside an indented fenced code block (lines 148-150), which prevent `indent < fence_col` from closing the fence early.
  2. Thematic breaks and ATX headings followed immediately by 4-space indented code (lines 208-209 and 269-274).
  3. Empty list items, list items starting with 5 or more spaces of indented code, and non-`1.` ordered list markers inside paragraphs (lines 214-221, 226-243, and 248-257).
  4. Unclosed `<style>` or `<!--` blocks and exiting a blockquote mid-`<style>` or mid-`<!--` block (lines 172-173, 284-285, and 293-294).
  5. Multiline HTML tags with `style` attributes and multiline inline code spans crossing a single newline in Markdown (lines 8-10 and 15-17).
- **Risk**: Future edits to `_strip_markdown_html_styles` or `_MARKDOWN_INLINE` break these Markdown boundary rules without failing any unit test, corrupting code samples or leaving invalid `style` attributes in generated MDX pages.
- **Suggested Fix**: Add targeted unit tests in `tools/ci/tests/test_website_doctest.py` covering a blank line inside a list-indented fence, indented code directly after `# Heading` and `- - -`, empty and 5-space-indented list items, a non-`1.` marker inside a paragraph, unclosed and blockquote-interrupted `<style>`/`<!--` blocks, and single-newline multiline HTML tags and inline code spans.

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