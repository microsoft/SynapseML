---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 5
timestamp: "2026-12-17T09:09:03Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "446e526ae7f0fef86f82fe2fc43cded907440cb46202663b3a1178e7e08d276b"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-5-gemini-4-neon-narrow-41-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/channels.py:40-48`, `tools/docgen/docgen/website_markdown.py:1-42`, `tools/ci/tests/test_website_doctest.py:20-59`, and `website/test/notebookCode.test.js:1-27`; verified via grep across `docs/` that zero notebooks contain `"output_type"` or `"text/html"`, leaving `WebsiteChannel.process` lines 43-48 unexecuted in both unit tests and notebook previews.
- [x] Inspected `project/ReleaseVersion.scala` and `scripts/release/test_release_version.py:91-115`; verified valid IDs, dynver snapshot suffix handling, `BuildUtils.pythonizedVersion`, `ReleaseVersion.mayOverwrite("maven", ...)`, 17 invalid/unexpanded ID rejections, and `SYNAPSEML_RELEASE_TAG` precedence.
- [x] Inspected `pipeline.yaml` and `tools/ci/tests/test_pipeline_yaml.py:487-501, 797, 1034-1120`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` isolation on `FabricE2E`, single-reference pipeline/template checks, and parametrized `run-metadata.txt` assertions for `"123-2"`, `""`, and unset states.
- [x] Inspected `website/test/guideExamples.test.js:1-145`, `website/test/installDocs.test.js:36-56`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `scripts/bump-version.py`, and `scripts/test_bump_version.py`; verified AST-based link/code/JSX assertions, Docker `docs/next/` retention, Binder runtime tags, and anchored version strings across changed docs.
- [x] Reviewed supplied validation evidence (`60` Node 24 PR-preview tests passed with real converted notebooks and no skips; `114` pipeline/SBT checks passed on unchanged CI source); read-only review performed without executing commands.

## Issues

### Issue 1: `WebsiteChannel.process` lacks integration tests and never executes its HTML output branch
- **Severity**: Medium
- **File**: tools/docgen/docgen/channels.py
- **Line(s)**: 40-48
- **Description**: `WebsiteChannel.process` adds per-cell style stripping for markdown cells and `text/html` cell outputs, but no test calls `WebsiteChannel.process`. `tools/ci/tests/test_website_doctest.py` tests `strip_html_styles` in isolation. `website/test/notebookCode.test.js` checks only code-cell preservation on `docs/**/*.ipynb`, and no notebook in `docs/` contains cell outputs (`"output_type"` or `"text/html"`). Lines 43-48 never run during tests or website previews.
- **Risk**: Regressions in `WebsiteChannel.process` (wrong `markdown` flag on HTML outputs, failed iteration over `outputs`, or crashes on `stream` outputs without a `data` key) pass all tests and break Docusaurus MDX builds when a notebook saves HTML output.
- **Suggested Fix**: Add an integration test that runs `WebsiteChannel.process` on a temporary `.ipynb` fixture without modifying the upstream exporter. Include a markdown cell with `<style>` and inline `style`, a code cell with `linestyle="--"` and `<style>` literals, a `display_data` output with indented `text/html` styles, and a `stream` output without `data`. Run this test in the Python environment that installs `tools/docgen` dependencies (`nbformat` and `nbconvert`).

### Issue 2: `test_website_doctest.py` omits tests for explicit regex branches in `website_markdown.py`
- **Severity**: Low
- **File**: tools/ci/tests/test_website_doctest.py
- **Line(s)**: 20-59
- **Description**: `tools/ci/tests/test_website_doctest.py` leaves three explicit branches in `tools/docgen/docgen/website_markdown.py` untested: HTML comment preservation (`<!--.*?-->` at line 9), the quoted-attribute guard (`|{_QUOTED}` in `_ATTRIBUTE` at line 27), and `<style ...>` tag boundaries and attributes in `markdown=False` mode (line 10). Deleting either `<!--.*?-->` or `|{_QUOTED}` leaves all current tests passing.
- **Risk**: Future edits to `_HTML` or `_ATTRIBUTE` drop HTML comment preservation, corrupt unrelated quoted attributes containing `style=...`, or fail to strip `<style scoped>` blocks from HTML outputs without triggering a test failure.
- **Suggested Fix**: Add assertions in `tools/ci/tests/test_website_doctest.py` for an HTML comment containing styled markup, an attribute value containing `style="..."` next to a real `style` attribute, an indented `<style scoped>...</style >` block with `markdown=False`, and a non-`<style>` tag prefixed with `style` (such as `<style-box style="color: red">`).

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