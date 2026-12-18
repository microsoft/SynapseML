---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 6
timestamp: "2026-12-17T06:14:23Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "fbc74965832b13b102d566b3b9277604c4ac4bcb050ee3f55fd6ffccd44c7631"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-6-gemini-4-neon-ready-41-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` for regex performance, Markdown code-span isolation, and CRLF handling.
- [x] Inspected `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py` for Fabric snapshot isolation, validation diagnostics, and `run-metadata.txt` observability.
- [x] Inspected `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, and `website/src/pages/index.js` for Docker documentation accuracy and cross-page consistency.
- [x] Inspected updated guides, notebooks, and website tests (`docs/Overview.md`, `docs/Reference/Developer Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Use with MLFlow/Overview.md`, `docs/Quick Examples/`, `docs/Explore Algorithms/`, `website/docusaurus.config.js`, `website/sidebars.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`) against Spark 4.1 runtime sources (`Geocoders.scala`, `CheckPointInPolygon.scala`, `Platform.py`, `SAR.scala`, `HuggingFaceCausalLMTransform.py`).
- [x] Verified `.github/workflows/codeql.yml` and `.github/workflows/scorecards.yml` action SHA pin updates (`v4.39.6`).
- [ ] Local test execution was not performed in this read-only review; validation relied on source inspection and the supplied precommit summary (59 Node 24 PR-preview tests and 114 pipeline/SBT checks passed).

## Issues

### Issue 1: Unanchored inline backtick pattern causes redundant backtracking and corrupts inline code spans
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 22
- **Description**: The inline code-span alternation `(?P<ticks>`+)(?!`).*?(?<!`)(?P=ticks)(?!`)` lacks a leading negative lookbehind `(?<!`)`. When an unmatched multi-backtick sequence appears in a Markdown cell, the regex retries from each subsequent backtick inside that run. It rescans the rest of the text on every suffix and pairs the final backtick with the opening backtick of a later inline code span.
- **Risk**: Unmatched backtick runs cause $O(k \cdot N)$ regex rescans on long Markdown cells. When a valid inline code span follows an unmatched multi-backtick sequence, `strip_html_styles` leaves the real span exposed and deletes `style` attributes inside documented inline code examples.
- **Suggested Fix**: Add `(?<!`)` before `(?P<ticks>`+)` on line 22 of `tools/docgen/docgen/website_markdown.py`. Add a regression test in `tools/ci/tests/test_website_doctest.py` that places an unmatched multi-backtick sequence before an inline code span containing a `style` attribute.

### Issue 2: Closing fence regex fails on CRLF line endings
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 20
- **Description**: The closing-fence pattern on line 20 ends with `[ \t]*$`. Under Python `re.MULTILINE`, `$` matches only before `\n` or end of input, and `[ \t]*` excludes `\r`. The opening fence on line 19 matches CRLF lines via `[^\n]*\n`, whereas the closing fence never matches a `\r\n`-terminated line.
- **Risk**: When a Markdown cell contains `\r\n` line endings and a fenced code block, `strip_html_styles` consumes the rest of the cell through `\Z`. Rendered `<style>` blocks and inline `style` attributes after the code block remain unstripped and break MDX compilation in Docusaurus.
- **Suggested Fix**: Replace `[ \t]*$` with `[ \t]*\r?$` on line 20 of `tools/docgen/docgen/website_markdown.py`. Add a CRLF fenced-block test case to `tools/ci/tests/test_website_doctest.py`.

### Issue 3: Website landing page Docker tab contradicts updated Docker documentation and links to a missing file
- **Severity**: Medium
- **File**: website/src/pages/index.js
- **Line(s)**: 449-473
- **Description**: This PR updates `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, and `tools/docker/demo/README.md` to replace `mcr.microsoft.com/mmlspark/release` with local demo image build instructions. This PR also edits `website/src/pages/index.js`, but lines 449-473 still instruct users to run `mcr.microsoft.com/mmlspark/release` and link to `https://github.com/microsoft/SynapseML/blob/master/docs/docker.md`, which does not exist in `docs/`.
- **Risk**: Website visitors follow homepage Docker instructions that contradict the updated installation guides, pull a stale or mismatched container image, and hit a 404 documentation link.
- **Suggested Fix**: Update `<TabItem value="Docker">` in `website/src/pages/index.js` to match `README.md` and `docs/Get Started/Install SynapseML.md`, directing users to build the demo image locally and linking to `<Link to={useBaseUrl("docs/next/Reference/Docker%20Setup")}>`. Add a regression check in `website/test/installDocs.test.js` that rejects `mcr.microsoft.com/mmlspark/release` and `docs/docker.md` in `website/src/pages/index.js`.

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