---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 5
timestamp: "2026-12-17T08:54:23Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "a4cb465b672511f7f7bcae30db0e76de5af5e3caf9d3487017ebf16983df2ced"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-5-gemini-4-neon-narrow-40-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `project/ReleaseVersion.scala` (lines 11-20) against `scripts/release/test_release_version.py` (lines 94-112): confirmed positive, negative (17 malformed IDs), `-SNAPSHOT` suffix, `BuildUtils.pythonizedVersion`, `mayOverwrite("maven", ...)`, and release-tag precedence assertions cover every new branch.
- [x] Audited `pipeline.yaml` (FabricE2E `SYNAPSEML_FABRIC_SNAPSHOT_ID` and `run-metadata.txt` logging) against `tools/ci/tests/test_pipeline_yaml.py` (lines 487-501, 712-724, 950-1034): confirmed job-isolation checks, `FabricE2E` `condition is False` preservation for Spark 4.0, and real-bash execution across populated, empty, and unset `snapshot_id` values.
- [x] Audited `tools/docgen/docgen/channels.py` (lines 37-50) and `tools/docgen/docgen/website_markdown.py` (lines 7-43) against `tools/ci/tests/test_website_doctest.py` (lines 20-58), `website/test/notebookCode.test.js` (lines 1-26), and all 62 notebooks under `docs/**/*.ipynb` (594 code cells, zero non-empty outputs or `text/html` data blocks).
- [x] Audited `website/test/guideExamples.test.js` (lines 1-145) and `website/test/installDocs.test.js` (lines 36-56) against modified docs and website config (`docs/Overview.md`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `docs/Reference/Docker Setup.md`, `README.md`, `docs/Use with MLFlow/Overview.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, and updated AI Services/OpenAI/Regression/Other Algorithms notebooks).
- [x] Reviewed supplied validation evidence without claiming local test execution: 60 Node 24 PR-preview tests passed with no skips on real converted notebooks, and 114 pipeline/SBT checks passed on unchanged CI source; no live release or publisher tests ran.

## Issues

### Issue 1: Untested WebsiteChannel.process notebook sanitization and text/html output path
- **Severity**: Medium
- **File**: tools/docgen/docgen/channels.py
- **Line(s)**: 37-50
- **Description**: `WebsiteChannel.process` introduces pre-export HTML style stripping for markdown cells (lines 41-42) and `text/html` cell outputs (lines 43-48), but no test invokes `WebsiteChannel.process`. `tools/ci/tests/test_website_doctest.py` calls only `strip_html_styles` directly. `website/test/notebookCode.test.js` verifies only that code cells remain in generated `website/docs/**/*.md` files and does not verify that markdown HTML styles disappear. Every one of the 62 notebooks (594 code cells) under `docs/` has empty outputs (`[]`), so the `outputs`/`text/html` branch on lines 43-48 never executes during unit tests or real-notebook preview runs.
- **Risk**: Regressions in cell iteration, markdown-cell stripping, or `text/html` output stripping pass both `test_website_doctest.py` and `notebookCode.test.js` undetected. A future notebook with saved HTML outputs (such as pandas DataFrame tables) breaks MDX compilation during website builds.
- **Suggested Fix**: Keep the upstream exporter unchanged and add an integration test that runs `WebsiteChannel.process` on a temporary `.ipynb` fixture containing a markdown cell with rendered HTML styles and fenced code, a code cell with `<style>`/`style=` literals, a `text/html` output with indented `<style scoped>` and inline `style=`, and non-HTML `stream` and `text/plain` outputs. Assert that the generated `.md` file preserves code and non-HTML outputs and removes rendered styles from markdown and `text/html` outputs. In `website/test/notebookCode.test.js`, also assert that rendered HTML `style=` attributes from `docs/**/*.ipynb` markdown cells do not remain outside code blocks in generated `website/docs/**/*.md`.

### Issue 2: Untested defensive regex branches in strip_html_styles
- **Severity**: Low
- **File**: tools/ci/tests/test_website_doctest.py
- **Line(s)**: 20-58
- **Description**: The three new unit tests leave explicit defensive branches in `tools/docgen/docgen/website_markdown.py` uncovered: HTML comments containing `<style>` or `style=` (line 9), the `|{_QUOTED}` guard in `_ATTRIBUTE` for `style=` inside another quoted attribute value (lines 26-29), the `<style(?=[\s>])` tag-prefix guard and `<style>` attributes or closing whitespace (line 10), `<style>` block removal when `markdown=False` (lines 10, 42), case-insensitive `<STYLE>`/`STYLE=` and spaced `style = "..."` matching (lines 12, 26-29), multi-backtick inline code spans (line 22), and unclosed fences (line 20).
- **Risk**: Silent removal or breakage of any of these regex guards passes all existing tests and corrupts non-style HTML attributes, HTML comments, or pandas HTML `<style scoped>` outputs during notebook export.
- **Suggested Fix**: Add focused parametrized cases in `tools/ci/tests/test_website_doctest.py` that exercise HTML comments containing styles, another quoted attribute containing `style="..."`, a `<styled style="...">` tag, an indented `<style scoped>...</style >` block with `markdown=False`, uppercase `STYLE = "..."`, multi-backtick inline code, and an unclosed fenced block.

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