---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 5
timestamp: "2026-12-17T06:16:22Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "132ef3ed3dc8f55ab586b27f66699aa220fac71763608f9e243990f7b9b72d3d"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-5-gemini-4-neon-ready-41-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala` (lines 11-21) and `scripts/release/test_release_version.py` (lines 94-112); verified positive, negative, malformed-macro, whitespace/newline, `pythonizedVersion`, `mayOverwrite`, and `SYNAPSEML_RELEASE_TAG` precedence assertions for `SYNAPSEML_FABRIC_SNAPSHOT_ID`.
- [x] Inspected `pipeline.yaml` (lines 603-726) and `tools/ci/tests/test_pipeline_yaml.py` (lines 487-501, 796-802, 1034-1116); verified job-scope isolation across `pipeline.yaml` and `templates/` plus parametrized bash execution for `snapshot_id` values `"123-2"`, `""`, and `None`.
- [x] Inspected `tools/docgen/docgen/channels.py` (lines 37-57), `tools/docgen/docgen/website_markdown.py` (lines 7-43), `tools/ci/tests/test_website_doctest.py` (lines 20-59), `website/test/notebookCode.test.js` (lines 1-26), `.github/workflows/website-deploy.yml`, and searched `docs/` notebooks for `"output_type"` and `"text/html"` (0 matches), identifying untested paths in Issues 1 and 2.
- [x] Inspected `website/docusaurus.config.js` (lines 85-93), `website/src/installArtifacts.js`, `website/test/guideExamples.test.js` (lines 1-141), `website/test/installDocs.test.js` (lines 36-44), and target guides (`README.md`, `docs/Overview.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `docs/Use with MLFlow/Overview.md`, `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`); verified assertions cover the updated links, coordinates, SAR parameter, MLflow Python syntax, and `DocTable` metadata.
- [x] Inspected workflow pin updates (`.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`) and remaining documentation/notebook updates (`Geospatial Services.ipynb`, `Quickstart - Flooding Risk.ipynb`, `Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `Quickstart - Analyze Celebrity Quotes.ipynb`, `Set up Cognitive Services.ipynb`, cognitive `_*.md` `sys.env` updates, and Docker/Developer/.NET guides); reviewed supplied validation evidence (59 Node 24 PR-preview tests passed with no skips, 114 pipeline/SBT checks passed) without executing commands in this read-only review.

## Issues

### Issue 1: `WebsiteChannel.process` notebook and HTML output stripping lack test coverage
- **Severity**: Medium
- **File**: tools/docgen/docgen/channels.py
- **Line(s)**: 40-50
- **Description**: `WebsiteChannel.process` adds pre-export notebook traversal that strips HTML styles from markdown cells and `outputs[*].data["text/html"]` entries. `tools/ci/tests/test_website_doctest.py` calls only `strip_html_styles` directly and does not execute `WebsiteChannel.process`. `website/test/notebookCode.test.js` inspects only `code` cells in generated Markdown and does not check style removal in markdown cells or outputs. No committed notebook under `docs/` contains cell outputs, so lines 43-48 never execute in unit tests or `.github/workflows/website-deploy.yml`.
- **Risk**: Regressions in cell-type filtering, `markdown=False` forwarding, output dictionary handling, or `MarkdownExporter` integration pass all local and CI test suites undetected. Broken `text/html` output sanitization remains invisible until a notebook with saved HTML outputs enters the website build and fails MDX compilation.
- **Suggested Fix**: Extract notebook cell and output sanitization into a pure helper (for example, `strip_notebook_styles` in `tools/docgen/docgen/website_markdown.py`) and call it from `WebsiteChannel.process`. Add unit tests in `tools/ci/tests/test_website_doctest.py` for markdown cells, preserved code cells, `text/html` outputs containing indented HTML and `<style>` blocks, and outputs without `data` or `text/html`. Assert in `website/test/notebookCode.test.js` or a `docgen` integration test in `.github/workflows/website-deploy.yml` that generated notebook Markdown removes HTML styles from rendered cells while keeping code cells unchanged.

### Issue 2: New regex branches in `website_markdown.py` lack regression assertions
- **Severity**: Low
- **File**: tools/ci/tests/test_website_doctest.py
- **Line(s)**: 20-59
- **Description**: `tools/docgen/docgen/website_markdown.py` introduces four regex branches without regression coverage in `tools/ci/tests/test_website_doctest.py`: HTML comment preservation (`<!--.*?-->` on line 9), `<style>` attribute and boundary handling (`<style(?=[\s>])[^>]*>` on line 10, including `markdown=False` and tag names prefixed with `style`), multi-backtick inline code spans (line 22), and the `|{_QUOTED}` alternative in `_ATTRIBUTE` (line 27). In `test_website_keeps_code_and_strips_only_rendered_html_styles`, `data-style="keep"` relies only on `(?<=\s)` and `alt="x > y"` contains no `style=` text, so deleting `|{_QUOTED}` leaves all tests passing.
- **Risk**: Future regex edits break comment preservation, corrupt `style=` substrings inside other HTML attributes, misparse `<style scoped>` blocks in HTML outputs, or strip HTML inside multi-backtick code spans without failing any unit test.
- **Suggested Fix**: Add unit tests in `tools/ci/tests/test_website_doctest.py` for: (1) HTML comments containing `<style>` and `style="..."` in both `markdown=True` and `markdown=False` modes, (2) a tag with `style=` inside another quoted attribute value (for example, `<img title='a style="keep"' style="drop"/>`), (3) `<style scoped>` blocks under `markdown=False` and a `<styled-box style="color: red">` tag, and (4) a multi-backtick inline code span containing `<b style="color: red">`.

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