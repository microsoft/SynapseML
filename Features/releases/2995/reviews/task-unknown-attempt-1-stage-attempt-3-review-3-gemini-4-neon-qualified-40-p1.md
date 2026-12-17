---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 3
timestamp: "2026-12-17T08:10:11Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "84d0390b4b3bed6635614f84f7667e67df812f75d0fefc7eb39570d408458473"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-3-gemini-4-neon-qualified-40-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `tools/docgen/docgen/website_markdown.py` (lines 1-350), `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` for regex backtracking, CommonMark block-state transitions, blockquote exits, blank-line boundaries, and notebook cell/output sanitation.
- [x] Verified snapshot isolation and failure modes across `project/ReleaseVersion.scala`, `pipeline.yaml` (`FabricE2E` job variables and evidence collection), `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Verified runtime edge cases in updated notebooks and guides (`docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `docs/Get Started/Set up Cognitive Services.ipynb`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `docs/Quick Examples/**`, `docs/Use with MLFlow/Overview.md`, and `README.md`) against `core/src/main/python/synapse/ml/core/platform/Platform.py`, `tools/docker/demo/Dockerfile`, and `tools/ci/get_python_version.sh`.
- [x] Verified `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`; no commands were executed in this read-only review (caller-supplied evidence: 60 Node 24 PR-preview tests, 114 pipeline/SBT checks on unchanged CI source, and 41 docgen tests passed locally; no live release or publisher tests).

## Issues

### Issue 1: Unflushed `pending` buffer on `raw_html` blockquote exit and blank lines deletes content or leaves HTML styles intact
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 163-185
- **Description**: `_strip_markdown_html_styles` clears `raw_html` on a blockquote depth drop (`q_depth < html_q`, lines 165-166) without calling `flush()` or setting `can_start_indented = True`. It also appends blank lines outside `raw_html` (lines 182-185) without calling `flush()`. Because `_MARKDOWN_INLINE` runs with `re.DOTALL`, the `css` and `<!--.*?-->` patterns match across blank lines and exited blockquotes inside the buffered `pending` text.
- **Risk**: An unclosed `<style>` inside an exited blockquote (`> <style>\n> td {}\n\nKeep\n\n<style>p{}</style>`) or inline before a blank line (`Use <style> carefully.\n\nKeep\n\n<style>p{}</style>`) matches to a later `</style>` and deletes all intermediate prose. An unclosed `<!--` in the same positions spans to a later `-->` and shields intermediate HTML elements (`<img style="..."/>`), leaving string `style` attributes that break MDX builds. When a blockquote containing `raw_html` exits directly onto a non-blank 4-space indented line (`> para\n> <!-- unclosed\n    <img style="..."/>`), `can_start_indented` remains `False` and strips styles inside the indented code block.
- **Suggested Fix**: In `_strip_markdown_html_styles`, call `flush()`, set `raw_html = None`, and set `can_start_indented = True` when `q_depth < html_q`. In the `if is_blank:` branch (reached only when `raw_html is None`), call `flush()` and append `raw_line` directly to `out`. Add regression tests in `tools/ci/tests/test_website_doctest.py` for unclosed `<style>` and `<!--` across blockquote exits, blank lines, and indented code immediately after a blockquote `raw_html` exit.

### Issue 2: Non-blank block boundaries do not flush `pending`, allowing `_INLINE_CODE` to shield rendered HTML and `<style>` blocks
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 176-180, 200-246, 259-284
- **Description**: `_MD_LINE_CONT` stops `_INLINE_CODE` only at blank lines, not at other CommonMark block boundaries. `_strip_markdown_html_styles` does not call `flush()` when entering a deeper blockquote (`q_depth > prev_quote_depth`), starting a new list item (`in_new_list_item`), processing an ATX heading or thematic break (`_ATX_HEADING`, `_THEMATIC_BREAK`), or entering and exiting a `<style>` or `<!--` HTML block.
- **Risk**: An unmatched backtick in one block pairs with a backtick in a subsequent block across a heading (`# Title with \`\n<img style="width: 50%"/> and \`code\``), tight list item (`- Item with \`\n- <img style="width: 50%"/> and \`code\``), thematic break, blockquote entry, or `<style>` block (`Paragraph with \`\n<style>\ntd { color: red; }\n</style>\nUse \`foo\`.`). `_INLINE_CODE` consumes the intermediate HTML or `<style>...</style>` block verbatim, leaving raw CSS or string `style` attributes that break MDX compilation.
- **Suggested Fix**: Call `flush()` before processing a deeper blockquote (`q_depth > prev_quote_depth`), before starting a new list item (`in_new_list_item`), before and after each `_ATX_HEADING` or `_THEMATIC_BREAK` line, before starting a `<style>` or `<!--` HTML block, and after closing a `<style>` or `<!--` HTML block. Add regression tests in `tools/ci/tests/test_website_doctest.py` covering unmatched backticks before `<style>` blocks, ATX headings, thematic breaks, tight list items, and blockquotes.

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