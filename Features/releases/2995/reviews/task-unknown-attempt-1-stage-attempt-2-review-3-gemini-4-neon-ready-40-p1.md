---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-17T06:05:16Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "e5f84bc0c554940418b937822f0fdb2f68965eed6b27123854b749d0f3fc49b8"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-3-gemini-4-neon-ready-40-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` for CommonMark, CRLF, HTML-block, and `nbconvert` output boundary conditions; found four concrete edge-case defects.
- [x] Audited `project/ReleaseVersion.scala`, `project/build.scala`, `pipeline.yaml`, `templates/publish.yml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py` for `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, concurrency isolation, task/job retry overwrite semantics, PEP 440 conversion, and release-tag precedence; verified fail-closed handling and preservation of `condition: false` on Spark 4.0.
- [x] Audited updated notebooks (`docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Analyze Celebrity Quotes.ipynb`, `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`) against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/Geocoders.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/MiniBatchTransformer.scala`, and `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceCausalLMTransform.py`; verified ANSI-safe `get(..., 0)`, `FlattenBatch` restoration, and chat-template UDF return type.
- [x] Audited `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `docs/Quick Examples/**`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Use with MLFlow/Overview.md`, `website/docusaurus.config.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`; verified consistent SHA pins, version-relative links, Scala `sys.env(...)` typing, and supplied local validation evidence (59 Node 24 PR-preview tests passed with no skips; 114 pipeline/SBT checks passed on unchanged CI source; no commands executed during this read-only review).

## Issues

### Issue 1: CRLF line endings break closing code fences in Markdown style stripping
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 18-20
- **Description**: The closing-fence pattern uses `[ \t]*$` with `re.MULTILINE`. Python `re.MULTILINE` matches `$` only before `\n` or at end of string, not before `\r\n`. When a Markdown cell contains CRLF line endings (including JSON-escaped `\r\n` inside `.ipynb` `"source"` strings that `.gitattributes` does not rewrite), the opening fence matches `[^\n]*\n`, while the closing fence ```` ```\r\n ```` fails to match. The non-greedy `.*?` consumes through `\Z` and treats the rest of the cell as code.
- **Risk**: Every rendered `<style>` element and HTML `style="..."` attribute after the first fenced code block in a CRLF Markdown cell remains unstripped. Docusaurus MDX rejects string `style` props and fails the website build.
- **Suggested Fix**: Allow an optional carriage return before `$` on closing fence lines (`[ \t]*\r?$`), or normalize `\r\n` to `\n` before matching. Add a CRLF regression test to `tools/ci/tests/test_website_doctest.py`.

### Issue 2: Fence matching misclassifies indented code and line-initial inline code spans as unclosed fences
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 18-22
- **Description**: Two CommonMark §4.5 boundary conditions cause `_MARKDOWN` to open a false code fence that consumes through `\Z`. First, line 18 allows unbounded leading whitespace (`[ \t]*`) before the indented-code branch on line 21. A 4-space-indented code line showing a fence (such as `    ```python`) matches as an opening fence instead of an indented code line. Second, line 19 accepts any `[^\n]*\n` info string after backticks. A line-initial inline code span with three or more backticks (such as ```` ```a`b``` text ````) matches as an opening backtick fence instead of the inline `ticks` branch.
- **Risk**: Without a closing fence, `_MARKDOWN` skips style stripping for all rendered HTML in the rest of the cell. Remaining string `style="..."` attributes and `<style>` blocks break Docusaurus MDX compilation.
- **Suggested Fix**: Limit opening and closing fence indentation after container markers to 0-3 spaces (` {0,3}`). Separate backtick fences from tilde fences and disallow `` ` `` in backtick fence info strings (`[^`\n]*`). Add tests for both patterns in `tools/ci/tests/test_website_doctest.py`.

### Issue 3: Unconditional 4-space and tab rule skips HTML style stripping in HTML blocks and nested lists
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 21
- **Description**: The indented-code branch `rf"|^{_QUOTES}(?: {{4}}| {{0,3}}\t)[^\n]*"` skips every line starting with four spaces or a tab without checking block context. In CommonMark §4.4 and §5.2, 4-space-indented lines inside multi-line HTML blocks (such as `<div>\n    <img style="width: 50%"/>\n</div>` or indented `<table>` rows), paragraph continuations, or 4-space-nested list items (such as `- item\n    - <img style="float: center;"/>`) render as HTML rather than code.
- **Risk**: Rendered HTML elements on 4-space-indented or tab-indented lines retain string `style="..."` attributes and `<style>` elements. Docusaurus MDX fails to compile those pages.
- **Suggested Fix**: Track CommonMark block state or parse Markdown cells with a CommonMark parser (such as `mistletoe`, already listed in `environment.yml`) so stripping skips only true indented code blocks and strips styles inside HTML blocks and nested lists. Add tests for indented HTML in `<div>` blocks and 4-space nested list items in `tools/ci/tests/test_website_doctest.py`.

### Issue 4: Pre-export notebook stripping omits `text/markdown` outputs and `raw` cells
- **Severity**: Low
- **File**: `tools/docgen/docgen/channels.py`
- **Line(s)**: 40-48
- **Description**: Moving style stripping ahead of `MarkdownExporter` restricts stripping to `cell.cell_type == "markdown"` and `output.data["text/html"]`. `nbconvert.MarkdownExporter` also writes `output.data["text/markdown"]` (such as `IPython.display.Markdown` outputs) and eligible `raw` cells directly into the generated `.md` file. The previous post-export regex pass stripped `style="..."` across all exported outputs and cells.
- **Risk**: A notebook with a `text/markdown` display output or a `raw` cell containing `<style>` or `style="..."` emits unstripped CSS into `website/docs/**/*.md` and breaks Docusaurus MDX compilation.
- **Suggested Fix**: Strip `output.data["text/markdown"]` with `strip_html_styles(..., markdown=True)` in `WebsiteChannel.process`. Strip `raw` cell `source` when `metadata.raw_mimetype` is unset, `text/markdown` (`markdown=True`), or `text/html` (`markdown=False`). Add test coverage in `tools/ci/tests/test_website_doctest.py`.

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

### Issue 4
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending