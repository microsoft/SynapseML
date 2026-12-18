---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 17
round: 4
timestamp: "2026-12-18T21:00:21Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "e311ab610be1753ab5b7a15487d9eec6eb8d55442e68c2417571dbb938899bb4"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-17-review-4-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified UID-default codegen and runtime transfer logic line by line across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`; constructors, `java_obj` wrapping, `copy()`, `clear()`, and load-time refresh paths match.
- [x] Audited the Markdown HTML style stripper state machine and regexes in `tools/docgen/docgen/website_markdown.py` (lines 7-128), caller integration in `tools/docgen/docgen/channels.py` (lines 35-58), and unit tests in `tools/ci/tests/test_website_doctest.py` (lines 20-143); confirmed 3 CommonMark 0.31.2 state-machine and regex defects.
- [x] Verified release version calculation, PEP 440 normalization, and CI/build changes across `build.sbt`, `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `pipeline.yaml`, `templates/publish.yml`, `tools/ci/get_sbt_version.sh`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/test_release_version.py`, `.github/workflows/pr-validation.yml`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/fabric/FabricOperations.scala`.
- [x] Inspected website metadata, artifact locks, components, and tests in `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/docusaurus.config.js`, `website/versions.json`, `website/test/published-spark-ports.lock`, and `website/test/{guideExamples,documentationTable,notebookCode,installDocs}.test.js`.
- [x] Cross-checked `README.md`, `start`, `tools/docker/demo/{Dockerfile,init_notebook.py,README.md}`, `tools/docker/minimal/Dockerfile`, updated docs and notebooks under `docs/`, and matching `website/versioned_docs/version-1.2.1/` files against Scala stage APIs (`AnalyzeText`, `ComputerVision`) and runtime coordinates.
- [ ] Local test execution: not applicable in read-only review mode; relied on direct source inspection and supplied validation evidence.

## Issues

### Issue 1: `_blocks()` misclassifies lazy paragraph continuations after list items and blockquotes
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py` (also `tools/ci/tests/test_website_doctest.py`)
- **Line(s)**: `50-60, 90-101` (`tools/ci/tests/test_website_doctest.py`: `63`)
- **Description**: When a line exits an open container in `_blocks()`, line 59 sets `boundary = bool(indent) or not content.startswith("    ")`. This check introduces three CommonMark 0.31.2 logic errors: (1) For a list item with `indent >= 5` (for example, `100. First`, `   - First`, or `-    First`) followed without a blank line by a 4-space continuation (`    <b style="color: red">`), `bool(indent)` evaluates to `True`. Line 95 clears `paragraph`, and line 100 yields the continuation line with `code=True`. Under CommonMark 0.31.2 Sections 4.4 and 5.2, an indented code block does not interrupt an open paragraph; the line is a lazy paragraph continuation with rendered HTML. `tools/ci/tests/test_website_doctest.py` line 63 encodes this inverted expectation for `'100. First\n    <b style="color: red">'`. (2) For a multiline inline code span that wraps onto a lazy continuation line of a list item (``- First `<b style="color: red">\nsecond` ``) or blockquote (``> First `<b style="color: red">\nsecond` ``), line 59 sets `boundary = True` and flushes line 1 before reading line 2. `_INLINE` sees an unmatched backtick on line 1 and strips `style="color: red"` from the code span. (3) Because `_blocks()` relies on container exit instead of CommonMark Type 6 block-HTML detection, a top-level paragraph followed by block HTML (``Unmatched `\n<p style="color: red">Example</p> `<b style="color: blue">example</b>` ``) stays in one block. `_INLINE` pairs line 1's unmatched backtick with the opening backtick on line 2, leaves `<p style="color: red">` unstripped, and strips `style="color: blue"` from the inline code span.
- **Risk**: Rendered HTML `style` attributes after wide list markers or top-level paragraphs with unmatched backticks remain unstripped and break Docusaurus MDX compilation. Multiline inline code spans across lazy continuation lines lose `style` attributes and corrupt code examples.
- **Suggested Fix**: Remove `boundary = bool(indent) or not content.startswith("    ")` on line 59 so container exit keeps an open `paragraph` across lazy continuation lines. Add a CommonMark Type 6 block-HTML start matcher (for block tags such as `<p`, `<div`, and `<table`) that sets `boundary = True` to flush any prior `paragraph` before appending the HTML line to a new `paragraph`. Update `tools/ci/tests/test_website_doctest.py` line 63 to separate `'100. First\n\n    <b style="color: red">'` (indented code after a blank line) from `'100. First\n    <b style="color: red">'` (rendered HTML in a lazy continuation), and add tests for multiline inline code spans on lazy continuation lines and top-level ``Unmatched `\n<p ...>``.

### Issue 2: `_blocks()` leaks `raw_end` past closed blockquote and list containers
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: `41-60`
- **Description**: `_blocks()` evaluates `if raw_end:` on lines 41-47 before running the `containers` loop on lines 50-60. Unlike `fence`, which clears on container exit at line 57, `raw_end` stays active after a blockquote or list item closes. Under CommonMark 0.31.2 Sections 5.1 and 5.2, an unclosed `<!--` comment or `<style>` block inside a container terminates when that container ends. For `> <!--\n> unclosed\n\n~~~html\n<b style="color: blue">code</b>\n~~~`, `_blocks()` skips `_FENCE` detection and yields the tilde-fenced code block with `code=False`, so `strip_html_styles()` strips `style="color: blue"` from code. For `> <!--\n> unclosed\n\n<p style="color: red">visible</p>\n\n<!-- later -->`, `_blocks()` buffers lines 1-6 into one block, and `_HTML` matches `<!--.*?-->` across the closed blockquote boundary, leaving `<p style="color: red">` unstripped. The same leak occurs for unclosed `<!--` or `<style>` blocks inside list items.
- **Risk**: An unclosed HTML comment or `<style>` tag inside a blockquote or list item corrupts subsequent fenced or indented code blocks and leaves later rendered HTML `style` attributes unstripped, which breaks MDX compilation.
- **Suggested Fix**: Move the `containers` loop (lines 50-60) ahead of `if raw_end:` (lines 41-47). When a container exits while `raw_end` is active, yield `("".join(paragraph), False)`, reset `paragraph = []` and `raw_end = None`, and process the current line normally. Add tests in `tools/ci/tests/test_website_doctest.py` for unclosed `<!--` and `<style>` blocks inside blockquotes and list items followed by rendered HTML, later closing tags, and tilde-fenced code blocks.

### Issue 3: `_RAW` misses `<style` at end-of-line after `rstrip("\r\n")` removes the newline
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: `18, 40`
- **Description**: Line 40 computes `content = line.rstrip("\r\n").expandtabs(4)`, which removes the line terminator. Line 18 defines `_RAW = re.compile(r" {0,3}(<!--|<style(?=[\s>]))", re.IGNORECASE)` and requires whitespace or `>` after `<style`, unlike `_LIST` on line 15 (`(?= |$)`) and `_HEADING` on line 17 (`(?: |$)`). Under CommonMark 0.31.2 Section 4.6 (Type 1 HTML blocks), `<style` followed immediately by end-of-line starts a raw `<style>` block, and `_HTML` on line 10 matches `<style\n...>`. For `<style\n>\ntd { color: red; }\n</style>` or `<style\n  type="text/css">\n\n    td { color: red; }\n</style>`, `_RAW.match(content)` returns `None`, so `_blocks()` splits the `<style>` element on the `>` blockquote marker or blank line instead of setting `raw_end`.
- **Risk**: Multiline `<style>` opening tags that break immediately after `<style` bypass raw-block tracking, split across separate blocks, and remain in the generated Markdown, which breaks Docusaurus MDX rendering.
- **Suggested Fix**: Update `_RAW` on line 18 to `re.compile(r" {0,3}(<!--|<style(?=[\s>]|$))", re.IGNORECASE)`. Add tests in `tools/ci/tests/test_website_doctest.py` for `<style\n>\ntd { color: red; }\n</style>` and `<style\n  type="text/css">\n\n    td { color: red; }\n</style>`.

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

## Driver resolution on `0dea611eaf89c09d4d1ddcb0aec650aee5f15da7`

The exporter now keeps tags within their boundaries, masks active quote markers, tracks adjacent multiline style blocks and comments, and ends raw blocks on container exit. Lazy paragraph continuations retain their inline code. The 18 regression cases failed before the change. All 72 tests and nine notebook exports passed. Output stayed identical for 643 Markdown cells across 63 notebooks.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
