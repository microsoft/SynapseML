---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 4
timestamp: "2026-12-18T19:40:39Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "74da97f39d0e4832d2e62216e5c410c4c6d2ab914afa8c907d5fa0f2c7a329a8"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-4-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/website_markdown.py` (lines 1-88), `tools/docgen/docgen/channels.py` (lines 1-64), and `tools/ci/tests/test_website_doctest.py` (lines 1-140) line by line against CommonMark rules for containers, lazy continuations, inline code spans, and HTML blocks.
- [x] Inspected `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `scripts/release/test_release_config.py`, `scripts/release/test_release_ops.py`, and `scripts/release/test_release_version.py`; verified UTF-16/UTF-32 JSON byte decoding, O(N) depth checking, legacy Maven operation migration, and optional Azure build `repository.name` validation.
- [x] Inspected `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, `build.sbt`, and `tools/ci/tests/test_pipeline_yaml.py`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID`, `EsrpRelease@14` configuration, and `InternalCompat` OSS wheel packaging and PEP 440 version checks.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, and their corresponding unit tests.
- [x] Inspected `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, `deep-learning/src/test/python/synapsemltest/hf/test_hugging_face_sentence_embedder_params.py`, `.github/skills/synapseml-branches/`, `.github/workflows/codeql.yml`, `website/package.json`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/`, and modified docs and notebooks.
- [ ] Local test execution skipped because this review runs in read-only inspection mode; caller-supplied validation evidence was reviewed without claiming local execution.

## Issues

### Issue 1: Container exit resets `can_indent` and misclassifies lazy paragraph continuations as indented code
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 42-46, 64-65
- **Description**: In `_code_lines`, the container-exit branch at line 45 unconditionally sets `can_indent = True`. In CommonMark, a 4-space-indented line that directly follows an open paragraph inside a blockquote (`> Quote\n    <p style="color: red">text</p>`) or a wide list marker (`100. Item\n    <p style="color: red">text</p>`) is a lazy paragraph continuation, not an indented code block. Setting `can_indent = True` makes line 64 match `content.startswith("    ")` and yield `(line, True)`.
- **Risk**: `strip_html_styles` skips rendered HTML on lazy continuation lines. Inline `style="..."` attributes remain in exported Markdown and break Docusaurus MDX compilation or leak CSS into the website.
- **Suggested Fix**: Remove `can_indent = True` from line 45. When the prior line inside the exited container is blank, fenced code, indented code, or a marker-only line, `can_indent` is already `True`. Keeping `can_indent` unchanged preserves `False` for open paragraphs. Add regression tests in `tools/ci/tests/test_website_doctest.py` for blockquote and wide-list lazy continuations.

### Issue 2: `_INLINE` lookbehind rejects inline code spans immediately after an escaped backtick
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 19-23
- **Description**: `_INLINE` requires `(?<!`)` before `(?P<ticks>`+)`. On input such as `` \``<b style="color: red">` ``, the first branch `\\[\\`<]` consumes indices 0 through 2 (`` \` ``). At index 2, `(?<!`)` inspects index 1 of the original string, finds `` ` ``, and fails. The matcher skips the code span and matches `<b style="color: red">` as rendered HTML. The same failure occurs for multi-backtick spans immediately following `` \` ``.
- **Risk**: `strip_html_styles` corrupts inline Markdown code examples that immediately follow an escaped backtick by removing `style=` attributes from code text.
- **Suggested Fix**: Remove the leading `(?<!`)` from the code-span branch and add a fallback `` |`+ `` branch before `|{_HTML.pattern}` so unmatched backtick runs are consumed as a full token without restarting mid-run:
  ```python
  _INLINE = re.compile(
      r"\\[\\`<]"
      r"|(?P<ticks>`+)(?!`)(?:(?!\r?\n[ \t]*\r?\n).)*?(?<!`)(?P=ticks)(?!`)"
      r"|`+"
      rf"|{_HTML.pattern}",
      _HTML.flags,
  )
  ```
  Add regression tests in `tools/ci/tests/test_website_doctest.py` for `` \``<b style="color: red">` `` and `` \```<b style="color: red">`` ``.

### Issue 3: Blank lines followed by 4-space indentation inside `<style>` or HTML comments split blocks across `groupby` chunks
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 64-68, 84-87
- **Description**: `_code_lines` does not track open multiline `<style>` or `<!-- ... -->` HTML blocks. CommonMark Type 1 (`<style>`) and Type 2 (`<!--`) HTML blocks do not terminate on blank lines. On `<style>\n\n    td { color: red; }\n</style>`, the blank line sets `can_indent = True` and the indented CSS rule yields `(line, True)`. `groupby` splits `<style>` and `</style>` into separate non-code chunks, so `_INLINE` fails to match `(?P<css>...)`. On `<!--\n\n    note\n<p style="color: red">text</p>\n-->`, splitting across the indented line removes `<!--` from the chunk containing `<p style="color: red">` and strips the attribute inside the HTML comment.
- **Risk**: Rendered `<style>` blocks with blank lines and indented CSS rules survive unstripped and break MDX rendering or inject global CSS. HTML comments with blank lines and indented text lose attributes inside commented-out markup.
- **Suggested Fix**: Track open multiline `<style` and `<!--` HTML blocks in `_code_lines` until a line contains the matching `</style>` or `-->` terminator. Yield `(line, False)` for every line inside an open HTML block without entering indented-code or fence detection so `groupby` keeps the entire HTML block in one chunk. Add regression tests in `tools/ci/tests/test_website_doctest.py` for both `<style>` and `<!-- ... -->` blocks containing a blank line followed by a 4-space-indented line.

### Issue 4: `_LIST` computes wrong indentation for empty-first-line list items and matches non-interrupting markers in open paragraphs
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 16, 55-58
- **Description**: `_LIST` and line 56 always use `marker.end()` as the list container indentation and match without checking `can_indent`. This causes three CommonMark violations:
  1. On `-\n     <p style="color: red">text</p>` (no space after `-`, 5 spaces on line 2), `marker.end()` is `1` instead of `W + 1 = 2`. Stripping 1 space leaves 4 spaces, so line 64 classifies rendered HTML as indented code and keeps `style="color: red"`.
  2. On `-   \n      <p style="color: red">code</p>` (3 spaces after `-`, 6 spaces on line 2), `marker.end()` is `4` instead of `W + 1 = 2`. Stripping 4 spaces leaves 2 spaces, so `_code_lines` misses the indented code block and strips `style="color: red"`.
  3. On `Some text\n2.     <p style="color: red">text</p>` or `Some text\n*\n     <p style="color: red">text</p>`, `_LIST` matches while `can_indent` is `False` and sets `can_indent = True`. CommonMark forbids empty list items and ordered markers other than `1.` or `1)` from interrupting an open paragraph. The continuation line is misclassified as indented code and keeps `style="color: red"`.
- **Risk**: `strip_html_styles` leaves rendered inline CSS in list-item and paragraph-continuation HTML, and rewrites code examples inside empty-first-line list items.
- **Suggested Fix**: Capture the list marker without trailing spaces in `_LIST`, for example `r"( {0,3}(?:[-+*]|\d{1,9}[.)]))(?: {1,4}(?! )| |$)"`. When `not can_indent`, reject `_LIST` matches whose remainder `content[marker.end():]` is blank or whose marker starts with a digit and is not `1.` or `1)`. When the remainder after an accepted list marker is blank, append `len(marker[1]) + 1` to `containers` instead of `marker.end()`. Add regression tests in `tools/ci/tests/test_website_doctest.py` covering all three cases.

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

## Driver resolution on `0ec4bf2f62a7a8f5023952055c4d82c3b2a7da54`

The filter in `tools/docgen/docgen/website_markdown.py` separates
paragraphs and retains multiline style blocks and comments. The scanner
checks list width, quotes, headings, breaks, and matching fence markers.
It preserves code after an escaped backtick and handles unquoted styles.
Sixteen new cases failed before this change. All 54 website doctests and
nine real exports passed. Output stayed identical for all 643 existing
Markdown cells across 63 notebooks.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
