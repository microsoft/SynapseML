---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 3
timestamp: "2026-12-18T19:43:49Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "374d8df0ae71ee34a971456d30ab864e3b8d9b304ffe6c2adfb5acbfcba13aea"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-3-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 6
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited Markdown/HTML style-stripping scanner, channel integration, and tests in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`; confirmed six CommonMark/HTML boundary defects in `website_markdown.py`.
- [x] Audited Scala/Python codegen, UID-based defaults, parameter validation, and bridge setters in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translator/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/AIFoundryChatCompletion.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/text/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, and their test suites; verified no regressions in persistence, copy, or wrapper paths.
- [x] Audited CI, release versioning, and release automation edge cases in `pipeline.yaml`, `project/ReleaseVersion.scala`, `build.sbt`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py`; verified Fabric snapshot isolation, ESRP@14 Node 24 scoping, JSON depth/encoding checks, legacy OSS Maven state migration, and omitted `repository.name` validation.
- [x] Audited website configuration, install documentation, branch skill references, and Node test suites in `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/package.json`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `README.md`, and `.github/skills/synapseml-branches/SKILL.md`; verified Spark 4.3 sync consistency and Node 24 engine compatibility.

## Issues

### Issue 1: HTML blocks split across code chunks on blank indented or fenced lines
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 30-68, 83-86
- **Description**: `_code_lines` does not track CommonMark Type 1 (`<style>`) or Type 2 (`<!--`) HTML blocks. A blank line inside `<style>...</style>` or `<!--...-->` sets `can_indent = True` (line 67). A following 4-space indented line then yields `code=True` (line 64). Similarly, a line matching `_FENCE` inside a comment or `<style>` block opens `fence` (line 60). `strip_html_styles` groups lines by `code` (line 84) and runs `_INLINE` on each `code=False` chunk separately.
- **Risk**: Splitting `<style>` and `</style>` across chunks stops `(?P<css>...)` from matching and leaves raw `<style>` tags and CSS braces in MDX output, which breaks the Docusaurus build. Splitting `<!--` and `-->` causes `_INLINE` to strip `style=` inside the comment. An unclosed fence inside a comment keeps `fence` active until EOF and skips style stripping for all later rendered HTML.
- **Suggested Fix**: Track active `<style>` and `<!--` HTML blocks in `_code_lines`. Yield all lines inside those HTML blocks with `code=False` until their closing `</style>` or `-->` line, and ignore indented and fenced code rules while an HTML block is active.

### Issue 2: Container exit resets `can_indent` and misclassifies lazy paragraph continuations as code
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 37-46, 64-65
- **Description**: When a line does not match an active container, `_code_lines` deletes `containers[depth:]`, clears `fence`, and unconditionally sets `can_indent = True` (line 45). After a blockquote paragraph (`> Intro`) or a list item with indentation of five or more (`100. Intro` or `   - Intro`), a 4-space indented continuation line exits the container and matches `can_indent and content.startswith("    ")` (line 64). In CommonMark, an indented code block cannot interrupt a paragraph; both lines are lazy paragraph continuations rendered as HTML.
- **Risk**: `strip_html_styles` marks rendered HTML on lazy continuation lines as code and leaves `style=` attributes unstripped, which breaks Docusaurus MDX parsing.
- **Suggested Fix**: Remove `can_indent = True` from line 45. Blank lines, fenced blocks, indented code lines, and empty markers already keep `can_indent` set to `True`, while active paragraphs keep `can_indent` set to `False`.

### Issue 3: Unmatched backticks cross blockquote blank lines and block boundaries
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 19-23, 83-86
- **Description**: `_INLINE` bounds inline code spans with `(?:(?!\r?\n[ \t]*\r?\n).)*?` (line 20). That lookahead stops only at top-level blank lines. Inside a blockquote, a blank line contains `>` (such as `>\n`), so an unmatched backtick in one paragraph pairs with a backtick in a later paragraph. The same cross-block pairing occurs when a blockquote or list item interrupts a paragraph without a blank line (for example, ``Unmatched `\n> <p style="color: red">x</p> `<b style="color: blue">y</b>` ``).
- **Risk**: Pairing across blocks conceals rendered HTML between the backticks (leaving `style=` unstripped and breaking MDX) and exposes the later inline code span to `_HTML` (stripping `style=` from code examples).
- **Suggested Fix**: Stop inline code span matching at blockquote blank lines (lines containing only optional `>` markers and whitespace) and at non-blank block boundaries (container starts and ATX headings), or split non-code text at paragraph boundaries after handling multi-line HTML blocks.

### Issue 4: Multi-line HTML tags inside blockquotes stop at continuation `>` markers
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 12, 83-86
- **Description**: `strip_html_styles` runs `_INLINE` on raw blockquote lines without removing leading `> ` markers. `_HTML` matches open tags with `(?P<tag><[a-z](?:[^<>"']|{_QUOTED})*>)` (line 12). On a multi-line tag inside a blockquote (for example, `> <img\n>   src="a.png"\n>   style="width: 50%"/>`), the `>` prefix on line 2 terminates the tag match early.
- **Risk**: `style=` attributes on continuation lines of a multi-line HTML tag inside a blockquote remain unstripped and break Docusaurus MDX parsing.
- **Suggested Fix**: Strip blockquote markers before running `_INLINE` on blockquote content and restore them afterward, or allow line-leading blockquote markers inside `(?P<tag>...)`.

### Issue 5: `_LIST` parses spaced thematic breaks as nested lists and under-indents empty list markers
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 16, 55-58
- **Description**: `_LIST` matches spaced thematic breaks (`* * *` and `- - -`) repeatedly in the container loop (lines 55-58), pushing nested list indentations (`[2, 2, 1]`) instead of treating the line as a thematic break. In addition, an empty list marker without a trailing space (`-`) matches `$` with `marker.end() == 1` instead of CommonMark's required `marker_width + 1` (`2`).
- **Risk**: An indented code block directly after `* * *` (4 to 8 spaces) loses leading spaces to the phantom list containers, yields `code=False`, and has `style=` stripped from code. Conversely, a 5-space indented HTML line after `-` reduces to 4 spaces, yields `code=True`, and keeps its `style=` attribute unstripped.
- **Suggested Fix**: Detect thematic breaks before matching `_LIST`, and compute empty list marker indentation as `marker.end() + 1` when no trailing space is present.

### Issue 6: Negative lookbehind rejects an inline code span immediately after an escaped backtick
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 19-20
- **Description**: In `_INLINE`, `\\[\\`<]` consumes an escaped backtick (`\``). On the immediately following character in ``\``<b style="color: blue">code</b>` ``, `(?<!`)(?P<ticks>`+)(?!`)` looks behind at the consumed escaped backtick and rejects the valid single-backtick code span.
- **Risk**: `_INLINE` treats HTML inside a code span placed directly after `\`` as rendered HTML and strips its `style=` attribute.
- **Suggested Fix**: Scan inline escapes and backtick runs sequentially (for example, with an inline tokenizer that tracks escaped positions) so an escaped backtick does not block a following code span.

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

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 5
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 6
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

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
