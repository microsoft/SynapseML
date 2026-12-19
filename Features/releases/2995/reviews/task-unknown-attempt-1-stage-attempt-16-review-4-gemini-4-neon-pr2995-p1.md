---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 16
round: 4
timestamp: "2026-12-18T19:54:29Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "db0d561144a263058c394cd525eb0bea79ce03cf928ec2c3d29da3326c852b41"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-16-review-4-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited UID-default codegen and PySpark runtime transfer across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`; verified `setParams(None)`, `copy`, `save`/`load`, `from_java`, `_create_model`, and all `uid + "_"` stage subclasses across all six modules.
- [x] Audited line-by-line state transitions and regex patterns in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`; found four concrete CommonMark/HTML parsing defects.
- [x] Audited release version resolution and CI workflow changes in `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `build.sbt`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Audited archive link selection, version coordinates, Binder instructions, retired `RecognizeText` to `ReadImage` migration, training-only `StringIndexer` category mapping, and credential-free persistence examples across `website/src/theme/DocumentationTable/index.js`, `website/src/installArtifacts.js`, `website/versions.json`, `website/test/*.test.js`, `README.md`, `start`, `tools/docker/**`, `docs/**`, and `website/versioned_docs/version-1.2.1/**`.
- [ ] Executed tests or build commands — not applicable in read-only review mode; inspection relied on source, tests, and supplied validation evidence.

## Issues

### Issue 1: Container exit misclassifies lazy paragraph continuations as indented code
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: `37-46, 62-66`
- **Description**: When a line exits an open container in `_code_lines`, line 45 unconditionally sets `can_indent = True`. For a blockquote or a list item with indent >= 5 followed immediately by a 4-space indented line (such as `> Intro\n    <p style="color: red">Example</p>` or `100. Intro\n    <p style="color: red">Example</p>`), line 62 matches `can_indent and content.startswith("    ")` and yields `(line, True)`. Under CommonMark (§4.4, §5.1, §5.2), an indented code block cannot interrupt a paragraph; that line is a lazy paragraph continuation of rendered HTML.
- **Risk**: `strip_html_styles` skips the line and leaves inline `style` attributes in rendered HTML. Docusaurus MDX rejects string `style` attributes during JSX compilation and breaks website builds.
- **Suggested Fix**: Remove `can_indent = True` on line 45. Preserve the existing `can_indent` value on container exit: blank lines, fenced blocks, and indented code already keep `can_indent = True`, and new container markers set `can_indent = True` on line 56. Add regression tests in `tools/ci/tests/test_website_doctest.py` for lazy 4-space continuations after a blockquote paragraph and a 5-space list item.

### Issue 2: HTML block lines inside `<style>` and `<!--` split across blank/indented or fence lines
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: `31-67, 84-87`
- **Description**: `_code_lines` does not track CommonMark Type 1 (`<style>`) or Type 2 (`<!--`) HTML blocks. Inside `<style>` or `<!--`, a blank line sets `can_indent = True` on line 65, so a following 4-space indented line yields `(line, True)` on line 62. A line matching `_FENCE` inside `<!-- ... -->` opens `fence` on line 59 and yields `(line, True)` until a closing fence appears. `groupby` on line 85 splits the HTML block into separate chunks, so `_INLINE` never matches the opening and closing delimiters together.
- **Risk**: A `<style>` block with a blank line before indented CSS rules stays unstripped in website Markdown and breaks MDX compilation. An HTML comment split by a blank and indented line loses comment protection on later lines and loses `style` attributes inside the comment. A fence-like line inside an HTML comment disables style stripping for all later HTML in the cell.
- **Suggested Fix**: Track active raw HTML block end patterns (`</style\s*>` for `<style(?=[\s>])` and `-->` for `<!--`) in `_code_lines` when outside fenced and indented code. Yield lines inside the active HTML block as `(line, False)` without parsing fences, containers, or indented code until the closing delimiter appears. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `<style>` and `<!--` blocks containing blank indented lines and fence markers.

### Issue 3: `_LIST` matches spaced thematic breaks and corrupts subsequent indented code
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: `16, 53-56`
- **Description**: `_LIST` matches CommonMark spaced thematic breaks such as `- - -` and `* * *` as nested list markers. On `- - -`, the marker loop on lines 53-56 pushes `[2, 2, 1]` onto `containers`. A blank line preserves `containers` via line 38. A subsequent 4-space indented code line (such as `    <p style="color: red">code</p>`) loses 2 spaces to `containers[0]` and 2 spaces to `containers[1]`, fails `content.startswith("    ")` on line 62, and yields `(line, False)`.
- **Risk**: `strip_html_styles` rewrites indented code blocks after spaced thematic breaks and deletes `style` attributes from code examples.
- **Suggested Fix**: Define a CommonMark thematic-break pattern (`r" {0,3}(?:(?:-[ \t]*){3,}|(?:\*[ \t]*){3,}|(?:_[ \t]*){3,})"`) and check it before `_LIST` inside the marker loop. When a thematic break matches, stop parsing list markers on that line, set `can_indent = True`, and yield `(line, False)`. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `- - -` and `* * *` followed by indented code.

### Issue 4: Lookbehind in `_INLINE` rejects a code span directly after an escaped backtick
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: `19-23`
- **Description**: In `_INLINE`, `\\[\\`<]` consumes an escaped backtick (`` \` ``), and the regex engine resumes at the next character. When a code span starts immediately after the escaped backtick (for example, `` \``<b style="color: red">example</b>` ``), the lookbehind `(?<!`)` on line 20 sees the escaped backtick and rejects the code span start. `_INLINE` then matches `<b style="color: red">` as rendered HTML.
- **Risk**: `strip_html_styles` removes `style` attributes from inline code spans that follow an escaped backtick without intervening whitespace.
- **Suggested Fix**: Remove the leading `(?<!`)` from the code-span alternative on line 20 and place a fallback alternative `` |`+ `` immediately after the code-span alternative (before `_HTML`). Keep `(?!`)` so opening runs match maximally and the fallback consumes any unmatched backtick run as one unit. Add a regression test in `tools/ci/tests/test_website_doctest.py` for `` r'\``<b style="color: red">example</b>`' ``.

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

## Driver resolution on `9d9bf472de918eb1b8a35fc840d1ed1b62f245c4`

The filter in `tools/docgen/docgen/website_markdown.py` separates
paragraphs and retains multiline style blocks and comments. The scanner
checks list width, quotes, headings, breaks, and matching fence markers.
It preserves code after an escaped backtick and handles unquoted styles.
Sixteen new cases failed before this change. All 54 website doctests and
nine real exports passed. Output stayed identical for all 643 existing
Markdown cells across 63 notebooks.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
