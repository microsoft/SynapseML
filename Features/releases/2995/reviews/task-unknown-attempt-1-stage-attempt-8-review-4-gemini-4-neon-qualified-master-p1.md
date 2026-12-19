---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 4
timestamp: "2026-12-17T08:10:25Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "73f2e7ff666871b7ee2e8a2213e298b39bedb02d75a1629d3dd2c7bbd1508788"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-4-gemini-4-neon-qualified-master-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `project/ReleaseVersion.scala`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `project/CodegenPlugin.scala`, `build.sbt`, `sonatype.sbt`, `templates/publish.yml`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py` line-by-line for `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, version formatting, `BuildInfo.version` propagation in `FabricOperations.scala` and `FabricNativeTests.scala`, `mayOverwrite` safety, and `run-metadata.txt` recording.
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` line-by-line across regex definitions, `_clean_tag`, `_consume_spaces`, `_strip_quotes`, `_strip_markdown_html_styles`, `_strip_field`, and `strip_notebook_html_styles`.
- [x] Audited `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/test/guideExamples.test.js`, and `website/test/installDocs.test.js` for version `1.2.1` alignment, footer API links, Docker link target, and `DocTable` default version fallback.
- [x] Audited version updates and content preservation across `README.md`, `start`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `tools/docker/demo/*`, `tools/docker/minimal/Dockerfile`, `tools/helm/zeppelin/zeppelin-env.sh`, modified `docs/*` files, and the Part 1/3 `website/versioned_docs/version-1.2.1/` pages (confirming preserved `linestyle=` code attributes and zero residual `<style>` or `style=` HTML leaks in the generated snapshot).

## Issues

### Issue 1: Blockquote exit leaves unclosed raw HTML in `pending`
- **Severity**: High
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 189-198
- **Description**: When `raw_html` is active inside a blockquote (`html_q > 0`) and a later line exits the blockquote (`q_depth < html_q`), `_strip_markdown_html_styles` clears `raw_html = None` without flushing `pending`. The unclosed `<style>` or `<!--` stays buffered and joins with content outside the blockquote. During the next `flush()`, `_MARKDOWN_INLINE` applies `re.DOTALL` patterns (`<style...*>.*?</style\s*>` and `<!--.*?-->`) across the blockquote boundary. For example, on `> <style>\n> td { color: red; }\n\nKeep this paragraph.\n\n<style>p { color: blue; }</style>`, the regex deletes `Keep this paragraph.`. On `> <!-- unclosed\n\n<img style="width: 50%"/>\n\n<!-- closed -->`, the regex matches one comment across both blocks and leaves `<img style="width: 50%"/>` intact.
- **Risk**: An unclosed `<style>` inside a blockquote silently deletes valid Markdown content up to a later `</style>` tag. An unclosed `<!--` inside a blockquote bypasses style stripping on rendered HTML tags until a later `-->` token, which breaks MDX compilation.
- **Suggested Fix**: Call `flush()` immediately when `q_depth < html_q` resets `raw_html = None`. Flush `pending` before starting and after closing each `raw_html` block. Add regression tests in `tools/ci/tests/test_website_doctest.py` for both `<style>` and `<!--` inside a blockquote that exits before closing.

### Issue 2: Blockquotes nested inside list items invert fence tracking and corrupt code
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 180-182, 221-285
- **Description**: `_strip_markdown_html_styles` strips blockquote markers (`>`) only before the list-marker loop. It does not parse a blockquote nested inside a list item (`- > ...`). On `- > \`\`\`html\n  > <img style="keep"/>\n  > \`\`\`\n  > <img style="drop"/>`, line 1 parses `- `, stops at `>`, and misses the opening code fence. Line 2 parses `  > ` as `q_depth = 1` and buffers `<img style="keep"/>` in `pending`. Line 3 parses the closing `  > \`\`\` ` as a new opening fence: `flush()` strips `style="keep"` inside the code block, and the new `fence` state skips sanitization on line 4's rendered `<img style="drop"/>`. The same omission also strips styles from `- >     <img style="keep"/>` indented code inside a list-nested blockquote.
- **Risk**: Valid CommonMark notebooks containing fenced or indented code inside a list-nested blockquote lose `style=` attributes inside code samples and retain rendered HTML `style=` attributes after the closing fence, breaking MDX rendering.
- **Suggested Fix**: Parse container markers (`>` and list markers) in an alternating loop that records the ordered container stack per CommonMark rules. Match open-fence and indented-code continuations against that container stack rather than assuming all `>` markers precede all list markers. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `- > \`\`\`html` and `- >     <img .../>`.

### Issue 3: Unflushed `pending` buffer lets unmatched backticks span across non-code blocks
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 200-204, 269-272, 287-309
- **Description**: `_strip_markdown_html_styles` flushes `pending` only at indented code blocks, fenced code blocks, and end of input. It appends ATX headings, thematic breaks, new list items, deeper blockquotes (`q_depth > prev_quote_depth`), and `<style>` or `<!--` HTML blocks into the same `pending` buffer. Because `_MD_LINE_CONT` halts `_INLINE_CODE` only at blank lines, an unmatched backtick in one block pairs with a backtick in a later block when no blank line separates them. For example, `# Heading with \`\n<style>td { color: red; }</style>\nUse \`spark\`` leaves `<style>td { color: red; }</style>` intact, and `- Item \`\n- <img style="width: 50%"/> and \`x\`` leaves `style="width: 50%"` intact.
- **Risk**: A literal unmatched backtick in a heading, list item, or paragraph suppresses CSS and style-attribute stripping in adjacent Markdown blocks, causing MDX build failures on generated documentation pages.
- **Suggested Fix**: Call `flush()` before a deeper blockquote (`q_depth > prev_quote_depth`), before each new list item (`in_new_list_item`), before and after each ATX heading or thematic break, and before and after `<style>` or `<!--` HTML blocks. Add regression tests in `tools/ci/tests/test_website_doctest.py` for unmatched backticks across adjacent headings, list items, thematic breaks, and `<style>` blocks.

### Issue 4: Multiline `<style>` opening tags and same-line reopening `<style>` tags survive sanitization
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 51, 194-198, 294-302
- **Description**: Two conditions prevent `_strip_markdown_html_styles` from tracking multiline `<style>` blocks in `raw_html`:
  1. `_STYLE_OPEN` uses `r"<style(?=[\s>])"`, while line 146 strips `\r\n` from `line` before matching `rest`. A CommonMark HTML block starting with `<style\n  scoped>` fails `_STYLE_OPEN` and never sets `raw_html`. When a blank line and an indented CSS line follow (for example, `<style\n  scoped>\n  td { color: red; }\n\n    th { color: blue; }\n</style>`), the indented line triggers `flush()` and splits `<style` from `</style>`, leaving the entire `<style>` block intact.
  2. Lines 194 and 297 clear `raw_html` or set `can_start_indented = True` as soon as `_STYLE_CLOSE` matches anywhere on the line, without checking the remainder after the last `</style>` match. On `<style>.a {}</style><style>\n    .b { color: blue; }\n</style>` or `</style><style>\n    .b { color: blue; }\n</style>`, the next 4-space indented CSS line triggers `flush()`, which strips the first block and leaves the second `<style>` block intact.
- **Risk**: Rendered `<style>` blocks with a line break after `<style` or with back-to-back `</style><style>` tags survive notebook conversion and break Docusaurus MDX compilation.
- **Suggested Fix**: Change `_STYLE_OPEN` to `r"<style(?=[ \t>]|$)"`. After finding the last `</style\s*>` match on lines 194 and 297, scan the trailing substring of that line for an unclosed `<style` (and similarly scan after the last `-->` for an unclosed `<!--`) and enter `raw_html` when a closing delimiter appears later in `text[offset:]`. Add regression tests for both cases in `tools/ci/tests/test_website_doctest.py`.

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