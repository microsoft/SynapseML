---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 18
round: 3
timestamp: "2026-12-18T21:48:45Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "25ae128a1d38d62a6572ce81dc896ef9828002a322c9349f3df7c4aea5d7068a"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-18-review-3-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited stateful Markdown and HTML style stripping in `tools/docgen/docgen/website_markdown.py` (lines 1-179), `tools/docgen/docgen/channels.py` (lines 30-58), and `tools/ci/tests/test_website_doctest.py` (lines 1-200) for delimiter, container, raw-block, heading, and thread-safety edge cases.
- [x] Audited UID default handling and Java/Python parameter transfer across `core/src/main/python/synapse/ml/core/schema/Utils.py` (lines 180-255), `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala` (line 50) for constructor, `copy`, `load`, `clear`, and custom `pyInitFunc` paths.
- [x] Verified `project/ReleaseVersion.scala`, `build.sbt`, `sonatype.sbt` (`dynverSeparator := "-"`), `project/build.scala` (`pythonizedVersion`), `project/CondaPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegen.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricOperations.scala` against `FabricE2E` and `InternalCompat` changes in `pipeline.yaml`.
- [x] Verified `website/src/theme/DocumentationTable/index.js`, `website/test/documentationTable.test.js`, `website/docusaurus.config.js`, `website/versions.json`, `README.md`, `start`, and `tools/docker/demo/init_notebook.py` for version fallback and release-coordinate consistency.
- [x] Confirmed read-only static inspection only; no commands or tests were executed during this review.

## Issues

### Issue 1: Multiline HTML tag close with trailing content skips style stripping
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 122-128, 153-154
- **Description**: Line 122 treats a line as closing an open HTML tag only when `content.strip() == ">"`. When a multiline HTML opening tag closes on a line that also contains trailing text or another tag (for example, `<div\n  style="color: red"\n>Hello</div>` or `<div\n  style="color: red"\n><style>\ntd { color: red; }\n</style>`), line 122 evaluates to `False`. Line 127 then matches the closing `>` with `_QUOTE`, appends a blockquote container, and sets `boundary = True`. Line 153 flushes the incomplete opening tag before appending `>`. `_HTML` requires a closing `>`, so `style="color: red"` stays intact. When `<style>` follows `>`, the extra blockquote container ends on the next line and flushes `raw_end` early, so the `<style>` block also stays intact.
- **Risk**: Exported notebook Markdown retains HTML `style` attributes and `<style>` blocks that `strip_html_styles(..., markdown=False)` removes. Docusaurus MDX builds fail on unstripped string `style` attributes and raw `<style>` tags.
- **Suggested Fix**: Match leading ` {0,3}>` when `paragraph` has an `_OPEN_TAG` match instead of requiring `content.strip() == ">"`. Keep the line in `paragraph` unless the text after `>` starts a fenced code block, indented code block, nested blockquote, or list after a space. Append the line and inspect the text after `>` for unclosed `<style>` or `<!--` blocks so `raw_end` tracks them across subsequent lines. Add unit tests in `tools/ci/tests/test_website_doctest.py` for `>Hello</div>`, `><style>...</style>`, and blockquote-nested multiline tags.

### Issue 2: Inline `<style>` and `<!--` openings fail to enter raw-block mode
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 27, 42-53, 148, 159-163
- **Description**: `_RAW` anchors at the start of `content`, and `_blocks` calls `_RAW.match(content)` at line 148 and `_RAW.match(content, pos)` at line 46. When `<style>` or `<!--` opens after another tag or text on the same line (for example, `<div><style>\n* { color: red; }\n\n</style></div>`, `<style>a{}</style><div><style>\nb {}\n\nc {}\n</style></div>`, or `Note <!--\n<b style="color: red">commented</b>\n\n-->`), `raw_end` remains `None`. Any blank line or Markdown block marker (such as `* ` or `> `) before `</style>` or `-->` triggers line 153 to flush `paragraph` without the closing delimiter.
- **Risk**: Split `<style>` blocks do not match `_HTML` and remain unstripped in exported website Markdown, which breaks MDX builds. Split HTML comments do not match `<!--.*?-->`, so `_INLINE` strips `style` attributes from commented-out tags and corrupts comment text.
- **Suggested Fix**: Scan each non-code paragraph line for unclosed `<style(?=[\s>]|$)` or `<!--` openings after skipping backslash escapes, complete backtick code spans, complete comments, complete `<style>` blocks, and complete HTML tags. Stop scanning when an unmatched backtick run precedes the opening so multiline inline code spans do not trigger raw mode. Set `raw_end` from any remaining unclosed opening, and update `_raw_end` to use the same scanner after closing a raw block. Add unit tests in `tools/ci/tests/test_website_doctest.py` for `<div><style>` with blank lines or CSS `* ` selectors and inline `<!--` comments spanning blank lines.

### Issue 3: Setext heading underlines fail to flush paragraphs before indented code blocks
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18-19, 149-158
- **Description**: `_HEADING` matches only ATX `#` headings, and `_BREAK` requires at least three repeated `*`, `_`, or `-` characters. Neither pattern matches a Setext H1 underline (`===`) or a one- or two-character Setext H2 underline (`-`, `--`). When one of these underlines follows a paragraph line, `standalone` and `boundary` remain `False`, so `paragraph` stays non-empty. On the next line, line 157 (`elif not paragraph and content.startswith("    "):`) evaluates to `False`, so `_blocks` parses an immediately following indented code block as paragraph text and strips its `style` attributes. An unmatched backtick in a Setext H1 heading also spans past `===` into the next paragraph.
- **Risk**: Indented code examples placed directly under a Setext heading lose `style` attributes, and unmatched backticks in a Setext heading suppress style stripping in the next paragraph.
- **Suggested Fix**: Add `_SETEXT = re.compile(r" {0,3}(?:=+|-+) *")`. When `paragraph` is non-empty, `boundary` is `False`, no `_OPEN_TAG` is pending, and `_SETEXT.fullmatch(content)` matches, append `line` and immediately yield `flush()`. Add unit tests in `tools/ci/tests/test_website_doctest.py` for `Title\n===\n    <b style="color: red">code</b>`, `Title\n--\n    <b style="color: red">code</b>`, and unmatched backticks in Setext headings.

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

## Driver resolution on `33f7e47d648f685082ad9f0020b6d76c016939fc`

Defer the experimental Markdown parser and its two test deltas in parser-followup.patch. The release uses the exact master exporter and existing PR tests. No claim that the parser limitations are fixed. All 643 Markdown cells matched; all 127 release files reproduced with the normal installation-guide finalization; 63 notebooks had no saved outputs. The 14 website helper and 78 website tests passed without skips. Findings retained for a dedicated follow-up: Multiline HTML tag close with trailing content skips style stripping; Inline `<style>` and `<!--` openings fail to enter raw-block mode; Setext heading underlines fail to flush paragraphs before indented code blocks
