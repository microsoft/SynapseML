---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 11
round: 3
timestamp: "2026-12-18T20:55:06Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "5d842b3d91352fb3bed6433fedd25537ee21756d8ffec4800e061814cb365307"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-11-review-3-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` for Markdown block parsing, raw HTML handling, and regex edge cases.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py` for UID default generation, transfer, copy, and persistence edge cases.
- [x] Inspected `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `project/ReleaseVersion.scala`, and `pipeline.yaml` for JSON depth guards, legacy Maven migration, snapshot ID validation, and `InternalCompat` verification paths.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, and `website/test/installDocs.test.js`.
- [ ] Local test execution skipped because this review runs in read-only mode without command execution.

## Issues

### Issue 1: Standalone closing `>` lines corrupt raw HTML text and bypass style stripping in Markdown
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 11, 14, 67-95, 126
- **Description**: `_HTML` uses `\n(?:[ \t]*>)*` inside `(?P<tag>...)` for both Markdown and raw HTML (`markdown=False`). On formatted raw HTML where a tag closes on its own line (`<div\n  class="note"\n>\nSet style="bold" when x > 0\n</div>`), `\n(?:[ \t]*>)*` consumes `\n>`, extends the tag match to the `>` in `x > 0`, and deletes `style="bold"` from the text node. In Markdown mode (`markdown=True`), `_blocks` matches a standalone closing `>` line (`<div\n  style="color: red"\n>\ncontent\n</div>`) with `_QUOTE`, sets `boundary = True`, and flushes the incomplete opening tag into a separate block. `_INLINE` fails to match the split tag and leaves `style="color: red"` in the output.
- **Risk**: Rendered HTML notebook outputs lose plain text containing `style=...`, and multiline HTML tags in Markdown retain `style=` attributes that fail Docusaurus MDX compilation.
- **Suggested Fix**: Compile a separate raw HTML tag pattern without `\n(?:[ \t]*>)*` for `markdown=False`. In `_blocks`, do not treat `>` as a blockquote marker while a multiline HTML opening tag lacks its closing `>`. In Markdown mode, match blockquote `>` continuations only up to the active blockquote depth instead of allowing unbounded `[ \t]*>` repetitions inside `_HTML`.

### Issue 2: `_blocks` raw HTML tracking mishandles multiline `<style` tags, multi-token lines, and blockquote exits
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18, 40-47, 102-108
- **Description**: Three boundary failures occur in `_blocks` raw HTML tracking:
  1. Line 40 strips `\r\n` before `_RAW` runs on line 18 (`<style(?=[\s>])`). A multiline opening tag (`<style\n  type="text/css">\ntd {}\n\nth {}\n</style>`) fails `_RAW`, splits at the blank line, and leaves the `<style>` block unstripped.
  2. Lines 102-108 yield a raw opening line alone as soon as `end.search(content)` finds the first `-->` or `</style>`, and lines 41-47 yield `paragraph` as soon as `raw_end.search(content)` matches. A trailing unclosed `<style>` (`<!-- note --><style>\ntd { color: red; }\n</style>`), multiline tag (`</style><img\n  style="width: 50%"/>`), or inline code span (`<!-- note --> \`<b style="color: red">\nline 2\``) on that same line splits across blocks.
  3. Lines 41-47 execute before container tracking on lines 49-59. An unclosed `<!--` or `<style>` inside a blockquote (`> <style>\n> td {}\n\n~~~html\n<img style="width: 50%">\n~~~`) never closes when the blockquote ends, so subsequent fenced or indented code blocks run through `_INLINE` as non-code text.
- **Risk**: Rendered `<style>` blocks and inline `style=` attributes survive into generated website Markdown and break MDX builds, while code spans and fenced code blocks after raw HTML lose literal `style=` attributes.
- **Suggested Fix**: Update `_RAW` to allow end-of-line after `<style` (`<style(?=\s|>|$)`). Validate active blockquote containers before continuing `raw_end` across lines. Scan each raw opening or closing line through all raw HTML tokens to compute the final `raw_end` state at end-of-line, and keep lines with trailing non-raw content in `paragraph` instead of flushing early.

### Issue 3: `_HTML` matches non-tag `<[a-z]` prose and skips styled tags between apostrophes
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 11
- **Description**: `(?P<tag><[a-z](?:[^<>"'\n]|\n(?:[ \t]*>)*|{_QUOTED})*>)` does not require a tag-name delimiter after the tag name. On prose containing an unclosed comparison and two apostrophes (`For x<y, it's <span style="color: red">warning</span> (don't use x>y).`), `_HTML` starts a tag match at `<y`, consumes `'s <span style="color: red">warning</span> (don'` inside `_QUOTED`, and ends at `>` in `x>y`. `_ATTRIBUTE` skips the quoted substring and leaves `style="color: red"` intact on the `<span>` element.
- **Risk**: Real HTML `style=` attributes in paragraphs that contain math comparisons and apostrophes survive stripping and break Docusaurus MDX compilation.
- **Suggested Fix**: Require a valid HTML tag name followed by whitespace, `/`, or `>` in `(?P<tag>...)` (for example, `<[a-z][a-z0-9:-]*(?=[\s/>])`).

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

## Driver resolution on `8f3780819b672a80470a38ae1c5371806cb3578c`

The exporter now keeps tags within their boundaries, masks active quote markers, tracks adjacent multiline style blocks and comments, and ends raw blocks on container exit. Lazy paragraph continuations retain their inline code. The 18 regression cases failed before the change. All 72 tests and nine notebook exports passed. Output stayed identical for 643 Markdown cells across 63 notebooks.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
