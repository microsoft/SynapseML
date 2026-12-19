---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 17
round: 3
timestamp: "2026-12-18T20:57:02Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "859a1644b28c74079976cb3e6b5e3a6f8d4d5f0e6ca4c1bb657388a9a47acba0"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-17-review-3-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `Wrappable` overrides, and hand-written Python subclasses (`ImageTransformer.py`, `ImageFeaturizer.py`, `SimpleHTTPTransformer.py`, `LightGBMClassificationModel.py`); verified UID-default detection, `_resetUid`, `_set_uid_default`, copy, save/load, and `_transfer_params_from_java` behavior.
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `build.sbt`, `templates/publish.yml`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation and propagation, plus `InternalCompat` OSS wheel packaging, installation, and `check_oss_python` PEP 440 and byte checks.
- [x] Inspected `website/src/theme/DocumentationTable/index.js`, `website/src/installArtifacts.js`, `website/package.json`, `website/versions.json`, `README.md`, and website tests (`documentationTable.test.js`, `guideExamples.test.js`, `installDocs.test.js`, `notebookCode.test.js`); verified `useActiveVersion()?.name` fallback and release metadata consistency.
- [x] Traced `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` line by line against CommonMark block and inline parsing rules, identifying four concrete edge-case defects in `_blocks`.

## Issues

### Issue 1: `_RAW` misses multiline `<style>` opening tags
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 18, 39
- **Description**: Line 39 removes trailing `\r\n` characters before `_RAW.match(content)` runs. Line 18 requires `(?=[\s>])` immediately after `<style`. When `<style` ends a line (for example `<style\nscoped>\n\n    td { color: red; }\n</style>` or `<style\n>\n    td { color: red; }\n</style>`), `content` equals `"<style"` and `_RAW` fails to match. The parser then splits the `<style>` block on blank lines, indented CSS lines, or a `>` line, so `_HTML` never matches the complete `<style>...</style>` element.
- **Risk**: Rendered `<style>` blocks with a newline after `<style` remain unstripped in exported Markdown and break Docusaurus MDX compilation.
- **Suggested Fix**: Update `_RAW` to allow end-of-line after `<style`: `re.compile(r" {0,3}(<!--|<style(?=[\s>]|$))", re.IGNORECASE)`. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `<style\nscoped>\n\n    td { color: red; }\n</style>` and `<style\n>\n    td { color: red; }\n</style>`.

### Issue 2: `_blocks` drops raw-block tracking when a line closes one raw construct and opens another
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 40-46, 99-105
- **Description**: Lines 99-105 search once for `end` across the whole line and yield the line without setting `raw_end` whenever `end.search(content)` matches. Lines 40-46 similarly clear `raw_end` on the first match without scanning the remainder of the line. Inputs such as `<!-- note --><style>\n\n    td { color: red; }\n</style>`, `<style>a{}</style><style>\n\n    b{}\n</style>`, or `<!--> <style>\n\n    td { color: red; }\n</style>` leave `raw_end` unset after line 1. Subsequent blank or 4-space indented CSS lines split the second `<style>` element across blocks, preventing style removal.
- **Risk**: Multiline `<style>` blocks that start after an inline HTML comment or closed `<style>` tag on the same line remain unstripped and break Docusaurus MDX compilation.
- **Suggested Fix**: Scan each raw-HTML line left to right from the end of each matched opening or closing marker, ignoring overlapping `-->` inside `<!-->` and `<!--->`. Keep `raw_end` active whenever a `<!--` or `<style` construct remains open at end-of-line. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `<!-- note --><style>\n\n    td { color: red; }\n</style>` and `<style>a{}</style><style>\n\n    b{}\n</style>`.

### Issue 3: Active `raw_end` bypasses container termination and corrupts later code blocks
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 40-58
- **Description**: `_blocks` checks `if raw_end:` and executes `continue` before running the container continuation loop on lines 49-58. When a blockquote contains an unclosed `<!--` or `<style>` (for example `> <!-- note\n\n~~~html\n<b style="color: red">example</b>\n~~~` or a trailing 4-space indented code block), leaving the blockquote does not close `raw_end`. `_blocks` absorbs subsequent `~~~` fenced and indented code blocks into a single non-code block, where `_INLINE` strips `style=` attributes from code examples or deletes content up to a literal `</style>` or `-->` inside a later code block.
- **Risk**: An unclosed HTML comment or `<style>` inside a blockquote corrupts or deletes unrelated code examples in the rest of the Markdown cell.
- **Suggested Fix**: Verify enclosing container prefixes before extending `raw_end`. When a container closes, yield the buffered `paragraph` with `code=False`, clear `raw_end`, and process the current line normally. Add regression tests in `tools/ci/tests/test_website_doctest.py` for an unclosed `> <!--` followed by `~~~html` and 4-space indented code blocks.

### Issue 4: Container exit breaks CommonMark lazy paragraph continuations
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`
- **Line(s)**: `tools/docgen/docgen/website_markdown.py`: 49-58; `tools/ci/tests/test_website_doctest.py`: 76
- **Description**: Line 56 sets `boundary = bool(indent) or not content.startswith("    ")` whenever a line fails to match an open container prefix. This breaks three CommonMark lazy continuation cases:
  1. A 4-space indented line immediately after a wide list marker (`100. First\n    <b style="color: red">`, also encoded in `test_website_doctest.py:76`) flushes the paragraph and yields line 2 as `code=True`. In CommonMark and Docusaurus MDX, an indented code block cannot interrupt a paragraph, so `<b style="color: red">` is rendered HTML.
  2. An inline code span wrapped across a list or blockquote lazy continuation line (`- Use \`<img style="width: 50%">\nexample\` here.` or `> Use \`<img style="width: 50%">\nexample\` here.`) splits the paragraph at line 2, so `_INLINE` treats the backtick on line 1 as unmatched and strips `style="width: 50%"` inside the code span.
  3. A multiline HTML tag wrapped across a lazy continuation line (`- <img\nstyle="width: 50%"/>` or `> <img\nstyle="width: 50%"/>`) splits `<img` from `style="width: 50%"/>` across two blocks, leaving the `style` attribute unstripped.
- **Risk**: Rendered HTML in lazy continuation lines keeps `style=` attributes and breaks Docusaurus MDX builds, while wrapped inline code spans lose `style=` text inside code examples.
- **Suggested Fix**: Do not set `boundary = True` solely on container exit when `paragraph` is non-empty. Interrupt an open paragraph only for constructs that legally interrupt a CommonMark paragraph (blank lines, headings, thematic breaks, fences, new containers, raw HTML blocks, and CommonMark Type 6 block-level HTML tags such as `<p` so `> Unmatched \`\n<p ...>` still splits blocks). Update `tools/ci/tests/test_website_doctest.py:76` to move `'100. First\n    <b style="color: red">'` to rendered-HTML stripping (keeping `'100. First\n\n    <b style="color: red">'` as preserved indented code), and add regression tests for wrapped inline code spans and multiline HTML tags on list and blockquote lazy continuation lines.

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

## Driver resolution on `0dea611eaf89c09d4d1ddcb0aec650aee5f15da7`

The exporter now keeps tags within their boundaries, masks active quote markers, tracks adjacent multiline style blocks and comments, and ends raw blocks on container exit. Lazy paragraph continuations retain their inline code. The 18 regression cases failed before the change. All 72 tests and nine notebook exports passed. Output stayed identical for 643 Markdown cells across 63 notebooks.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
