---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 3
timestamp: "2026-12-17T08:08:04Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "35a3e151ebff7b9b1cbe952d9cc1b56a26b485233cb760550e90ac2f858521c2"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-3-gemini-4-neon-qualified-master-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited Fabric snapshot isolation and fail-closed version validation across `project/ReleaseVersion.scala`, `pipeline.yaml` (`FabricE2E` job variables and steps), `templates/publish.yml`, `build.sbt`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `project/CodegenPlugin.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`; confirmed `SYNAPSEML_FABRIC_SNAPSHOT_ID` rejects unexpanded macros, leading zeros, and malformed values, preserves `SYNAPSEML_RELEASE_TAG` precedence, produces valid PEP 440 `pythonizedVersion` and `rVersion`, and safely allows retry overwrites within its isolated `-fabric-<buildId>-<attempt>-SNAPSHOT` prefix.
- [x] Audited HTML style sanitization, CommonMark block/inline parsing, and notebook integration in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`; identified four concrete edge-case defects in `tools/docgen/docgen/website_markdown.py` (Issues 1-4 below).
- [x] Audited release version metadata, Docker setup, sidebar/version config, and generated `1.2.1` documentation across `README.md`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/minimal/Dockerfile`, `website/docusaurus.config.js`, `website/versions.json`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and sampled `docs/` and `website/versioned_docs/version-1.2.1/` files; verified consistent `1.2.1` coordinates and preserved code examples with no raw `<style>` or rendered `style=` leaks in the `1.2.1` snapshot.
- [x] Reviewed supplied local validation evidence from the caller prompt (61 Node 24 PR-preview tests, 127-page snapshot regeneration with 591 nonempty code cells and static preview build, 111 pipeline/SBT checks, 12 offline release tests, and 41 docgen tests on shared source; no live release/publisher runs); no commands were executed during this read-only review.

## Issues

### Issue 1: Multi-line HTML tags inside blockquotes leave `style=` attributes unstripped
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 8-9, 25, 33-36
- **Description**: `_MD_LINE_CONT` and `_MD_WS` allow line breaks inside Markdown HTML tags, but they do not consume blockquote continuation markers (`>`) on wrapped lines. When a tag inside a blockquote wraps across lines (for example, `> <img src="a.png"\n> style="width: 50%"/>`), the `tag` pattern consumes the newline, stops at the continuation `>`, and matches that `>` as the tag closing delimiter `/?>`. `_clean_tag` processes only the truncated prefix and skips the `style=` attribute on the next line.
- **Risk**: Docusaurus strips blockquote markers before MDX v3 compiles the tag. The unstripped raw string `style=` attribute causes an MDX v3 build failure or a React runtime error.
- **Suggested Fix**: Strip blockquote continuation prefixes when matching wrapped tags at quote depth greater than zero (without consuming `>` at quote depth zero), or process blockquote inner lines separately before restoring prefixes. Add a regression test in `tools/ci/tests/test_website_doctest.py` for multi-line HTML tags inside single and nested blockquotes.

### Issue 2: `<style>` and `<!--` state transitions miss EOL-terminated `<style` and same-line close-then-reopen sequences
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 46, 122, 156-159, 239-256
- **Description**: Three boundary defects break `raw_html` state tracking in `_strip_markdown_html_styles`. First, line 122 strips `\r\n` before `_STYLE_OPEN` (`<style(?=[\s>])`) tests `rest`, so a CommonMark Type 1 opening line ending directly after `<style` (for example, `<style\n scoped>`) fails to enter `raw_html`. Second, lines 241 and 251 check whether any `</style>` or `-->` appears on `rest` instead of checking whether the last `<style` or `<!--` remains open; lines such as `<style>a{}</style><style>` or `<!-- a --><!--` skip `raw_html`. Third, lines 156-159 clear `raw_html` on any closing token without checking whether the same line opens another `<style` or `<!--` after that token.
- **Risk**: Indented CSS lines after a blank line or on the next line trigger `flush()` before `</style>`, which splits the `<style>...</style>` block and leaves raw `<style>` tags in the generated Markdown. A fence marker inside an untracked multi-line `<!--` comment opens a false fenced code block and disables `style=` stripping for the remainder of the cell.
- **Suggested Fix**: Change `_STYLE_OPEN` to `r"<style(?=[\s>]|$)"`. Scan open and close tokens in order across each line so `raw_html` activates or stays active whenever an unclosed `<style` or `<!--` appears after the last closing token on that line. Add regression tests in `tools/ci/tests/test_website_doctest.py` for EOL `<style`, `<style>a{}</style><style>`, `</style><style>`, and `<!-- a --><!--` followed by code fences.

### Issue 3: Line splitting uses Unicode universal newlines while stripping and inline regexes handle only `\r\n` and `\n`
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 8, 120-122, 307
- **Description**: `_strip_markdown_html_styles` and `_strip_field` split text with `str.splitlines(keepends=True)`, which splits on `\v`, `\f`, `\x1c`-`\x1e`, `\x85`, `\u2028`, and `\u2029` in addition to `\r\n`, `\n`, and `\r`. Line 122 strips only `\r\n` (`raw_line.rstrip("\r\n")`). A mid-line `\u2028` or `\f` before ```` ``` ```` opens a false fenced code block, and a trailing `\u2028` or `\f` on a closing fence breaks `set(rest) == {marker}` so the fence never closes. In addition, `_MD_LINE_CONT` matches only `\r?\n`, so multi-line tags and multi-line inline code spans fail on standalone `\r` line endings.
- **Risk**: Notebook cells containing form feeds, Unicode line separators, or standalone `\r` line endings skip `style=` stripping on subsequent rendered HTML or corrupt multi-line inline code spans.
- **Suggested Fix**: Split lines with a regex that matches only CommonMark line endings (`\r\n`, `\r`, and `\n`), and update `_MD_LINE_CONT` and `_MD_QUOTED` to match `\r\n|\r|\n`. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `\u2028`, `\f`, and standalone `\r` inputs.

### Issue 4: Setext heading underlines (`===` or short `-`) do not enable indented code blocks on the next line
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 233-237
- **Description**: `_strip_markdown_html_styles` sets `can_start_indented = True` after `_THEMATIC_BREAK` and `_ATX_HEADING`, but it ignores Setext heading underlines (`=+` or `-` / `--` with optional trailing spaces or tabs) following paragraph text. When a 4-space indented code block immediately follows a Setext heading underline (for example, `Title\n===\n    <img style="keep"/>`), `can_start_indented` remains `False`. The parser treats the indented code line as normal Markdown and strips `style="keep"`.
- **Risk**: Valid CommonMark indented code blocks directly after Setext headings lose `style=` attributes from code examples.
- **Suggested Fix**: Match Setext heading underlines (`(?:=+|-+)[ \t]*$`) at `rest_indent - base_col <= 3` when `not can_start_indented`, and set `can_start_indented = True`. Add a regression test in `tools/ci/tests/test_website_doctest.py` for an indented code block directly after a Setext heading.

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