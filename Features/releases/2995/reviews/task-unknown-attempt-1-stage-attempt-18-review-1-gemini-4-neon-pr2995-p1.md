---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 18
round: 1
timestamp: "2026-12-18T21:49:00Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "db9e866bac8e0273dd67dba1c3346c0d7f53752fac40a38e884ba3fda9400d44"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-18-review-1-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/tests/test_website_doctest.py` line by line for CommonMark/HTML state transitions, regex backtracking, and CSS stripping accuracy; identified three concrete defects in `website_markdown.py`.
- [x] Audited UID default handling across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, and custom codegen overrides (`AIPromptPython.scala`, `OpenAIPromptPythonOverrides.scala`, `ContentUnderstandingParams.scala`); verified constructor, `java_obj`, `setParams`, `copy`, `clear`, `.pyi` stub, and persistence flows.
- [x] Audited release version isolation and CI packaging in `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `build.sbt`, `pipeline.yaml`, `tools/tests/test_release_version.py`, and `tools/tests/test_pipeline_yaml.py`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, `OSS_VERSION` sanitization, and PEP 440 version verification in `InternalCompat`.
- [x] Audited 1.2.1 documentation, Docker/Binder/Helm updates, and website configuration/components/tests (`README.md`, `docs/`, `start`, `tools/docker/demo/`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/theme/DocumentationTable/index.js`, `website/test/`, and `website/versioned_docs/version-1.2.1/`); verified coordinate consistency, security doc updates, and absence of leaked CSS outside code fences.

## Issues

### Issue 1: Multiline HTML opening tag with trailing text on closing line retains `style` attributes
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 123-129, 146
- **Description**: Line 123 checks `content.strip() == ">"` before treating a leading `>` as the close of an open HTML tag. When a multiline opening tag closes with `>` and trailing text on the same line (for example, `<div\n  style="color: red"\n>Hello</div>`), `content.strip() == ">"` returns `False`. Line 128 matches `_QUOTE`, appends `0` to `containers`, and sets `boundary = True`. Line 146 flushes `paragraph` before the closing `>`, so `_TAG>` does not match and leaves `style="color: red"` intact. If five or more spaces follow `>`, line 150 also treats the remainder of that line as an indented code block and skips stripping styles on that line.
- **Risk**: Rendered multiline HTML and JSX elements in exported website Markdown retain inline `style="..."` attributes. Docusaurus MDX rejects raw string `style` attributes on JSX elements or renders unwanted CSS.
- **Suggested Fix**: Match leading `>` continuations with `(quote := _QUOTE.match(content))` when `paragraph` is non-empty, `not _FENCE.fullmatch(content[quote.end():])`, and `_OPEN_TAG.search("".join(markup))` matches. Add regression tests in `tools/tests/test_website_doctest.py` for `<div\n  style="color: red"\n>Hello</div>` (standalone and inside a blockquote) and for a quoted code fence after an unclosed `<tag`.

### Issue 2: Unclosed HTML comment strips `style` attributes from commented-out markup
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 10-15, 93-95, 160-161
- **Description**: `_HTML` matches HTML comments with `<!--.*?-->`, which requires a closing `-->`. When a comment starts with `<!--` and terminates at EOF or at the end of a blockquote without `-->`, `_blocks` flushes the buffer to `_strip`, `<!--.*?-->` fails to match, and `_HTML` matches inner tags such as `<div style="color: red">` via `(?P<tag>{_TAG}>)`. `strip_html_styles(..., markdown=False)` shows the same behavior on unclosed comments.
- **Risk**: Exported website Markdown rewrites commented-out HTML snippets instead of preserving HTML comments verbatim.
- **Suggested Fix**: Change the comment branch in `_HTML` from `r"<!--.*?-->"` to `r"<!--(?:.*?-->|.*)"`. Add tests in `tools/tests/test_website_doctest.py` for unclosed `<!--` comments at EOF, at blockquote exit, and with `markdown=False`.

### Issue 3: Setext heading underlines (`===`, `-`, `--`) fail to end a paragraph before indented code
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 143-158
- **Description**: `_blocks` terminates a paragraph on ATX headings (`_HEADING`) and thematic breaks (`_BREAK`, three or more `*`, `_`, or `-`), but does not treat Setext heading underlines (`===`, `-`, or `--`) as paragraph terminators. When an indented code block immediately follows a Setext H1 (`===`) or short Setext H2 (`-` or `--`) heading without a blank line, `paragraph` stays non-empty, line 150 skips the indented-code guard, and `_strip` removes `style` attributes from the code block.
- **Risk**: Indented code examples placed directly below a Setext heading lose `style` attributes and `<style>` blocks during website export.
- **Suggested Fix**: Detect Setext underlines matching `r" {0,3}(?:=+|-+) *"` when `paragraph` is non-empty, `not boundary`, and no container was dropped on that line; append the underline and flush `paragraph`. Add a regression test in `tools/tests/test_website_doctest.py` for `Heading\n===\n    <b style="color: red">code</b>`.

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

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2995. Head 9766b2033d577489dd929a58ca0114c1682e45a3, integrated target d82160b56577fa20fc662099a101d08c324f10b0, tree 0dea611eaf89c09d4d1ddcb0aec650aee5f15da7, manifest 93fff716f1345f23f8601bc9dba8feaca503d29798a7a728f6b6657756ad3f97.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 18, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking. One bounded precommit pass for new evidence under the maintainer's explicit additional parallel review authorization. Retain cumulative usage. No automatic repeats or infrastructure retries. Reviewer selected by the maintainer on the current live catalog, maximum xhigh. Complexity includes stateful Markdown filtering, not a replacement Markdown renderer.

## Driver resolution on `33f7e47d648f685082ad9f0020b6d76c016939fc`

Defer the experimental Markdown parser and its two test deltas in parser-followup.patch. The release uses the exact master exporter and existing PR tests. No claim that the parser limitations are fixed. All 643 Markdown cells matched; all 127 release files reproduced with the normal installation-guide finalization; 63 notebooks had no saved outputs. The 14 website helper and 78 website tests passed without skips. Findings retained for a dedicated follow-up: Multiline HTML opening tag with trailing text on closing line retains `style` attributes; Unclosed HTML comment strips `style` attributes from commented-out markup; Setext heading underlines (`===`, `-`, `--`) fail to end a paragraph before indented code
