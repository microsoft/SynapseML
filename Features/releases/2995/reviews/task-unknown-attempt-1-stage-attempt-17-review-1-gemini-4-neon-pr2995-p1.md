---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 17
round: 1
timestamp: "2026-12-18T20:56:36Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "2e097b6166e451c8fddca127980299350394d417c3d55e360f0677ab1429ea42"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-17-review-1-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited Python UID-derived defaults across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`, and checked all six Scala modules for other `override val uid: String` subclasses omitting `(uid)`.
- [x] Audited Markdown and HTML style stripping line-by-line in `tools/docgen/docgen/website_markdown.py` and its tests in `tools/ci/tests/test_website_doctest.py`, identifying four concrete introduced defects.
- [x] Audited Fabric snapshot isolation and Internal Python wheel installation across `project/ReleaseVersion.scala`, `pipeline.yaml`, `build.sbt`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `tools/ci/get_python_version.sh`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/test_release_version.py`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricNativeTests.scala`.
- [x] Audited 1.2.1 release coordinates, website configuration, Docker/Helm/Binder scripts, and doc snapshot parity across `README.md`, `start`, `tools/helm/zeppelin/zeppelin-env.sh`, `tools/docker/demo/{Dockerfile,init_notebook.py,README.md}`, `tools/docker/minimal/Dockerfile`, `website/{docusaurus.config.js,versions.json,versioned_sidebars/version-1.2.1-sidebars.json,src/installArtifacts.js,src/pages/index.js,src/theme/DocumentationTable/index.js}`, `website/test/{documentationTable,guideExamples,installDocs,notebookCode}.test.js`, `docs/Use with MLFlow/Overview.md`, `docs/Explore Algorithms/`, `docs/Reference/{Docker,Developer} Setup.md`, `docs/Deploy Models/Overview.md`, and `website/versioned_docs/version-1.2.1/`.
- [ ] Local test execution skipped (read-only static review environment; no commands executed).

## Issues

### Issue 1: HTML tag regex consumes closing angle brackets and blockquote markers across lines
- **Severity**: High
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 8-13, 117-129
- **Description**: `_HTML` uses `\n(?:[ \t]*>)*` inside `(?P<tag>...)` for both Markdown and raw HTML (`markdown=False`). This greedy pattern consumes a tag's own closing `>` on a new line whenever a later `>` exists in the same block. For example, `<div\n  class="note"\n>\nRun \`plot(x, style="bold") -> None\`` extends the tag match to `>` in `->` and removes `style="bold"` from the inline code span. The same over-match occurs in raw HTML (`markdown=False`) when `>` on a new line precedes `style="keep" when a > b`. Inside blockquotes, any `<` followed by a letter (for example, `> If x <y\n> Run \`plot(x, style="bold")\`\n> done`) consumes the next line's `>` marker and closes on the third line's `>`, deleting `style="bold"` from inline code.
- **Risk**: Notebook export silently mutates inline code spans and rendered HTML text instead of stripping only rendered HTML styles.
- **Suggested Fix**: Remove `\n(?:[ \t]*>)*` from `_HTML` and disallow unquoted `>` inside `(?P<tag>...)` for raw HTML. For Markdown blocks, strip each line's active blockquote prefix before running `_INLINE`, then restore the original line prefixes on output.

### Issue 2: `_blocks()` splits lazy continuation lines of list items and blockquotes
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 50-62, 92-95
- **Description**: When a list item or blockquote continues on a lazy unindented line, line 60 sets `boundary = bool(indent) or not content.startswith("    ")`. Lines 92-95 then flush `paragraph` into a separate block. In CommonMark, a non-interrupting lazy continuation line stays in the same paragraph. Splitting `- Check \`example\n<b style="color: red">code</b>\`` (or the `>` blockquote equivalent) drops the opening backtick from the second block and strips `style="color: red"` from inline code. Splitting `- <img src="a.png"\nstyle="width: 50%"/>` (or the `>` equivalent) leaves `style="width: 50%"` unstripped in the second block.
- **Risk**: Exported Markdown corrupts multiline inline code spans or retains raw `style="..."` attributes that break Docusaurus MDX builds.
- **Suggested Fix**: Keep `paragraph` open when exiting list or blockquote containers onto a lazy continuation line. Flush `paragraph` only when the line starts a CommonMark block-interrupting construct (blank line, heading, thematic break, fence, container opener, or Type 1-6 HTML block).

### Issue 3: Active raw HTML blocks ignore blockquote exits and swallow following code blocks
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 42-48
- **Description**: `_blocks()` checks `if raw_end:` at lines 42-48 before checking `containers` at lines 51-62. In CommonMark, closing a blockquote also closes an open `<!--` or `<style>` block inside that blockquote. With the current order, an unclosed `<!--` or `<style>` inside a blockquote (for example, `> <!--\n> note\n\n    <p style="color: red">code</p>`) stays open across the blank line and absorbs following indented or tilde-fenced code blocks with `is_code=False`. Because `<!--` lacks `-->`, `_INLINE` strips `style="color: red"` from the following code block. If a later code block contains `</style>`, `_HTML` deletes text from the blockquote `<style>` through the code block's `</style>`.
- **Risk**: Unclosed comments or `<style>` tags inside blockquotes corrupt or delete subsequent code blocks during notebook export.
- **Suggested Fix**: Process `containers` before checking `raw_end`. Clear `raw_end` and flush `paragraph` when any blockquote container closes.

### Issue 4: `_ATTRIBUTE` skips `style=` after compact blockquote markers or adjacent quoted attributes
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 11, 14, 27-30
- **Description**: `_QUOTE` (line 14) and `_HTML` (line 11) accept blockquote continuation lines with no space after `>`, such as `> <img\n>style="width: 50%"/>`. HTML5 also permits an attribute directly after a closing quote, such as `<img src="a.png"style="width: 50%"/>`. `_ATTRIBUTE` (line 28) requires `(?<=\s)` before `style`. Both inputs match `(?P<tag>...)` in `_HTML`, but `_ATTRIBUTE` skips the `style=` attribute and leaves it in the output.
- **Risk**: Unstripped `style="..."` string attributes remain in rendered HTML and fail Docusaurus MDX compilation.
- **Suggested Fix**: Strip blockquote prefixes before running `_INLINE` so line breaks provide whitespace before attributes. Update `_ATTRIBUTE` to allow `(?<=[\s"'])` before `style` (or match attribute boundaries after the tag name and previous attributes).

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

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2995. Head 9766b2033d577489dd929a58ca0114c1682e45a3, integrated target d82160b56577fa20fc662099a101d08c324f10b0, tree 9d9bf472de918eb1b8a35fc840d1ed1b62f245c4, manifest d95e785a90da29a5440faa8ad3a65d6c46c003d73c651673d2f5d7ef8a41ebce.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 17, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking. The maintainer authorized more review cycles. One additional precommit review on this exact candidate after stage 16; no automatic repeats, reset of earlier usage, or additional CI retries. Human-selected Gemini 4 Neon overrides default ranking. Only public code and review text. Do not infer publication approval. Retain earlier rounds separately.

## Driver resolution on `0dea611eaf89c09d4d1ddcb0aec650aee5f15da7`

The exporter now keeps tags within their boundaries, masks active quote markers, tracks adjacent multiline style blocks and comments, and ends raw blocks on container exit. Lazy paragraph continuations retain their inline code. The 18 regression cases failed before the change. All 72 tests and nine notebook exports passed. Output stayed identical for 643 Markdown cells across 63 notebooks.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
