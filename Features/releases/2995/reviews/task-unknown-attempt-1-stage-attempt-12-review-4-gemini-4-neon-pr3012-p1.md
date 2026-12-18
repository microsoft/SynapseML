---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 12
round: 4
timestamp: "2026-12-18T21:53:11Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "b9bbdeb5511fadc025c56a3b702deafc32a0236e7fa14f377eaa554fab75bfcc"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-12-review-4-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified UID-default codegen, `_set_uid_default`, `_resetUid`, `_transfer_params_from_java`, `.pyi` stub generation, and custom Python overrides across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/platform/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptPythonOverrides.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIPromptPython.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`.
- [x] Verified Scala/Python stage fixes and tests in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/text/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, and `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceSentenceEmbedder.py`.
- [x] Verified build, pipeline, Fabric Runtime 2.1 selection, and release tooling logic across `project/ReleaseVersion.scala`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `scripts/release/release_config.py`, `scripts/release/release_ops.py`, and `scripts/bump-version.py`.
- [x] Audited stateful Markdown and HTML style stripping line by line in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`, identifying four state-machine and regex defects.
- [x] Verified documentation, website tests, workflow definitions, and skill links in `README.md`, `website/src/installArtifacts.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `.github/skills/synapseml-branches/`, and `.github/workflows/`.

## Issues

### Issue 1: Multi-line HTML tag close with trailing text leaves `style=` unstripped
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 123-130, 153-154
- **Description**: Line 123 checks `content.strip() == ">"` before treating `>` as a tag terminator. When a multi-line HTML block opening tag closes on a line that also contains text or markup (for example, `<div\n  style="color: red"\n>warning</div>`, `<div\n  style="color: red"\n></div>`, or `<table>\n  <tr\n    style="color: red"\n  ><td>cell</td></tr>\n</table>`), line 123 evaluates to `False`. Line 128 matches `_QUOTE` on the leading `>`, appends `0` to `containers`, sets `boundary = True`, and flushes `paragraph` at line 154 before the closing `>` enters `markup`. Because `_HTML` requires a closing `>`, `_strip` leaves `style="color: red"` intact in the output.
- **Risk**: Valid multi-line HTML blocks in Markdown cells keep string `style="..."` attributes after conversion and break Docusaurus MDX builds.
- **Suggested Fix**: Track CommonMark Type 6 block-HTML state (`html_block`) when `_BLOCK_TAG.match(content)` starts a block, and clear `html_block` on blank lines (`not content.strip()`) or container exit (`del containers[depth:]`). Extend line 123 to accept `_QUOTE.match(content)` while `html_block` and `_OPEN_TAG.search("".join(markup))` are true, so the closing `>` stays in the active HTML tag instead of starting a blockquote. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `<div\n  style="color: red"\n>warning</div>` and blockquote-nested variants.

### Issue 2: Raw HTML inside a block HTML element skips style stripping on following 4-space-indented HTML lines
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 112-113, 148-164
- **Description**: `_blocks` uses `_BLOCK_TAG` only as a one-line flush boundary at line 149 and relies on a non-empty `paragraph` at line 158 to prevent 4-space-indented HTML lines from acting as Markdown code blocks. When a `<style>...</style>` block or `<!-- ... -->` comment appears inside a block HTML element (for example, `<div>\n  <style>p { color: blue; }</style>\n    <p style="color: red">after</p>\n</div>` or `<div>\n  <!-- note -->\n    <p style="color: red">after</p>\n</div>`), line 164 (or line 113 for a multi-line raw block) flushes and clears `paragraph`. The next 4-space-indented HTML line satisfies `not paragraph and content.startswith("    ")` at line 158 and bypasses `strip_html_styles`.
- **Risk**: Indented rendered HTML following `<style>` or `<!-- -->` inside a block HTML container keeps `style="..."` attributes and breaks Docusaurus MDX builds.
- **Suggested Fix**: Keep the Type 6 `html_block` flag active across `_RAW` flushes until a blank line or container exit, and guard line 158 with `elif not paragraph and not html_block and content.startswith("    "):`. Add regression tests in `tools/ci/tests/test_website_doctest.py` for 4-space-indented HTML after both `<style>...</style>` and `<!-- ... -->` inside `<div>`.

### Issue 3: Empty list item followed by a blank line strips styles from a following indented code block
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 95-97, 131-142
- **Description**: When an empty list item such as `-` is followed by a blank line and a 4-space indented code block (`-\n\n    <b style="color: red">code</b>`), line 141 appends `2` to `containers`. On the blank line, line 96 matches `not content.strip()` and retains `[2]` in `containers`. On the third line, line 97 removes two leading spaces from the 4-space code block, leaving only two spaces so line 158 evaluates to `False` and strips `style="color: red"` from literal code. Per CommonMark section 5.2, an empty list item ends before a blank line and does not consume the following indented code block.
- **Risk**: Notebook Markdown cells that contain an empty list marker before a blank line and an indented code example lose `style=` attributes inside the literal code block.
- **Suggested Fix**: Record whether each list entry in `containers` is still empty (`not rest.strip()`). When a blank line (`not content.strip()`) arrives while a list container is still empty, terminate that container (`del containers[depth:]`) instead of preserving it; clear the empty flag on the first non-blank line inside the list item. Add a regression test in `tools/ci/tests/test_website_doctest.py` for `-\n\n    <b style="color: red">code</b>`.

### Issue 4: Unclosed HTML comments lose `style=` attributes when flushed
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 11, 104-106, 170-171
- **Description**: `_HTML` matches HTML comments with `r"<!--.*?-->"` at line 11. When an HTML comment lacks a closing `-->`—either at EOF (`<!--\n<b style="color: red">note</b>`, for both `markdown=True` and `markdown=False`) or when exiting a blockquote or list flushes an active comment at line 105 (`> <!--\n> <b style="color: red">note</b>\n\n<p style="color: green">real</p>`)—`<!--.*?-->` fails to match. The regex engine advances past `<!--`, matches `<b style="color: red">` as `match["tag"]`, and strips `style="color: red"` from inside the comment.
- **Risk**: Unclosed HTML comments in Markdown cells or HTML outputs have commented-out markup rewritten instead of preserved verbatim.
- **Suggested Fix**: Change line 11 in `_HTML` from `r"<!--.*?-->"` to `r"<!--.*?(?:-->|\Z)"` so closed comments still stop at the first `-->` and unclosed comments extend to the end of the flushed chunk or input. Add regression tests in `tools/ci/tests/test_website_doctest.py` for unclosed comments at EOF (`markdown=True` and `markdown=False`) and inside a terminated blockquote.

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

## Driver resolution on `75c82a7b0b6c6201fe76a2bfca51f7ccfbe92b5f`

The experimental scanner changed multiline tags, nested HTML, empty list items, and comment handling. It is not part of this sync. The port uses the exact exporter from master d82160b56577, as do the other ports. The shared exporter still has limits for nested HTML, code fences and rich Markdown output. These need a common fix on master, not a port-specific parser. No tracked notebook has saved output. All 63 notebooks were exported. The 14 website helper tests and 61 site tests passed without skips.
