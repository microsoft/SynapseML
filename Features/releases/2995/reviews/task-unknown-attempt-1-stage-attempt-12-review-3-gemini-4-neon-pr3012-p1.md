---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 12
round: 3
timestamp: "2026-12-18T21:46:54Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "1603d6cea0d3f0a87d6665ca9ff5a8585706a16ce8d92d677f3052177b19a4f8"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-12-review-3-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected stateful HTML/Markdown filtering and notebook export integration in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`.
- [x] Inspected Python/JVM parameter bridging, UID-derived default handling, and custom stage overrides across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/schema/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPython.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptPythonOverrides.scala`.
- [x] Inspected validation, failure modes, and persistence boundaries in `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`.
- [x] Inspected release automation state migration, JSON depth/encoding guards, and CI isolation in `scripts/release/release_ops.py`, `scripts/release/release_config.py`, `project/ReleaseVersion.scala`, `project/CodegenPlugin.scala`, `project/BlobMavenPlugin.scala`, `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, `pipeline.yaml`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [ ] Local test execution was not performed (read-only static review).

## Issues

### Issue 1: Type 6 HTML blocks lose state after inline raw HTML lines
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 148-166
- **Description**: `_blocks` treats `_BLOCK_TAG` only as a paragraph boundary and does not track active CommonMark Type 6 HTML blocks. When an HTML block such as `<table>` or `<div>` contains an HTML comment line (`  <!-- header -->`) or a standalone `<style>...</style>` line, the `_RAW` branch calls `flush()` and empties `paragraph`. Any subsequent 4-space-indented HTML line inside the same block then matches `elif not paragraph and content.startswith("    "):` and exits without style stripping.
- **Risk**: CommonMark and Docusaurus MDX keep a Type 6 HTML block active until a blank line, so those 4-space-indented lines render as live HTML with raw `style="..."` attributes and break MDX compilation. If a standalone `<style>` line inside the block strips down to whitespace, the emitted blank line also splits the HTML block and turns following indented tags into a code block.
- **Suggested Fix**: Track an `html_block` flag in `_blocks` whenever `_BLOCK_TAG` starts a Type 6 HTML block, and clear it only on a blank line or container exit. While `html_block` is active, bypass the 4-space indented-code branch even when `paragraph` is empty. Add regression tests in `tools/ci/tests/test_website_doctest.py` for indented `<table>` and `<div>` blocks containing comments and `<style>` lines.

### Issue 2: Multi-line HTML block start tags with text after `>` bypass style stripping
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 122-128, 153-154
- **Description**: Line 122 accepts a closing `>` on a new line only when `content.strip() == ">"`. For a wrapped Type 6 HTML start tag that puts content after `>` on the closing line (for example `<div\n  style="color: red"\n>Hello</div>`), control enters the container loop where `_QUOTE` consumes the leading `>` as a blockquote, appends `0` to `containers`, sets `boundary = True`, and flushes `<div\n  style="color: red"\n` without its closing `>`. Because `_HTML` requires `>` to match a tag, `style="color: red"` stays intact.
- **Risk**: Valid formatted HTML blocks leave `style="..."` unstripped in Markdown mode, diverge from `markdown=False`, corrupt `containers` with a spurious blockquote depth, and break Docusaurus MDX compilation.
- **Suggested Fix**: Do not match `_QUOTE` when a line starting with up to three spaces and `>` closes an open start tag inside an active Type 6 HTML block (while `_OPEN_TAG.search("".join(markup))` matches). Append the closing line to `paragraph` so `_INLINE` strips `style` attributes from the complete tag, and add a regression test in `tools/ci/tests/test_website_doctest.py` covering `<div\n  style="color: red"\n>Hello</div>`.

### Issue 3: `WebsiteChannel.process` skips `text/markdown` cell outputs
- **Severity**: Low
- **File**: tools/docgen/docgen/channels.py
- **Line(s)**: 43-48
- **Description**: `WebsiteChannel.process` strips styles from markdown cells and `text/html` outputs before calling `MarkdownExporter`, but ignores `text/markdown` outputs in `output.get("data", {})`. Previously, post-export stripping ran across the full rendered Markdown output, which also covered `text/markdown` display payloads emitted by `nbconvert.MarkdownExporter`.
- **Risk**: Any notebook cell that emits HTML styles or `<style>` blocks through `IPython.display.Markdown` (`text/markdown` output) writes unstripped CSS into generated Docusaurus `.md` pages and breaks MDX builds.
- **Suggested Fix**: Check for `"text/markdown"` in `data` inside `WebsiteChannel.process` and pass `data["text/markdown"]` through `strip_html_styles(...)` with `markdown=True`. Add a unit test with a `display_data` `text/markdown` output containing both rendered HTML styles and a fenced code block.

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

## Driver resolution on `75c82a7b0b6c6201fe76a2bfca51f7ccfbe92b5f`

The experimental scanner changed multiline tags, nested HTML, empty list items, and comment handling. It is not part of this sync. The port uses the exact exporter from master d82160b56577, as do the other ports. The shared exporter still has limits for nested HTML, code fences and rich Markdown output. These need a common fix on master, not a port-specific parser. No tracked notebook has saved output. All 63 notebooks were exported. The 14 website helper tests and 61 site tests passed without skips.
