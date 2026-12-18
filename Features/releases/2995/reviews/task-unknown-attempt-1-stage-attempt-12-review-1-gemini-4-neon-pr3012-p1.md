---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 12
round: 1
timestamp: "2026-12-18T21:45:55Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "c571e8e55c5bf794de95fd0be024041cf5f87ffb29c78422ed5b24ec32fef86f"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-12-review-1-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited UID-derived default codegen and runtime transfer in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, and custom `pyInitFunc()` overrides (`AIPromptPython.scala`, `OpenAIPromptPythonOverrides.scala`, `ContentUnderstandingParams.scala`).
- [x] Audited runtime fixes and tests across `DocumentTranslator.scala`, `test_ServiceParamPythonBridge.py`, `AIFoundryChatCompletion.scala`, `OpenAIChatCompletion.scala`, `UnicodeNormalize.scala`, `DiffInDiffModel.py`, `test_hugging_face_sentence_embedder_params.py`, and `FabricWorkspaceRuntime.scala` (confirmed Spark 4.3 maps to Fabric Runtime `2.1`).
- [x] Audited CI, versioning, and release tooling in `project/ReleaseVersion.scala`, `project/build.scala`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `scripts/release/test_release_config.py`, and `scripts/release/test_release_ops.py`.
- [x] Audited website CSS stripping and notebook export in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, and documentation/workflow updates (`.github/skills/synapseml-branches/`, `.github/workflows/`, `README.md`, `docs/`, `website/`, `tools/docker/demo/`).

## Issues

### Issue 1: Multiline HTML tags with content after the closing angle bracket bypass style stripping
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 117-125, 145-146
- **Description**: In `_blocks`, the tag-continuation check on line 117 accepts only lines where `content.strip() == ">"`. When a multiline HTML opening tag closes on a line that also contains text or markup (for example, `<div\n  style="color: red"\n>Hello</div>` or `></div>`), line 117 evaluates to `False`. The loop on line 122 then matches `_QUOTE` on the leading `>`, sets `boundary = True`, and flushes the incomplete opening tag without its closing `>`. Because `_INLINE` requires a complete tag ending in `>`, the `style` attribute remains intact.
- **Risk**: Valid multiline HTML blocks and JSX elements with inline content after `>` retain string `style="..."` attributes in exported website Markdown. Docusaurus MDX and React reject HTML string `style` attributes at build or render time, breaking affected documentation pages.
- **Suggested Fix**: Match any leading tag-closing `>` with `_QUOTE.match(content)` when `paragraph` has an open tag (`_OPEN_TAG.search("".join(markup))`) and the trailing text does not open a fenced code block (`_FENCE.fullmatch(rest)`). Append the line without adding a blockquote container, and run `_raw_end(rest)` when the trailing text starts a raw block (`_RAW.match(rest)`). Add regression tests in `tools/ci/tests/test_website_doctest.py` for multiline tags closing with `>Hello</div>`, `></div>`, and nested blockquotes.

### Issue 2: WebsiteChannel skips text/markdown cell outputs when stripping HTML styles
- **Severity**: Medium
- **File**: tools/docgen/docgen/channels.py
- **Line(s)**: 40-50
- **Description**: `WebsiteChannel.process` runs `strip_html_styles` only on markdown cell sources and `text/html` output payloads before invoking `MarkdownExporter`. In `nbconvert`, `MarkdownExporter` renders `text/markdown` cell outputs verbatim with higher priority than `text/html`. Unlike the previous post-export stripping pass, this change leaves `<style>` blocks and inline `style` attributes inside `text/markdown` outputs untouched.
- **Risk**: Any notebook cell that emits rich Markdown output containing HTML styles (for example, via `IPython.display.Markdown`) writes unstripped `<style>` blocks or `style="..."` attributes into the generated website Markdown. MDX fails to render those pages.
- **Suggested Fix**: Check for `"text/markdown"` in `output.get("data", {})` inside `WebsiteChannel.process` and replace `data["text/markdown"]` with `strip_html_styles(data["text/markdown"])`. Add a test case in `website/test/notebookCode.test.js` with a `text/markdown` output that contains both a fenced code block and rendered HTML styles.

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

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#3012. Head dad1e502e7844e7f87cc8b4ab979a4bfd1db5643, integrated target 8ba117abc4cc18484628feccbfb56dca3d719a8c, tree 8f3780819b672a80470a38ae1c5371806cb3578c, manifest 3a9c7099e792fadc95145d23d15f29a98b58b522166f0e86fb8be0b460f525bd.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 12, 1 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking. One bounded precommit pass for new evidence under the maintainer's explicit additional parallel review authorization. Retain cumulative usage. No automatic repeats or infrastructure retries. Reviewer selected by the maintainer on the current live catalog, maximum xhigh. Complexity includes stateful Markdown filtering, not a replacement Markdown renderer.

## Driver resolution on `75c82a7b0b6c6201fe76a2bfca51f7ccfbe92b5f`

The experimental scanner changed multiline tags, nested HTML, empty list items, and comment handling. It is not part of this sync. The port uses the exact exporter from master d82160b56577, as do the other ports. The shared exporter still has limits for nested HTML, code fences and rich Markdown output. These need a common fix on master, not a port-specific parser. No tracked notebook has saved output. All 63 notebooks were exported. The 14 website helper tests and 61 site tests passed without skips.
