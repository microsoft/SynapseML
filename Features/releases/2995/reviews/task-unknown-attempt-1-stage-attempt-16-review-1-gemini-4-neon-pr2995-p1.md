---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 16
round: 1
timestamp: "2026-12-18T19:55:20Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "9bb8a191d61522de82c63b1b95c79cc5d36f7d654257e257915b6e079569b312"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-16-review-1-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected UID-default codegen, Java/Python parameter transfer, and stage overrides in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPython.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptPythonOverrides.scala`, and tests (`core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`); verified runtime UID defaults preserve load/copy round-trips and explicit `setParams(None)` behavior.
- [x] Inspected Markdown HTML-style filtering in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`; found a concrete state-machine defect on container exit at line 43 of `website_markdown.py`.
- [x] Inspected release versioning, Fabric snapshot isolation, and `InternalCompat` OSS wheel packaging/checks in `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `build.sbt`, `pipeline.yaml`, `templates/publish.yml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected 1.2.1 runtime coordinates, Binder install instructions, archive API link selection, training-only category mapping, retired `RecognizeText` replacement with `ReadImage`, SSH forwarding removal, and credential-free MLflow persistence across `README.md`, `start`, `website/src/theme/DocumentationTable/index.js`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `docs/**`, `website/versioned_docs/version-1.2.1/**`, and `website/test/*.test.js`.
- [ ] Executed local builds or tests (not applicable: read-only review environment; verification uses static source inspection and caller-supplied evidence).

## Issues

### Issue 1: Container exit misclassifies 4-space lazy paragraph continuations as indented code
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 36-45, 62-63
- **Description**: `_code_lines` sets `can_indent = True` whenever a line exits a blockquote or list container without a blank line. After a paragraph inside that container, a 4-space-indented line is a CommonMark lazy paragraph continuation, not indented code. Examples include `> Intro\n    <p style="color: red">x</p>` and `100. Intro\n    <p style="color: red">x</p>`. `_code_lines` marks that line as code, so `strip_html_styles` leaves inline `style` attributes and split `<style>` blocks intact.
- **Risk**: Rendered HTML `style="..."` attributes and `<style>` blocks survive notebook export into MDX v3 documentation pages. MDX v3 rejects string `style` attributes and fails the website build.
- **Suggested Fix**: Remove `can_indent = True` from the container-exit branch at line 43 of `tools/docgen/docgen/website_markdown.py`. Keep `can_indent` unchanged on container exit; blank lines, fences, and indented code already leave `can_indent` set to `True`. Add lazy-continuation cases (`> Intro\n    ` and `100. Intro\n    `) to `test_rendered_html_outside_markdown_code` in `tools/ci/tests/test_website_doctest.py`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2995. Head 9766b2033d577489dd929a58ca0114c1682e45a3, integrated target d82160b56577fa20fc662099a101d08c324f10b0, tree 77018e0460b8c7f27d9f27c32c726fe6cd5d924d, manifest e53c07d8e030b8c9f6d924b8ab6637c43f2d303b74a5385036a1f391fbe5f31d.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 16, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking. Human-selected Gemini 4 Neon overrides default model ranking. Includes targeted documentation fixes and source-bound tests. Six assignments per part; all required. Earlier rounds are archived.

## Driver resolution on `9d9bf472de918eb1b8a35fc840d1ed1b62f245c4`

The filter in `tools/docgen/docgen/website_markdown.py` separates
paragraphs and retains multiline style blocks and comments. The scanner
checks list width, quotes, headings, breaks, and matching fence markers.
It preserves code after an escaped backtick and handles unquoted styles.
Sixteen new cases failed before this change. All 54 website doctests and
nine real exports passed. Output stayed identical for all 643 existing
Markdown cells across 63 notebooks.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
