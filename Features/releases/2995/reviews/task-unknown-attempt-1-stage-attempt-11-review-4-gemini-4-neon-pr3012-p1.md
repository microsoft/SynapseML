---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 11
round: 4
timestamp: "2026-12-18T21:07:27Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "175b5f829a1b1030371157336741f3e9adc31d645d9c036abc4bb6f571373012"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-11-review-4-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `tools/docgen/docgen/website_markdown.py` (lines 1-125), `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/__main__.py`, `website/doctest.py`, and `tools/ci/tests/test_website_doctest.py`; found container-exit defect in `_blocks` (lines 42-61).
- [x] Audited UID-default codegen and Python parameter bridge across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/DefaultParamInfo.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Audited `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`.
- [x] Audited `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, `core/src/test/python/synapsemltest/stages/test_udf_transformer.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`.
- [x] Audited release and CI changes across `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `scripts/release/release_ops.py` (including `_operation`, `_accepted_operation`, `_validate_state`, `_validate_build`, `_adopt`, and `_evidence_build`), `scripts/release/test_release_ops.py`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `tools/ci/get_python_version.sh`, and Dockerfiles.
- [x] Audited documentation, notebook, and website test changes across `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `docs/Overview.md`, `docs/Quick Examples/`, `docs/Use with MLFlow/Overview.md`, `README.md`, and `.github/skills/synapseml-branches/`.
- [ ] Local test execution skipped because this review runs in read-only mode without command execution; verified code paths statically against source and supplied validation notes.

## Issues

### Issue 1: Raw HTML block state ignores container exit in `_blocks`
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 42-61
- **Description**: `_blocks` checks `if raw_end:` (lines 42-49) before the container-continuation loop (lines 51-61). When a `<style>` or `<!--` HTML block opens inside a blockquote or list item without a closing tag before the container ends, `_blocks` never detects container exit. Unlike `fence` (cleared at line 57 when `del containers[depth:]` runs), `raw_end` stays active and appends subsequent lines outside the container to `paragraph`. `_blocks` then yields those outside lines with `code=False` until EOF or until a later line contains `</style>` or `-->`.
- **Risk**: An unclosed `<style>` or `<!--` inside a blockquote or list item corrupts later Markdown in the same cell. If an indented or tilde-fenced code block follows, `_blocks` yields it with `code=False` and `_INLINE` strips `style=` attributes from the code. If a later fenced code block contains `</style>`, `_blocks` merges both blocks through `</style>` into one `code=False` chunk. `_INLINE` deletes the opening fence and code body, and the orphaned closing fence opens a phantom fence that hides later HTML styles. If a later fenced block contains `-->`, `_INLINE` skips rendered HTML styles between the two blocks and leaves an orphaned closing fence.
- **Suggested Fix**: Move the `if raw_end:` check in `_blocks` after the `containers` loop (after line 61). Inside the container-exit `else:` branch (lines 55-61), flush any active `raw_end` block: yield `"".join(paragraph), False`, reset `paragraph = []`, and set `raw_end = None`. Then process the current line normally. Add regression tests in `tools/ci/tests/test_website_doctest.py` for unclosed `<style>` and `<!--` blocks inside blockquotes and list items. Cover trailing rendered HTML and trailing indented, tilde-fenced, and backtick-fenced code blocks that contain `</style>` or `-->`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `8f3780819b672a80470a38ae1c5371806cb3578c`

The exporter now keeps tags within their boundaries, masks active quote markers, tracks adjacent multiline style blocks and comments, and ends raw blocks on container exit. Lazy paragraph continuations retain their inline code. The 18 regression cases failed before the change. All 72 tests and nine notebook exports passed. Output stayed identical for 643 Markdown cells across 63 notebooks.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
