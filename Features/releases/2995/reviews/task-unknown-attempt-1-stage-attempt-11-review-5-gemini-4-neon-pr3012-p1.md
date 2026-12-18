---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 11
round: 5
timestamp: "2026-12-18T20:52:33Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "70075d731e472babb4345b5cecf1790a7c03e23b43faeab93a9b6aa789f69ebc"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-11-review-5-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `docs/Overview.md` (line 14), `website/test/installDocs.test.js` (lines 1-482, specifically line 429), `website/src/installArtifacts.js`, `website/test/published-spark-ports.lock`, `README.md`, and `.github/workflows/website-deploy.yml` (lines 1-95); confirmed stale regex assertion at `website/test/installDocs.test.js:429` fails under `npm test` without executing tests.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`; verified CommonMark block/inline style-stripping regressions and standalone/repository `WebsiteChannel.process` assertions alongside caller-supplied validation evidence.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`; verified UID default codegen, `.py`/`.pyi` generation, `setParams`, `clear`, `copy`, persistence, and `_from_java` coverage.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala` and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`; verified custom `serviceName` setter codegen, URL synchronization, `copy`, `_transfer_params_to_java`, invalid-input rejection without JVM calls, and save/load tests.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `UnicodeNormalizeSuite.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `test_diff_in_diff_model.py`, `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceSentenceEmbedder.py`, `test_hugging_face_sentence_embedder_params.py`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`; verified positive, negative, persistence, and Spark 4.3 Fabric Runtime 2.1 test coverage.
- [x] Inspected `pipeline.yaml`, `project/ReleaseVersion.scala`, `scripts/release/release_ops.py`, `scripts/release/release_config.py`, `scripts/release/release_matrix.py`, `scripts/bump-version.py`, and their corresponding pytest suites (`tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/test_release_*.py`, `scripts/test_bump_version.py`); verified `SYNAPSEML_FABRIC_SNAPSHOT_ID`, ESRP/Node24 scoping, `InternalCompat` wheel/helper checks, legacy OSS Maven ledger handling, and Spark 4.3 release matrix/docs tests.

## Issues

### Issue 1: Update Overview Scala 2.13 regex in website install docs test
- **Severity**: High
- **File**: website/test/installDocs.test.js
- **Line(s)**: 429
- **Description**: `docs/Overview.md` line 14 updates the Scala 2.13 wording to `Spark 4.0, 4.1, and 4.3 use Scala 2.13.`. `website/test/installDocs.test.js` line 429 still asserts `/Spark 4\.0 and 4\.1 use Scala 2\.13/` against `docs/Overview.md`. `docs/Overview.md` no longer contains matching text, so the test fails.
- **Risk**: `.github/workflows/website-deploy.yml` triggers on pull requests that modify `docs/**`, `website/**`, or `tools/docgen/**`. The workflow runs `npm test` in `website/`, which executes `website/test/installDocs.test.js`. This stale assertion fails `npm test` and blocks the website CI check on this pull request.
- **Suggested Fix**: Update the regular expression in `website/test/installDocs.test.js` line 429 to `/Spark 4\.0, 4\.1, and 4\.3 use Scala 2\.13/`. Run `SYNAPSEML_DOCS_PREVIEW=true npm test` in `website/` to verify the fix.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `8f3780819b672a80470a38ae1c5371806cb3578c`

The Scala 2.13 assertion now includes Spark 4.3, matching the updated overview. All 61 website tests passed without skips.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
