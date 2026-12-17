---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 4
timestamp: "2026-12-17T10:00:53Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "0ea5fce63326b0ba2ab33b284657e66328a82e00f2246ea640bbf02819250a15"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-4-gemini-4-neon-ship-43-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, `pipeline.yaml`, `templates/publish.yml`, and `tools/ci/tests/test_pipeline_yaml.py`: confirmed `SYNAPSEML_FABRIC_SNAPSHOT_ID` validates `<buildId>-<jobAttempt>` (`[1-9][0-9]*-[1-9][0-9]*`), yields to explicit release tags, preserves `mayOverwrite` and `BuildUtils.pythonizedVersion`, scopes `AGENT_USE_NODE24: 'true'` strictly to `Release` with `EsrpRelease@14` (`contenttype: Maven`), and pairs `InternalCompat` wheel packaging (`packageSynapseML` using `tools/ci/get_python_version.sh` and `sonatype.sbt`'s `dynverSeparator := "-"`) with `check_oss_python` PEP 440 normalization and `Utils.py` byte equality.
- [x] Verified `scripts/release/release_ops.py`, `scripts/release/test_release_ops.py`, `scripts/release/release_config.py`, and `scripts/release/test_release_config.py`: confirmed `_accepted_operation` and `_validate_state` safely accept and migrate legacy OSS Maven operations without breaking `_validate_attempts` or `StateStore` integrity checks, `_validate_build` and `validate_producer_evidence` allow omitted `repository.name` while rejecting invalid `expected_repo` types or mismatched explicit names, and `strict_json` / `_check_json_depth` decode `bytes`/`bytearray` via `json.detect_encoding` (`surrogatepass`) and scan escapes, quotes, and nesting depth without off-by-one or index errors.
- [x] Verified `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`: confirmed the generated `setServiceName` override validates via `self.serviceName.typeConverter` (`TypeConverters.toString`) before JVM calls, updates both `serviceName` and `url` in `_paramMap`, interoperates with `__init__` and `setParams` via `_set_params_via_setters`, and emits one `setServiceName` definition in `.py` and `.pyi`.
- [x] Verified `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, and `deep-learning/src/test/python/synapsemltest/hf/test_hugging_face_sentence_embedder_params.py`: confirmed `ParamValidators.inArray` enforces valid `Normalizer.Form` values, `_mapOption(..., list)` returns native Python `list` or `None` for loss histories, Spark `4.3` maps to Fabric workspace alias `2.2`, and the duplicate Hugging Face embedder test removal leaves parametrized coverage intact.
- [x] Verified `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `website/src/pages/index.js`, `website/docusaurus.config.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, `scripts/bump-version.py`, `scripts/test_bump_version.py`, `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`, `.github/skills/synapseml-branches/`, `README.md`, `tools/docker/demo/README.md`, and updated `docs/` guides and notebooks: confirmed Spark 4.3 / Scala 2.13 / Python 3.15 runtime preservation, `1.2.0` published references without premature version bumps, intentional retention of `docs/next/Reference/Docker%20Setup`, exact upstream master HTML style stripping integration, and type-safe `ArrayType(MapType(StringType(), StringType()))` chat-template UDF matching `HuggingFaceCausalLMTransform.py`.
- [x] Reviewed supplied local validation evidence without executing commands: 61 Node 24 PR-preview tests, 133 pipeline/SBT/website helper checks, three-runtime 1.2.1 import checks, and five PySpark 4.3 generated `DocumentTranslator` tests with main/test compile and ScalaStyle checks were reported as passing on the reviewed scope.