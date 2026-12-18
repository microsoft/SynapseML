---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-17T09:06:40Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "ec1e0eadab636623c1447a8c3a64d659b69333941effa568f2d2d34fc8c01487"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-4-gemini-4-neon-narrow-43-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/DefaultParamInfo.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`: verified `pyParamSetter` validates `serviceName` via `TypeConverters.toString` before JVM mutation, synchronizes `serviceName` and `url` in Python `_paramMap`, does not collide with `HasSetLinkedService` or `HasCustomCogServiceDomain`, and emits one `setServiceName` method in `.py` and `.pyi`.
- [x] `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/causal/BaseDiffInDiffEstimator.scala`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, and `deep-learning/src/test/python/synapsemltest/dl/test_hugging_face_sentence_embedder_params.py`: verified `Option[java.util.List[Double]]` to `Optional[list[float]]` conversion, `ParamValidators.inArray` validation across `setForm`/`set`/`ParamPair`/`load`, Spark `4.3` to Fabric alias `2.2` mapping, and removal of the duplicate CPU runtime test.
- [x] `project/ReleaseVersion.scala`, `build.sbt`, `project/build.scala`, `pipeline.yaml`, `templates/publish.yml`, `scripts/release/test_release_version.py`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/test_bump_version.py`, and `.github/workflows/*.yml`: verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` (`$(Build.BuildId)-$(System.JobAttempt)`), `-fabric-<id>-SNAPSHOT` suffixing, `BuildUtils.pythonizedVersion` and `mayOverwrite` logic, `EsrpRelease@14` with `contenttype: Maven` and `Release`-only `AGENT_USE_NODE24: 'true'`, Python `3.15` parametrization, and preserved Spark 4.3 runtime and unbumped `1.2.0` version references.
- [x] `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `scripts/release/release_ops.py`, `scripts/release/release_guard.py`, and `scripts/release/test_release_ops.py`: verified linear two-regex `_check_json_depth` escape/boundary/depth handling, `bytes`/`bytearray` decoding with `json.detect_encoding(..., "surrogatepass")`, removal of queue-time `--variables` on new OSS Maven operations while `release_guard.py maven` sets `SYNAPSEML_RELEASE_*` inside the build, legacy submitted and preflight ledger acceptance/migration, and optional `build.repository.name` validation and evidence export with fail-closed checks on `id`, `type`, mismatched/null `name`, and pipeline definition fields.
- [x] `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`, `website/docusaurus.config.js`, `website/sidebars.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, and `website/test/{guideExamples,installDocs,notebookCode}.test.js`: verified integration of the upstream `master` pre-export HTML style stripper (`d82160b56577fa20fc662099a101d08c324f10b0`) for markdown cells and `text/html` outputs, preserved Spark 4.3 install metadata and intentional `next` Docker setup link, and `DocTable` prop compatibility.
- [x] `environment.yml`, `tools/ci/get_python_version.sh`, `tools/docker/demo/{Dockerfile,README.md,init_notebook.py}`, `README.md`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/AzMapsSearchSchemas.scala`, `docs/` guides/quick examples/notebooks, and `.github/skills/synapseml-branches/`: verified `get_python_version.sh` matches `python=3.15` in `environment.yml`, Docker local build commands match `ARG SYNAPSEML_VERSION=1.2.0-spark4.3`, geospatial `get("output.response.results", 0)` and `get("output.response.addresses", 0)` field accesses match Scala response schemas, Phi notebook `ArrayType`/`MapType`/`StringType` imports, cognitive Scala `sys.env` updates, SAR `jaccard` option, and updated branch-context references.