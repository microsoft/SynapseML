---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 4
timestamp: "2026-12-18T20:42:11Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "db6466f6c6e85931ee8fbb1214c07473c7c0a5735da79d716636ff46ce8bd376"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-4-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Inspected `core/src/test/python/synapsemltest/featurize/test_featurize.py` (lines 35–42) against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` and `core/src/main/python/synapse/ml/core/schema/Utils.py`: `setParams(outputCol=None)` delegates with `skip_none=False`, marking `outputCol` set with `None` until `clear(loaded.outputCol)` restores the UID-derived default; verified `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` bumps all three version fields to `1.2.1`.
- [x] Traced categorical feature encoding in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting `StringIndexer(..., handleInvalid="keep")` on `train`, dropping original string columns on `trainCat`/`testCat`, and training `TrainRegressor` preserves `NominalAttribute` metadata (`k + 1` values) for `OneHotEncoder` without breaking downstream `ComputeModelStatistics` or `ComputePerInstanceStatistics`.
- [x] Verified credential-free MLflow separation and API compatibility in `docs/Use with MLFlow/Overview.md` and `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`: all seven chained `AnalyzeText` setters exist on the Scala stage and generated Python wrapper, and authenticated scoring performs in-memory `transform` only without MLflow or Spark persistence.
- [x] Verified supported API links and SSH-forwarding removal across `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Explore Algorithms/Other Algorithms/Cyber ML.md`, `docs/Explore Algorithms/Regression/Quickstart - Train Regressor.ipynb`, `docs/Deploy Models/Overview.md`, and their `website/versioned_docs/version-1.2.1/` snapshots: `ReadImage` and `analyzeResult.readResults` match `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`, all 36 Scala/Python service pairs plus `FormOntologyLearner`, Cyber ML classes, and regression stages exist at their linked paths, and no `RecognizeText`, `forwarding.*`, or `GatewayPorts` references remain.
- [x] Audited `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js` line by line: `useActiveVersion()?.name` maps `"current"` to `undefined`, preserving precedence `docsVersion ?? release ?? context.siteConfig.customFields.version` across unversioned, `current`, archived, and overridden (`docsVersion`) tables; verified `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `website/versions.json`, `website/src/pages/index.js`, and `website/versioned_sidebars/version-1.2.1-sidebars.json` consistently select `1.2.1` and valid `version-1.2.1` doc targets.
- [x] Audited every regex, line-continuation normalization, and assertion in `website/test/guideExamples.test.js` and `website/test/installDocs.test.js` against `README.md`, `start`, `postBuild`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/README.md`, `tools/docker/minimal/Dockerfile`, `tools/ci/get_python_version.sh`, `environment.yml`, `docs/Reference/Docker Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, and `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md`: `1.2.1-spark4.0` coordinates, `linux/amd64` build/run flags, Binder `%pip install synapseml==1.2.1` guidance, and local Ivy (`master`) vs. Maven (`Spark 4.x`) instructions are consistent with zero stale `1.2.0` references in the reviewed scope.
- [ ] Local test execution was not performed (read-only static review only; validation evidence relies on source inspection and caller-supplied results).