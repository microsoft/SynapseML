---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 3
timestamp: "2026-12-18T20:44:09Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "237fdde04e06fad3205bfd10eb1110eb78a17a59d57984f2b7f08501647e1540"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-3-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting one multi-column `StringIndexer(..., handleInvalid="keep")` on `train` and dropping original string columns prevents train/test category misalignment, emits `NominalAttribute` metadata covering unseen/null values for `Featurize`/`OneHotEncoder`, and keeps all downstream evaluation cells (`ArrDelay`, `prediction`, `L1_loss`, `L2_loss`) valid.
- [x] Verified `docs/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `TextAnalytics.scala`, `CognitiveServiceBase.scala`, and `Wrappable.scala`: replacing persisted `TextSentiment` with in-memory `AnalyzeText` prevents serializing subscription keys into Spark/MLflow artifacts, all seven chained Python setters exist and accept single-string `"en"` auto-batching, and `"error"` captures row-level service failures.
- [x] Verified `core/src/test/python/synapsemltest/featurize/test_featurize.py` and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` against `Wrappable.scala` and `core/src/main/python/synapse/ml/core/schema/Utils.py`: explicit `loaded.setParams(outputCol=None)` passes through `skip_none=False` and sets `_paramMap` to `None` before `clear(loaded.outputCol)` restores the UID default; `VerifyRCodegen` bumps versions to `1.2.1` while preserving temp-directory cleanup.
- [x] Verified `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js` against `website/docusaurus.config.js` and `website/package.json`: `useActiveVersion()?.name` safely handles unversioned pages (`undefined`), maps `"current"` to `siteConfig.customFields.version`, preserves archived version links, and respects explicit `docsVersion` overrides without cross-table state leakage.
- [x] Verified Docker and Binder failure-mode updates across `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/minimal/Dockerfile`, `start`, `postBuild`, `environment.yml`, `README.md`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegen.scala`: `--platform linux/amd64` prevents ARM64 architecture mismatches with x86-64 Miniconda and amd64 OpenJDK 17, and `%pip install synapseml==1.2.1` adds no conflicting `pyspark` constraints in generated `setup.py`.
- [x] Verified `docs/Deploy Models/Overview.md`, `docs/Explore Algorithms/AI Services/Overview.ipynb` (checked `ReadImage` and `analyzeResult.readResults` in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`), `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/R Setup.md`, `tools/helm/zeppelin/zeppelin-env.sh`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, and all 42 added `website/versioned_docs/version-1.2.1/` files in part 1/3 for coordinate consistency, Scala/Spark pairing, SSH-forwarding removal, and stale-version regressions (static inspection only; no tests were executed).