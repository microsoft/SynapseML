---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 3
timestamp: "2026-12-18T21:43:24Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "82d401373437fc82b586c93321a1c9ae7db3df602065f853f80c951034751b8e"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-3-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting multi-column `StringIndexer(..., handleInvalid="keep")` on `train`, dropping raw string columns, and relying on `NominalAttribute` metadata keeps unseen, null, and null-label-only categories valid through `TrainRegressor`'s null-label filtering and `Featurize`'s `OneHotEncoder`.
- [x] Verified `docs/Use with MLFlow/Overview.md` and `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`: the in-memory `AnalyzeText` example uses valid `SentimentAnalysis` kind, scalar `setLanguage("en")` Py4J overload, `setLocation`, `setSubscriptionKey`, `setTextCol`, `setOutputCol`, and `setErrorCol` without persisting credentials.
- [x] Verified `core/src/test/python/synapsemltest/featurize/test_featurize.py` against `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/Explode.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`: `setParams(outputCol=None)` passes `skip_none=False`, explicitly setting `outputCol` to `None` until `clear(outputCol)` restores the UID-derived default, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` updates test fixture versions to `1.2.1` with temp-dir cleanup in `finally`.
- [x] Verified `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js` against `website/package-lock.json` (`@docusaurus/plugin-content-docs` `3.10.2`) and all `<DocTable>` usages: `docsVersion ?? release ?? context.siteConfig.customFields.version` safely handles non-docs routes (`undefined`), unreleased docs (`current`), archived releases (`1.2.0`), current release (`1.2.1`), and explicit `docsVersion` overrides with per-call isolated `vm` sandboxes in tests.
- [x] Verified `website/test/installDocs.test.js` (including the incremental shared `Developer Setup.md` runtime build and Fabric E2E assertions), `website/test/guideExamples.test.js`, `website/src/pages/index.js`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, and `website/versions.json`: CRLF-safe heading splits, multi-line Docker `--platform linux/amd64` continuation matching, `SYNAPSEML_DOCS_PREVIEW` publication gating, and source/published parity checks cover all updated install and guide paths.
- [x] Verified `README.md`, `start`, `postBuild`, `environment.yml`, `tools/docker/demo/{Dockerfile,README.md,init_notebook.py}`, `tools/docker/minimal/Dockerfile`, `docs/Reference/Docker Setup.md`, `docs/Deploy Models/Overview.md`, `docs/Explore Algorithms/AI Services/Overview.ipynb` (`ReadImage` against `ComputerVision.scala`), `docs/Explore Algorithms/Deep Learning/ONNX.md` (`1.17.3` against `project/OnnxRuntimeDependency.scala`), and Part 1/3 `website/versioned_docs/version-1.2.1/` snapshots: no stale `1.2.0`, deprecated `RecognizeText`, or removed `forwarding.*`/`GatewayPorts` references remain, and Binder/Docker startup behavior matches the documented commands.