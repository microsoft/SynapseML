---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 4
timestamp: "2026-12-18T21:43:40Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "d1a6a3c38460fcc8e678bbe88e46ce32218bf2e1b13555cc223f9fa17e254964"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-4-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Inspected `core/src/test/python/synapsemltest/featurize/test_featurize.py` (lines 21–42) against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` and `core/src/main/python/synapse/ml/core/schema/Utils.py`: constructor `outputCol=None` skips unset values (`skip_none=True`) to retain UID defaults, while `loaded.setParams(outputCol=None)` sets `outputCol` to `None` (`skip_none=False`), so `isSet` is `True`, `getOutputCol()` is `None`, and `clear` restores `stage.uid + "_output"`. Confirmed `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` (lines 23–25) updates all three version strings to `"1.2.1"`.
- [x] Inspected `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js`: verified `useActiveVersion()` from `@docusaurus/plugin-content-docs/client` and precedence `docsVersion ?? release ?? context.siteConfig.customFields.version`, mapping `"current"` and unversioned routes to `customFields.version` while preserving archived doc versions and explicit `docsVersion` overrides.
- [x] Traced `website/test/installDocs.test.js` and `website/test/guideExamples.test.js` line by line: verified LF/CRLF-safe heading splits (`\n### `) and regexes for `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` (local Ivy vs Maven `~/.m2/repository`; Spark 4.0 Fabric E2E disabled vs `master`/`spark4.1`), Docker `linux/amd64` and `--pull=never` checks across `docs/Reference/Docker Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, and `tools/docker/demo/README.md`, Binder setup checks in `README.md`, and source/published parity checks.
- [x] Traced `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` (lines 108–150) and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` through `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting `StringIndexer(..., handleInvalid="keep")` on `train` writes nominal `ml_attr` metadata (including the unseen/null category slot) on `*Index` columns before dropping original string columns, preserving category sizes in `Featurize`'s `OneHotEncoder` after `TrainRegressor` drops null-label rows.
- [x] Verified `docs/Use with MLFlow/Overview.md`, `docs/Deploy Models/Overview.md`, and `docs/Explore Algorithms/AI Services/Overview.ipynb` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/OCRSchemas.scala`: `AnalyzeText` supports all chained setters without credential persistence, Spark Serving removes insecure SSH forwarding/`keySas` guidance, and `ReadImage` links and `analyzeResult.readResults` output match the JVM API.
- [x] Audited version coordinates, Scala binary suffixes, Docker/Binder/Zeppelin scripts (`start`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/minimal/Dockerfile`, `tools/helm/zeppelin/zeppelin-env.sh`), `README.md`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and all 42 newly added files in Part 1/3 under `website/versioned_docs/version-1.2.1/`: confirmed valid frontmatter titles across all 42 pages, alignment with `build.sbt` (`sparkVersion = "4.0.1"`, `scalaMajorVersion = 2.13`) and `project/OnnxRuntimeDependency.scala` (`1.17.3`), and zero stale `1.2.0` or `RecognizeText` references.