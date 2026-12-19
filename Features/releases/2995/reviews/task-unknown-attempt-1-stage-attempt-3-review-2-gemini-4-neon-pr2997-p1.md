---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 2
timestamp: "2026-12-18T20:43:56Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "1e4f11ff6ca9267c64a10a319ceb103e70f2ae82ddbfb0313784c32eba29dacc"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-2-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified `DocumentationTable` version resolution in `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js` (`useActiveVersion` from `@docusaurus/plugin-content-docs/client`, pinned to `3.10.2` via `@docusaurus/preset-classic` in `website/package-lock.json`): explicit `docsVersion` overrides active archived release version, `"current"` maps to `undefined` for `siteConfig.customFields.version` fallback, and isolated Babel/VM unit tests cover all precedence paths.
- [x] Verified website version configuration, routing, and contract tests across `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/test/installDocs.test.js`, and `website/test/guideExamples.test.js`: `docs/Reference/Docker%20Setup` aligns with published landing-page doc links and exists in `version-1.2.1`, shared install metadata matches `README.md` and `docs/Get Started/Install SynapseML.md`, and contract tests cover both `docs/` and `website/versioned_docs/version-1.2.1/`.
- [x] Verified Python wrapper and R codegen test updates in `core/src/test/python/synapsemltest/featurize/test_featurize.py` and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` and `core/src/main/python/synapse/ml/core/schema/Utils.py`: `setParams(outputCol=None)` exercises `pySetParamsFunc` (`skip_none=False`) cleanly alongside explicit `clear(outputCol)` UID-default restoration.
- [x] Verified pipeline, API, and security documentation refactors against Scala sources: `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` (`StringIndexer(..., handleInvalid="keep").fit(train)` with `NominalAttribute` metadata consumed by `OneHotEncoder` in `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`), `docs/Use with MLFlow/Overview.md` (`AnalyzeText` setters in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/AnalyzeText.scala` and `TextAnalytics.scala`, plus credential-free `save_model`), `docs/Explore Algorithms/AI Services/Overview.ipynb` (`ReadImage` and `analyzeResult.readResults` in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala` and `OCRSchemas.scala`), and `docs/Deploy Models/Overview.md` (removal of unverified SSH forwarding and SAS-in-reader-options guidance).
- [x] Verified Spark 4.1 branch-conventions and container/runtime coordinates across `build.sbt`, `.github/skills/synapseml-branches/references/branch-spark4p1.md`, `start`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/README.md`, `tools/docker/minimal/Dockerfile`, `tools/helm/zeppelin/zeppelin-env.sh`, `docs/Reference/Docker Setup.md`, `docs/Explore Algorithms/Deep Learning/ONNX.md` (matching `project/OnnxRuntimeDependency.scala`), and the 42 part-1 snapshot files under `website/versioned_docs/version-1.2.1/` (no stale `1.2.0`/`1.1.3-spark4` coordinates, `RecognizeText`, `forwarding.*`, or leaked `<style>` tags; read-only inspection only, no tests executed).