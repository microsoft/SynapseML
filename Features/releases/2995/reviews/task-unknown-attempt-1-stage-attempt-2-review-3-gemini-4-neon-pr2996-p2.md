---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-18T20:07:10Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "0a3ae37c02fddee2e0dc771a9486f9aa06963279a8b2e2fd0a980b52264b0389"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-3-gemini-4-neon-pr2996-p2.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Compared all 59 added files in part 2/3 under `website/versioned_docs/version-1.2.1/` against the `website/versioned_docs/version-1.2.0/` baseline (17 changed, 42 identical) and verified alignment with corresponding `docs/` source files.
- [x] Verified training-only category mapping in `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: multi-column `StringIndexer(..., handleInvalid="keep").fit(train)` emits nominal `ml_attr` metadata with `numTrainLabels + 1` values so `Featurize`'s `OneHotEncoder(dropLast=true, handleInvalid="error")` encodes unseen or null test categories cleanly as all-zero vectors, and `.drop(*categoricalCols)` prevents raw strings from entering text featurization.
- [x] Verified install coordinates, Spark/Scala/Python matrix, and relative Docusaurus links in `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`, `website/versioned_docs/version-1.2.1/Overview.md`, and `website/versioned_docs/version-1.2.1/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md` against `build.sbt`, `environment.yml`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, and existing target pages in `website/versioned_docs/version-1.2.1/Reference/` (`Docker Setup.md`, `Developer Setup.md`, `R Setup.md`).
- [x] Verified credential and environment-variable failure modes in `website/versioned_docs/version-1.2.1/Get Started/Set up Cognitive Services.md` (against `core/src/main/python/synapse/ml/core/platform/Platform.py`), `website/versioned_docs/version-1.2.1/Quick Examples/transformers/cognitive/_AzureSearch.md`, and `website/versioned_docs/version-1.2.1/Quick Examples/transformers/cognitive/_ComputerVision.md`: all 8 Scala `sys.env("...")` updates resolve the prior `Any` compile error and fail fast with `NoSuchElementException` when unset, matching `AzureSearch.scala` and `ComputerVision.scala`.
- [x] Verified native-runtime notes, API links, `<DocTable>` resolution, and notebook export restoration across `website/versioned_docs/version-1.2.1/Explore Algorithms/Vowpal Wabbit/Overview.md` (against `tools/native/vw/README.md` and `build.sbt`), `website/versioned_docs/version-1.2.1/Quick Examples/transformers/_OpenCV.md` (`org.openpnp:opencv:4.9.0-0`), `website/versioned_docs/version-1.2.1/Quick Examples/estimators/core/_Recommendation.md` (`"jaccard"` in `SAR.scala`), `website/versioned_docs/version-1.2.1/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.md` (`FormOntologyLearner.scala`), `website/versioned_docs/version-1.2.1/Quick Examples/transformers/cognitive/_ContentUnderstanding.md` (`ContentUnderstanding.scala`, `website/src/theme/DocumentationTable.js`), `website/versioned_docs/version-1.2.1/Explore Algorithms/Other Algorithms/Cyber ML.md`, `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Train Regressor.md`, and the 3 master-exporter restorations (`linestyle="--"` and `<style>` block in `website/legacyMarkdownPreprocessor.js` scope).
- [x] Inspected `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, `website/test/sarDocs.test.js`, and `website/test/documentationTable.test.js` (read-only; no tests were executed in this review) and confirmed part 2/3 introduces no uncovered edge-case regressions.