---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 3
timestamp: "2026-12-18T20:58:53Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "34691514f7629546f0c6d9f2199321a257cee88a984abc528d828731d94444af"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-3-gemini-4-neon-pr2997-p2.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Inspected all 59 Part 2/3 files under `website/versioned_docs/version-1.2.1/` and diffed changed files against `website/versioned_docs/version-1.2.0/`, confirming no introduced runtime, boundary, concurrency, or error-handling defects.
- [x] Verified `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting one `StringIndexer(..., handleInvalid="keep")` on `train` and applying it to both splits eliminates train/test category index drift, maps unseen or null categories to `__unknown`, and provides `NominalAttribute` metadata (`ml_attr.type == "nominal"`) that `Featurize`'s `OneHotEncoder` handles without unseen-index failure.
- [x] Verified `website/versioned_docs/version-1.2.1/Quick Examples/estimators/core/_Recommendation.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`: correcting `"jacccard"` to `"jaccard"` in Python and Scala prevents silent fallback to raw co-occurrence.
- [x] Verified `website/versioned_docs/version-1.2.1/Quick Examples/transformers/cognitive/_AzureSearch.md` and `_ComputerVision.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala` and `vision/ComputerVision.scala`: replacing `sys.env.getOrElse(..., None)` with `sys.env(...)` restores static `String` typing for `setSubscriptionKey` and `AzureSearchWriter.write` and fails fast when required environment variables are unset.
- [x] Verified `website/versioned_docs/version-1.2.1/Get Started/Set up Cognitive Services.md` against `core/src/main/python/synapse/ml/core/platform/Platform.py`: Fabric vault-name formatting, Databricks secret-scope reads, and Synapse `getSecret` / linked-service guidance match `find_secret`, and no Part 2/3 page persists credential-bearing stages.
- [x] Verified supported `1.2.1` API links, `<DocTable>` props, runtime coordinates, and relative doc paths across `Overview.md`, `Get Started/Install SynapseML.md`, `Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.md`, `Explore Algorithms/Other Algorithms/{Cyber ML.md,Quickstart - Anomalous Access Detection.md}`, `Explore Algorithms/Regression/{Quickstart - Data Cleaning.md,Quickstart - Train Regressor.md}`, and `Quick Examples/transformers/cognitive/_ContentUnderstanding.md` against `core/src/main/python/synapse/ml/cyber/`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/{form/FormOntologyLearner.scala,contentunderstanding/ContentUnderstanding.scala}`, `website/src/theme/DocumentationTable/index.js`, and `website/test/{guideExamples.test.js,documentationTable.test.js,notebookCode.test.js}`; confirmed zero stale `1.2.0`/`1.1.x`/`1.0.x`/`0.11.x`/`SNAPSHOT` doc-version references in Part 2/3.
- [x] Verified `website/versioned_docs/version-1.2.1/Explore Algorithms/Responsible AI/Quickstart - Snow Leopard Detection.md` preserves the `<style>` literal inside the Python `displayDF` code block, matching the approved notebook exporter contract in `website/test/notebookCode.test.js`.