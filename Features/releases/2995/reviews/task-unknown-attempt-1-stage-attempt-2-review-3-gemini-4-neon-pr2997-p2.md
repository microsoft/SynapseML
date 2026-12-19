---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-18T20:08:13Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "c1a28b2a33cbf3f302aa169db91d67de3cb129d95b06d802d6aca71e07bdde15"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-3-gemini-4-neon-pr2997-p2.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Inspected all 59 newly added Part 2/3 pages under `website/versioned_docs/version-1.2.1/` (from `Explore Algorithms/OpenAI/Durable AI results.md` through `Quick Examples/transformers/cognitive/_ContentUnderstanding.md`), verified balanced fenced code blocks across all 50 code-bearing files, balanced `<Tabs>`/`<TabItem>`/`<DocTable>` tags across all Quick Examples partials, and valid sidebar targets in `website/versioned_sidebars/version-1.2.1-sidebars.json`.
- [x] Verified training-only category mapping in `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting one multi-column `StringIndexer(handleInvalid="keep")` on `train`, reusing it on `test`, and dropping original string columns sets `NominalAttribute` metadata with `labels :+ "__unknown"` so `Featurize`'s internal `OneHotEncoder` accepts unseen or null test categories without failing or duplicating text features.
- [x] Verified install coordinates, port suffixes, and archive/doc links in `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`, `website/versioned_docs/version-1.2.1/Overview.md`, and `website/versioned_docs/version-1.2.1/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md` against `website/src/installArtifacts.js`, `website/docusaurus.config.js`, and `website/test/installDocs.test.js` (shared `synapseml==1.2.1` wheel, distinct `1.2.1`, `1.2.1-spark4.0`, and `1.2.1-spark4.1` Maven coordinates and tags, version-relative links, and runtime-matched Databricks release-note archive guidance).
- [x] Verified Key Vault secret-lookup instructions in `website/versioned_docs/version-1.2.1/Get Started/Set up Cognitive Services.md` against `core/src/main/python/synapse/ml/core/platform/Platform.py` (`find_secret`): Fabric/Power BI vault-name formatting (`https://{keyvault}.vault.azure.net/`), Databricks scope lookup, and Synapse 2-argument `getSecret` vs explicit 3-argument linked-service usage match runtime behavior.
- [x] Verified API links, retired API handling, and exporter fidelity across Part 2/3 against `website/versioned_docs/version-1.2.0/` and `website/test/guideExamples.test.js`: all `mmlspark.blob.core.windows.net/docs/` links point to `1.2.1`, zero stale `docsVersion` overrides or `RecognizeText` references remain, `OpenAI.md` and `Set up Cognitive Services.md` document `OpenAICompletion` removal, `Quick Examples/estimators/core/_Recommendation.md` fixes `"jacccard"` to `"jaccard"` in Python and Scala, `Quick Examples/transformers/cognitive/_ContentUnderstanding.md` links to the existing `ContentUnderstanding.scala` source, and notebook exports preserve `linestyle="--"` and HTML `<style>` literals inside Python code blocks.
- [x] Verified `website/versioned_docs/version-1.2.1/Explore Algorithms/OpenAI/Durable AI results.md` and `Quickstart - Durable AI results.md` match the shared 1.2.1 snapshot convention (preserving credential-free `AIPrompt.loadOutput` guidance and matching `version-1.2.0`'s shared-snapshot table while branch-local `docs/Explore Algorithms/OpenAI/Durable AI results.md` retains the Spark 4.1 Delta coordinate).
- [ ] Binder launcher setup (`README.md`), MLflow credential-free persistence (`website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`), and `RecognizeText` removal in `AI Services/Overview.md` are outside Part 2/3; inspected `website/test/installDocs.test.js` and `website/test/guideExamples.test.js` for contract context only. No tests or commands were executed in this read-only review.