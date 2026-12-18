---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 3
timestamp: "2026-12-18T21:55:23Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "3efd7ce8caa5105f42ad82b603cbb151016985aaff177359a802f75893eab1fa"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-3-gemini-4-neon-pr2996-p2.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Audited `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`, `Overview.md`, `Get Started/Create a Spark Cluster.md`, `Get Started/Quickstart - Your First Models.md`, `Get Started/Set up Cognitive Services.md`, and `Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md` against `website/docusaurus.config.js`, `website/src/installArtifacts.js`, and `website/test/installDocs.test.js`: runtime coordinates (`1.2.1`, `1.2.1-spark4.0`, `1.2.1-spark4.1`), Scala `2.12`/`2.13` excludes, shared `synapseml==1.2.1` wheel pins, and omitted `Latest master snapshot` guidance match the release snapshot contract.
- [x] Verified relative Markdown links, `<DocTable>` component imports/attributes, and MDX partial imports across all Part 2/3 files under `website/versioned_docs/version-1.2.1/` against `website/docusaurus.config.js` (`trailingSlash: true`), `website/src/theme/DocumentationTable/index.js`, `website/legacyMarkdownPreprocessor.js`, and `website/versioned_sidebars/version-1.2.1-sidebars.json`: all relative `.md` and extensionless links resolve to existing targets, all `mmlspark.blob.core.windows.net/docs/` URLs point to `1.2.1`, and the only `<style>` block (`Explore Algorithms/Responsible AI/Quickstart - Snow Leopard Detection.md`) resides inside a fenced Python string literal preserved by the exporter.
- [x] Verified edge-case handling in `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/DataConversion.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting a single multi-column `StringIndexer(..., handleInvalid="keep")` on `train` and applying it to both splits prevents train/test category drift and null/unseen category failures while preserving nominal metadata for `OneHotEncoder`.
- [x] Audited `website/versioned_docs/version-1.2.1/Explore Algorithms/OpenAI/AIPrompt.md`, `Durable AI results.md`, `Quickstart - Durable AI results.md`, `Unified AI prompting.md`, `OpenAI_ToolUse.md`, and `Quickstart - OpenAI Responses Tool Calling.md`: stage persistence examples clear `AADToken` before saving and rebind credentials on load, stored-response cleanup in `try/finally` preserves original exceptions, durable quickstart execution flags default to `False` with `releaseOutputOwner` commented out, and concurrency, owner-quiescence, timeout, and Delta maintenance failure modes are explicitly bounded.
- [x] Audited `website/versioned_docs/version-1.2.1/Quick Examples/estimators/` and Part 2/3 `Quick Examples/transformers/` partials (`_AzureSearch.md`, `_ComputerVision.md`, `_ContentUnderstanding.md`, `_OpenCV.md`, `_VW.md`, `_Recommendation.md`, `_AutoML.md`, `_Featurize.md`, `_causalInferenceDML.md`) against `version-1.2.0` and `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`: Scala credential lookups replace invalid `sys.env.getOrElse(..., None)` with `sys.env(...)`, `SAR` `jaccard` similarity matches `SAR.scala`, and remaining legacy `synapse.ml.cognitive` DocTable URLs and `_Featurize.md` tuple examples were confirmed pre-existing in `version-1.2.0`.
- [x] Scanned all Part 2/3 `website/versioned_docs/version-1.2.1/` files (including `Explore Algorithms/OpenCV/`, `Other Algorithms/`, `Regression/`, `Responsible AI/`, and `Vowpal Wabbit/`) for stale version pins, leaked machine paths, placeholder markers, embedded credentials, and broken JSX/MDX attributes; no introduced defects were found.