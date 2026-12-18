---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 16
round: 3
timestamp: "2026-12-18T20:06:05Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "fb77c0303be0e8a9287c249ff3663b657744665b5b5d20a968148ec333703d17"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-16-review-3-gemini-4-neon-pr2995-p2.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Inspected all 50 added files in diff part 2/3 under `website/versioned_docs/version-1.2.1/` and confirmed 127-file parity across `docs/`, `website/versioned_docs/version-1.2.0/`, and `website/versioned_docs/version-1.2.1/`, with `website/versioned_sidebars/version-1.2.1-sidebars.json` matching `website/sidebars.js`.
- [x] Verified training-only categorical encoding in `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting multi-column `StringIndexer(..., handleInvalid="keep")` on `train`, transforming both splits, and dropping source string columns preserves `NominalAttribute` metadata (including the `"__unknown"` index) for `Featurize`'s `OneHotEncoder` on unseen or null test categories.
- [x] Verified docgen HTML-style filtering (`tools/docgen/docgen/website_markdown.py`) and MDX safety (`website/docusaurus.config.js`, `website/legacyMarkdownPreprocessor.js`) across all 50 part 2/3 files: `website/versioned_docs/version-1.2.1/Explore Algorithms/Responsible AI/Quickstart - Snow Leopard Detection.md` retains `<style>` inside its Python string literal without leaking rendered HTML styles, and all fenced code blocks have balanced triple-backtick delimiters.
- [x] Verified all relative links, Maven coordinates (`1.2.1`, `1.2.1-spark4.0`, `1.2.1-spark4.1`), Scala exclusion suffixes (`_2.12`/`_2.13`), Python pins (`synapseml==1.2.1`), release tag links, and `mmlspark.blob.core.windows.net/docs/1.2.1/` API links across part 2/3 (including `Overview.md`, `Get Started/Install SynapseML.md`, `Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md`, `Explore Algorithms/Other Algorithms/Cyber ML.md`, `Explore Algorithms/Regression/Quickstart - Train Regressor.md`, and `Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.md`); confirmed zero stale `1.2.0`/`1.1.3`/`1.0.15` references and valid link resolution under `trailingSlash: true`.
- [x] Verified retired API removal (`OpenAICompletion` limited to retirement notices in `Get Started/Set up Cognitive Services.md` and `Explore Algorithms/OpenAI/OpenAI.md`; `FormOntologyLearner` link updated in `Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.md`), Key Vault / `find_secret` documentation alignment with `core/src/main/python/synapse/ml/core/platform/Platform.py`, and credential-free save/load in `Explore Algorithms/OpenAI/AIPrompt.md`.
- [x] Independently checked suspicious code snippets in `website/versioned_docs/version-1.2.1/Quick Examples/estimators/core/_Featurize.md` and `website/versioned_docs/version-1.2.1/Explore Algorithms/LightGBM/Quickstart - Classification, Ranking, and Regression.md` against `website/versioned_docs/version-1.2.0/` and confirmed they are unchanged pre-existing baseline content rather than introduced defects.