---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 16
round: 1
timestamp: "2026-12-18T20:01:24Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "65431ff50f5642667b1f7e471f4b1babc2f6c68b0d3f4023a189f7378ff87592"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-16-review-1-gemini-4-neon-pr2995-p2.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified all 50 added Markdown files in part 2/3 under `website/versioned_docs/version-1.2.1/` against `website/versioned_docs/version-1.2.0/` and `docs/` for introduced correctness, security, link, and schema defects; confirmed zero hardcoded secrets, zero dead legacy domains, zero stale SynapseML version coordinates, and zero `docsVersion` overrides in `Quick Examples/estimators/`.
- [x] Checked `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md` and `website/versioned_docs/version-1.2.1/Overview.md` against `website/src/installArtifacts.js` and `website/docusaurus.config.js`: confirmed shared `synapseml==1.2.1` wheel, port-suffixed Maven coordinates (`_2.12:1.2.1`, `_2.13:1.2.1-spark4.0`, `_2.13:1.2.1-spark4.1`), matching `_2.12`/`_2.13` `spark.jars.excludes`, release tag links (`v1.2.1`, `v1.2.1-spark4.0`, `v1.2.1-spark4.1`), and valid version-relative links (`../Reference/Docker%20Setup.md`, `../Reference/Developer%20Setup.md`, `Get%20Started/Install%20SynapseML.md`).
- [x] Checked training-only categorical encoding in `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: multi-column `StringIndexer(..., handleInvalid="keep").fit(train)` transformed onto both splits with original string columns dropped aligns with `Featurize`'s `NominalAttribute` / `OneHotEncoder` handling, and all PySpark API doc links in `Quickstart - Data Cleaning.md`, `Quickstart - Train Regressor.md`, `Other Algorithms/Cyber ML.md`, and `OpenAI/Quickstart - Understand and Search Forms.md` (`FormOntologyLearner`) point to `1.2.1`.
- [x] Checked security and credential-handling docs in `website/versioned_docs/version-1.2.1/Get Started/Set up Cognitive Services.md`, `Explore Algorithms/OpenAI/AIPrompt.md`, `Explore Algorithms/OpenAI/Unified AI prompting.md`, `Explore Algorithms/OpenAI/Durable AI results.md`, and `Explore Algorithms/OpenAI/Quickstart - Durable AI results.md` against `core/src/main/python/synapse/ml/core/platform/Platform.py` and `core/src/main/python/synapse/ml/core/schema/Utils.py`: confirmed least-privilege Key Vault RBAC/policy instructions match `find_secret`, `saveable.clear(saveable.AADToken)` clears both JVM and Python `ServiceParam` state before saving, and retired `OpenAICompletion` is documented as removed.
- [x] Checked docgen HTML-style filtering (`tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`) across all affected exported notebooks in part 2/3 (`Explore Algorithms/Responsible AI/Quickstart - Snow Leopard Detection.md`, `Explore Algorithms/Regression/Quickstart - Vowpal Wabbit and LightGBM.md`, `Explore Algorithms/Vowpal Wabbit/Quickstart - Classification, Quantile Regression, and Regression.md`, `Explore Algorithms/Responsible AI/Explanation Dashboard.md`, `Explore Algorithms/Responsible AI/Tabular Explainers.md`, `Get Started/Set up Cognitive Services.md`): confirmed rendered Markdown `<img>` inline `style` attributes are stripped while Python code cells (`<style>...</style>` in `displayDF` and matplotlib `linestyle="--"`) remain intact.
- [x] Confirmed no tests or commands were executed in this read-only review; validation relied on source, configuration, and test-file inspection (`website/test/*.test.js`, `website/doctest.py`, `lightgbm/src/test/resources/python-interop/generate.py`).