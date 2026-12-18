---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 1
timestamp: "2026-12-18T20:46:19Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "901a181e7044de7a8e38b948e887389c665f424e5d28d6527dcf04c990a78a53"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-1-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified version, Maven coordinate, and runtime consistency (`1.2.1`, `1.2.1-spark4.0`, `1.2.1-spark4.1`, shared `synapseml==1.2.1`) across `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/{Docker,Dotnet,Quickstart - LightGBM in Dotnet,R} Setup.md`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, and `website/versions.json`, with `website/test/published-spark-ports.lock` intentionally unchanged before publication.
- [x] Verified `linux/amd64` Docker demo/guide alignment and `spark4.1` baseline (`Spark 4.1.1`, `Scala 2.13`, `Python 3.13`, `1.2.1-spark4.1`) across `docs/Reference/Docker Setup.md`, `tools/docker/demo/{Dockerfile,README.md,init_notebook.py}`, `tools/docker/minimal/Dockerfile`, `start`, `tools/ci/get_python_version.sh`, and `environment.yml`.
- [x] Verified supported API doc links (`1.2.1` URLs, `ReadImage` replacing retired `RecognizeText`, `GetCustomModel`, `FormOntologyLearner`, core and cyber stages) in `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Explore Algorithms/Regression/Quickstart - {Data Cleaning,Train Regressor}.ipynb`, and `docs/Explore Algorithms/Other Algorithms/Cyber ML.md` against actual classes under `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/` and `core/src/main/{scala,python}/`.
- [x] Verified security and credential-free persistence boundaries: `docs/Deploy Models/Overview.md` removes `GatewayPorts yes`, `forwarding.*`, and `forwarding.keySas` instructions; `docs/Use with MLFlow/Overview.md` keeps MLflow save/log on credential-free `LightGBMClassifier` and uses in-memory `AnalyzeText` (`.setLanguage("en")` with 1-tuple `spark.createDataFrame` input), checked against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`.
- [x] Verified training-fitted multi-column `StringIndexer(..., handleInvalid="keep")` in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` against `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` `OneHotEncoder` handling, and verified explicit `outputCol=None` `setParams`/`isSet`/`clear` assertions in `core/src/test/python/synapsemltest/featurize/test_featurize.py` against `Wrappable.scala`.
- [x] Reviewed `website/src/theme/DocumentationTable/index.js`, `website/src/pages/index.js`, `website/test/{documentationTable,guideExamples,installDocs}.test.js`, and all Part 1 `website/versioned_docs/version-1.2.1/` files (`Deploy Models/` through `Explore Algorithms/OpenAI/AIPrompt.md`) for stale version references, sample DataFrame schemas, and credential-free save patterns; no introduced defects found. Note: tests were not executed in this read-only review; validation relies on source/diff inspection and supplied pre-run evidence.

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2997. Head 771b4ce512fc55876b648007d2a0396fd19a6605, integrated target 5cda98c3a75cca583fff67be13ec3f5c8636c4db, tree 4a8d079cd33fc4579f1ade336fd37d27e2c4b85b, manifest dffcf8121d2a2a03956aad8eb7235b49f29646b878c92fe027d4d4363f10d177.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 3, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. The maintainer authorized more review cycles. One additional precommit review on this exact candidate after stage 2; no automatic repeats, reset of earlier usage, or additional CI retries. Human-selected Gemini 4 Neon overrides default ranking. Only public code and review text. Do not infer publication approval. Retain earlier rounds separately.