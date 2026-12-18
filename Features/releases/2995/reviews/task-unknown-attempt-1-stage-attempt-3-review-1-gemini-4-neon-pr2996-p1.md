---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 1
timestamp: "2026-12-18T20:44:07Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "428ccbb5b6beac465176e93c979e5cea362de8cbf082079a130f0954e641b805"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-1-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified Python UID parameter assertions in `core/src/test/python/synapsemltest/featurize/test_featurize.py` against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/Explode.scala`, and `core/src/main/python/synapse/ml/core/schema/Utils.py` (`setParams(outputCol=None)` sets `outputCol` explicitly to `None` and `clear` restores the UID default); verified version update in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`.
- [x] Verified security and credential-free persistence updates in `docs/Deploy Models/Overview.md` and `website/versioned_docs/version-1.2.1/Deploy Models/Overview.md` (removed unverified SSH forwarding and `forwarding.keySas` options), `docs/Use with MLFlow/Overview.md` (replaced persisted `TextSentiment` MLflow snippet with in-memory `AnalyzeText` scoring verified against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala` and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`), and persistence examples across Part 1/3 files under `website/versioned_docs/version-1.2.1/` (`Explore Algorithms/OpenAI/AIPrompt.md`, `Explore Algorithms/AI Services/Content Understanding.md`, and local ML quickstarts).
- [x] Verified categorical encoding and sample data types in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` against `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/DataConversion.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` (single `StringIndexer(..., handleInvalid="keep").fit(train)` applied to both splits with original string columns dropped aligns train/test indices and supplies `NominalAttribute` metadata for one-hot encoding).
- [x] Verified supported `1.2.1` API links in `docs/Explore Algorithms/AI Services/Overview.ipynb`, `website/versioned_docs/version-1.2.1/Explore Algorithms/AI Services/Overview.md`, `docs/Explore Algorithms/Other Algorithms/Cyber ML.md`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, and `docs/Explore Algorithms/Regression/Quickstart - Train Regressor.ipynb` against Scala/Python sources (including `ReadImage` replacing retired `RecognizeText` in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala` and `OCRSchemas.scala`).
- [x] Verified `1.2.1` / `1.2.1-spark4.0` / `1.2.1-spark4.1` coordinates, Docker `linux/amd64` and localhost port-binding guidance, Binder `%pip install` steps, and ONNX `1.17.3` pins across `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `docs/Reference/{Dotnet Setup,Quickstart - LightGBM in Dotnet,R Setup}.md`, `docs/Explore Algorithms/Deep Learning/{Getting Started,ONNX}.md`, `docs/Explore Algorithms/LightGBM/LightGBM - Quantile Regression for Drug Discovery (Scala).md`, `docs/Explore Algorithms/Anomaly Detection/Quickstart - Isolation Forests.ipynb`, `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, `start`, `tools/docker/{demo,minimal}/Dockerfile`, `tools/docker/demo/{README.md,init_notebook.py}`, and `tools/helm/zeppelin/zeppelin-env.sh` against `build.sbt`, `environment.yml`, `tools/ci/get_python_version.sh`, and `project/OnnxRuntimeDependency.scala` (zero stale `1.2.0` references in modified docs or Part 1/3 `version-1.2.1` files).
- [x] Verified version-aware API link resolution and release metadata in `website/src/theme/DocumentationTable/index.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/docusaurus.config.js`, `website/versions.json`, `website/package-lock.json`, and `website/test/{documentationTable,guideExamples,installDocs}.test.js`, including shared local Ivy/Maven PySpark build coverage and pre-publication lock retention in `website/test/published-spark-ports.lock`.
- [ ] Local test execution was not performed in this read-only review pass; validation relies on source/test inspection and caller-supplied CI/test evidence.

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2996. Head 00c783e62cd039f4fa56a5a42e1ee04c46cc7c9c, integrated target f0c0a6e2e5e9c6a8bf1828e685f622e7b303b7c9, tree 564addbc7ffd94eda151d7a3650926e4f5cfeeaf, manifest a694da8afdeadd7caf25d7556dafc733a75112ff74f79b4539bba63c085ca48f.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 3, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. The maintainer authorized more review cycles. One additional precommit review on this exact candidate after stage 2; no automatic repeats, reset of earlier usage, or additional CI retries. Human-selected Gemini 4 Neon overrides default ranking. Only public code and review text. Do not infer publication approval. Retain earlier rounds separately.