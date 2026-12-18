---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 1
timestamp: "2026-12-18T21:43:06Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "67f07f9a1b2ab68095b79c3dd006b86ac79151702e06dac45bc63399f832ca62"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-1-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified release coordinates and version updates (`1.2.1` shared docs/wheel and `1.2.1-spark4.0` JVM artifact) across `README.md`, `start`, `tools/docker/demo/Dockerfile`, `tools/docker/minimal/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/README.md`, `tools/helm/zeppelin/zeppelin-env.sh`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Reference/R Setup.md`, and `build.sbt` (`sparkVersion = "4.0.1"`, `scalaVersion = "2.13.16"`), with zero stale `1.2.0` references in Part 1/3 and consistent `--platform linux/amd64` and `127.0.0.1` Docker defaults.
- [x] Verified `core/src/test/python/synapsemltest/featurize/test_featurize.py` against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/Explode.scala`, and `core/src/main/python/synapse/ml/core/schema/Utils.py`: `setParams(outputCol=None)` sets `outputCol` explicitly to `None` (`isSet` is `True`, getter returns `None`) via `skip_none=False`, and `clear(loaded.outputCol)` restores the UID-derived default.
- [x] Verified `website/src/theme/DocumentationTable/index.js`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/test/documentationTable.test.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md`: Docusaurus `3.10.2` `useActiveVersion` resolves versioned API links safely, `website/test/published-spark-ports.lock` remains gated for pre-publication preview, and the new Developer Setup test validates both Spark 3.5 Ivy vs Spark 4.x `~/.m2/repository` instructions and branch-specific Fabric E2E guidance (`spark4.0` disabled vs `master`/`spark4.1`).
- [x] Verified security and API conformance fixes against Scala/Python sources: `docs/Deploy Models/Overview.md` and its `version-1.2.1` snapshot remove insecure SSH tunneling (`GatewayPorts yes`, `forwarding.keySas`) and warn against unverified host keys and credential links in Spark options; `docs/Use with MLFlow/Overview.md` removes hardcoded-key persistence and uses valid `AnalyzeText` setters (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala` and `TextAnalytics.scala`); `docs/Explore Algorithms/AI Services/Overview.ipynb` replaces retired `RecognizeText` with `ReadImage` (`analyzeResult.readResults`, `ComputerVision.scala`), and all linked AI Services, CyberML, and `FormOntologyLearner` classes exist in source.
- [x] Verified `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`: fitting a single multi-column `StringIndexer(..., handleInvalid="keep")` on `train` and transforming both `train` and `test` attaches consistent nominal `ml_attr` metadata consumed by `OneHotEncoder`, aligning with the supplied Spark 3.5.0, 4.0.1, and 4.1.1 validation evidence.
- [x] Inspected all 42 new `website/versioned_docs/version-1.2.1/` files in Part 1/3 (`Deploy Models/`, `Explore Algorithms/AI Services/`, `Anomaly Detection/`, `Causal Inference/`, `Classification/`, `Deep Learning/`, `Hyperparameter Tuning/`, `LightGBM/`, and `OpenAI/AIPrompt.md`) for version consistency, credential-free persistence (`AIPrompt.md`, `Content Understanding.md`, `Quickstart - Isolation Forests.md`), sample `createDataFrame` schemas/types, and introduced link/security regressions; no introduced defects found.

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2996. Head 00c783e62cd039f4fa56a5a42e1ee04c46cc7c9c, integrated target f0c0a6e2e5e9c6a8bf1828e685f622e7b303b7c9, tree dc51419e546ef6bfc4a0c5de1d2413d2365707d9, manifest 3b67323d474b7cadc59920e259a2b04f97ae02aa2f9213a93916ddad180dc02a.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary identified by the prior driver as gpt-6.3-astra; current delegated identity not independently exposed. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 4, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. The maintainer authorized more review cycles. One additional precommit review on this exact candidate after stage 3; no automatic repeats, reset of earlier usage, or additional CI retries. Human-selected Gemini 4 Neon overrides default ranking. Only public code and review text. Do not infer publication approval. Retain earlier rounds separately. The only incremental change is the Developer Setup test. Recheck the complete 162-path PR delta under one manifest. Retain all three earlier passes. No remote actions authorized in this pass.

## Driver outcome

All 18 Gemini 4 Neon reviews at xhigh were clean on `dc51419e546ef6bfc4a0c5de1d2413d2365707d9`. Each of the three parts received all six reviews. The audit verified 18 independent sessions, exact prompt inputs, and all report hashes. The 13 earlier reports with findings retain their resolutions. This precommit review does not replace CI or release approval.
