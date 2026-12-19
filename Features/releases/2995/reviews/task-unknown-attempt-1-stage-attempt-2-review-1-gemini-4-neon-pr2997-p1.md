---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 1
timestamp: "2026-12-18T19:53:45Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "058e3952b8ee91960f896aa956929828d3172e25af886a97acaf2f2644d1af3c"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-1-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified `1.2.1` version bumps, shared `synapseml==1.2.1` wheel pins, and preserved Spark 4.1 / Scala 2.13 port coordinates (`1.2.1-spark4.1`, `synapseml_2.13`) across `README.md`, `start`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/minimal/Dockerfile`, `docs/Get Started/Install SynapseML.md`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, and `tools/helm/zeppelin/zeppelin-env.sh`.
- [x] Verified Binder guidance in `README.md` against `postBuild`, `start`, `tools/docker/demo/init_notebook.py`, and `website/test/installDocs.test.js`: all three runtime tags (`v1.2.1`, `v1.2.1-spark4.0`, `v1.2.1-spark4.1`) are linked and fresh-session `%pip install synapseml==1.2.1`, kernel restart, and `LightGBMRegressor` import verification are documented and tested.
- [x] Verified archive API link selection in `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js`: `useActiveVersion()?.name` from `@docusaurus/plugin-content-docs/client` (resolved at `3.10.2` in `website/package-lock.json`) scopes archived docs to their release version, maps `"current"` and unversioned pages to `siteConfig.customFields.version`, and preserves explicit `docsVersion` overrides.
- [x] Verified training-only category mapping in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `Featurize.scala`: a single `StringIndexer(..., handleInvalid="keep").fit(train)` transforms both `train` and `test` before dropping raw strings, preventing train/test index mismatch and leakage.
- [x] Verified retired API and insecure forwarding removals in `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Quick Examples/transformers/cognitive/_ComputerVision.md`, `docs/Deploy Models/Overview.md`, and their `website/versioned_docs/version-1.2.1/` exports against `ComputerVision.scala`, `PortForwarding.scala`, and `website/test/guideExamples.test.js`: `RecognizeText` is replaced with `ReadImage` (`analyzeResult.readResults`), and SSH forwarding / `forwarding.keySas` instructions are replaced with a host-key and credential-exposure warning.
- [x] Verified the credential-free persistence guidance and in-memory `AnalyzeText` example in `docs/Use with MLFlow/Overview.md` and `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` against `AnalyzeText.scala`, `TextAnalytics.scala`, `Wrappable.scala`, and `website/test/guideExamples.test.js`: authenticated stages are not saved or logged, `COGNITIVE_API_KEY` is read from `os.environ`, and Python `setLanguage("en")` dispatches cleanly to Scala's `setLanguage(v: String)` overload.
- [x] Verified Docker `linux/amd64` / ARM64 emulation updates (`docs/Reference/Docker Setup.md`), historical `.NET` notices (`docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`), source-built R coordinates (`docs/Reference/R Setup.md`), ONNX `1.17.3` alignment (`docs/Explore Algorithms/Deep Learning/ONNX.md` vs `project/OnnxRuntimeDependency.scala`), and absence of stale `1.2.0`/`1.1.3`/`RecognizeText`/`forwarding.`/`GatewayPorts`/`mmlspark.azureedge.net` references across Part 1/3 files; no commands or tests were executed in this read-only review.

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2997. Head 771b4ce512fc55876b648007d2a0396fd19a6605, integrated target 5cda98c3a75cca583fff67be13ec3f5c8636c4db, tree 8c6b95a679b6ccb42dbe3a8d3f839850f129057a, manifest 43838edad0a183ff7bb0408d142b76508673ea944ec6f329730a9bb3eb8d2d51.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 2, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon overrides default model ranking. Includes targeted documentation fixes and source-bound tests. Six assignments per part; all required. Earlier rounds are archived.