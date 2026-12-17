---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 3
timestamp: "2026-12-17T09:07:02Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "30018435b45ceab444ac7af50505234a62395f91d9e1ee190af1557ab446e71f"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-3-gemini-4-neon-narrow-41-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified Fabric snapshot isolation and failure modes across `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `templates/publish.yml`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricOperations.scala`, `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` stays scoped to `FabricE2E`, rejects malformed or unexpanded values via anchored `[1-9][0-9]*-[1-9][0-9]*` validation, yields valid PEP 440 local versions and overwritable `-SNAPSHOT` Maven paths for task retries, defers to `SYNAPSEML_RELEASE_TAG`, and logs safely with `${SYNAPSEML_FABRIC_SNAPSHOT_ID:-unavailable}` under `set -euo pipefail`.
- [x] Verified pre-export HTML style stripping and concurrency safety in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/core.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js` against real notebooks in `docs/` (including `docs/Explore Algorithms/Responsible AI/Quickstart - Snow Leopard Detection.ipynb`): compiled regexes are stateless and backtracking-safe, code cells are bypassed before `MarkdownExporter`, and `notebookCode.test.js` validates code preservation across all notebooks using Node 24's `fs.globSync`.
- [x] Verified runtime edge cases in updated notebooks and guides against JVM/Python implementations: `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb` and `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb` match `Geocoders.scala` and `AzureMapsSuite.scala` with `FlattenBatch()` and ANSI-safe `get(..., 0)` while removing retired `CheckPointInPolygon` calls; `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb` types `@udf` to `ArrayType(MapType(StringType(), StringType()))` for `HuggingFaceCausalLMTransform.py`; `docs/Get Started/Set up Cognitive Services.ipynb` matches `core/src/main/python/synapse/ml/core/platform/Platform.py` across Fabric, Databricks, and Synapse; `docs/Quick Examples/estimators/core/_Recommendation.md` matches `SAR.scala`'s `"jaccard"` branch; and `docs/Quick Examples/transformers/cognitive/*.md` uses `sys.env("...")` for Scala `String` typing without altering `website/doctest.py` Python blocks.
- [x] Verified Docker, Binder, historical .NET, Developer Setup, Overview, MLflow, workflow pin, and website config/test changes across `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Reference/Developer Setup.md`, `docs/Overview.md`, `docs/Use with MLFlow/Overview.md`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/src/installArtifacts.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `scripts/bump-version.py`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`: all relative links and anchors resolve, local Docker commands match the Spark 4.1 checkout and bind ports to `127.0.0.1`, action pins align on `v4.39.6`, and versioned references stay compatible with pre-bump sync scope and `bump-version.py` without modifying `website/test/published-spark-ports.lock`.
- [x] Reviewed supplied local validation evidence (60 Node 24 PR-preview tests passed with real converted notebooks and no skips; 114 pipeline/SBT checks passed on unchanged CI source; no live release or publisher tests; no commands executed during this read-only review).