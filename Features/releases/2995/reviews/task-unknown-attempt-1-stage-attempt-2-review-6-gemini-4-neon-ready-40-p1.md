---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 6
timestamp: "2026-12-17T06:01:03Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "db873e91e1612ce719c82350c03afd837b1fdf2642c7940ed20e8a76034f1b6a"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-6-gemini-4-neon-ready-40-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` for regex performance, edge-case safety, and naming clarity; confirmed module-level compiled patterns use disjoint tag/attribute branches and pre-export stripping targets only markdown cells and `text/html` outputs so code cells (`linestyle=...`, `<style>` literals) remain intact across `docs/`.
- [x] Audited `pipeline.yaml`, `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py` for CI isolation, error clarity, and observability; confirmed `SYNAPSEML_FABRIC_SNAPSHOT_ID` stays scoped to `FabricE2E`, Spark 4.0 keeps `condition: false`, invalid/macro IDs fail fast with actionable messages, and `Collect Fabric E2E evidence` always appends `fabric_snapshot_id` to `run-metadata.txt`.
- [x] Verified `.github/workflows/codeql.yml` and `.github/workflows/scorecards.yml` pin all four `github/codeql-action/*` steps consistently to `819595899d1cfe1cc8699600736abce75d59edb3` (`v4.39.6`).
- [x] Verified documentation accuracy, cross-links, and code examples against backing sources: `docs/Reference/Docker Setup.md` and `tools/docker/demo/README.md` against `tools/docker/demo/Dockerfile` and `tools/docker/demo/init_notebook.py`; `docs/Get Started/Set up Cognitive Services.ipynb` against `core/src/main/python/synapse/ml/core/platform/Platform.py`; `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb` and `Quickstart - Flooding Risk.ipynb` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/{Geocoders,AzMapsSearchSchemas,CheckPointInPolygon}.scala`; `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb` against `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceCausalLMTransform.py`; and `docs/Quick Examples/estimators/core/_Recommendation.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`.
- [x] Verified website and reference updates in `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/{Developer Setup,Dotnet Setup,Quickstart - LightGBM in Dotnet}.md`, `docs/Use with MLFlow/Overview.md`, `docs/Quick Examples/transformers/cognitive/_*.md`, `docs/Explore Algorithms/{AI Services/Overview,AI Services/Quickstart - Analyze Celebrity Quotes,OpenAI/Quickstart - Understand and Search Forms,Other Algorithms/Quickstart - Anomalous Access Detection,Regression/Quickstart - Data Cleaning}.ipynb`, `website/docusaurus.config.js`, `website/src/pages/index.js`, and `website/test/{guideExamples,installDocs,notebookCode}.test.js`; confirmed current published `1.2.0` references are preserved without bumping versions.
- [x] Reviewed supplied local validation evidence without executing commands: 59 Node 24 PR-preview tests passed with no skips, and 114 pipeline/SBT checks passed on unchanged CI source.