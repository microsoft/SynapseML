---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 6
timestamp: "2026-12-17T09:55:25Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "73b9a57286a3c0a827efcb03a692dde7bc93cf57911d2544a0b453c22e0ca540"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-5-review-6-gemini-4-neon-ship-40-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified performance and scoping of `tools/docgen/docgen/website_markdown.py` and `tools/docgen/docgen/channels.py`: regex patterns (`_MARKDOWN`, `_HTML`, `_CONTAINERS`, `_QUOTES`, `_ATTRIBUTE`) avoid catastrophic backtracking, preserve code cells and code spans, strip rendered HTML styles only in markdown cells and `text/html` outputs, and match the required upstream exporter.
- [x] Verified CI performance, isolation, and observability in `pipeline.yaml`, `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: `FabricE2E` retains `condition: false`, isolates snapshots via `SYNAPSEML_FABRIC_SNAPSHOT_ID` validated by `ReleaseVersion.resolve`, and records `fabric_snapshot_id` in `run-metadata.txt`; `InternalCompat` builds a minimal `synapseml` packaging env via `tools/ci/get_python_version.sh` (`3.12.11` from `environment.yml`), enforces a single candidate wheel, and runs `check_oss_python` before `make_mlflow_models.py` and after `sbt testPythonAIFuncCommon`.
- [x] Verified documentation accuracy and link targets across `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Developer Setup.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `website/docusaurus.config.js`, and `website/src/pages/index.js`: relative links and `#databricks`/`#python` anchors resolve, local Docker commands match `tools/docker/demo/Dockerfile` (`SYNAPSEML_VERSION=1.2.0-spark4.0`) and `tools/docker/demo/init_notebook.py`, footer API references use `href` with `${version}` (`1.2.0`), `.NET` pages carry historical notices, and `website/src/pages/index.js` keeps `docs/next/Reference/Docker%20Setup` for this pre-bump sync.
- [x] Verified notebook and Quick Example accuracy and naming clarity against source code: `docs/Get Started/Set up Cognitive Services.ipynb` matches `core/src/main/python/synapse/ml/core/platform/Platform.py`; `Geospatial Services.ipynb` and `Quickstart - Flooding Risk.ipynb` match `CheckPointInPolygon.scala` retirement behavior, apply `FlattenBatch()` and ANSI-safe `get(..., 0)`, and correct reverse-geocoding column aliases to `Address` and `Country`; `Quickstart - Understand and Search Forms.ipynb` matches `FormOntologyLearner.scala`; `_Recommendation.md` matches `SAR.scala` (`"jaccard"`); cognitive Scala Quick Examples use `sys.env("...")`; `_ContentUnderstanding.md` removes the hardcoded snapshot version and targets existing `ContentUnderstanding.scala`; `Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb` declares an explicit `ArrayType(MapType(StringType(), StringType()))` UDF return type; `docs/Use with MLFlow/Overview.md` replaces non-breaking spaces with ASCII spaces.
- [x] Verified Spark 4.0 branch preservation and workflow pins across `build.sbt` (`sparkVersion = "4.0.1"`, `scalaVersion = "2.13.16"`), `environment.yml` (`python=3.12.11`), `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml` (consistent `github/codeql-action` v4.39.6 SHA pins), `tools/ci/tests/test_website_doctest.py`, and `website/test/{guideExamples,installDocs,notebookCode}.test.js` alongside the supplied local validation summary.