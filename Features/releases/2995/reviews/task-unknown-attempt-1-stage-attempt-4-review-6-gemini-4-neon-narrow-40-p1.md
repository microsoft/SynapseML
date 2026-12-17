---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 6
timestamp: "2026-12-17T08:49:50Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "4469ce5d59328ed5214329d52f2340d0947b0e176fecd9dd633f3dac9e937af0"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-6-gemini-4-neon-narrow-40-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Audited CI snapshot isolation, observability, and naming in `pipeline.yaml`, `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` (`$(Build.BuildId)-$(System.JobAttempt)`) stays scoped to `FabricE2E`, `FabricE2E` retains the Spark 4.0 `condition: false` policy, `ReleaseVersion.resolve` validates `[1-9][0-9]*-[1-9][0-9]*` with a clear `IllegalArgumentException` while preserving `SYNAPSEML_RELEASE_TAG` precedence and PEP 440 `pythonizedVersion` compatibility, and `Collect Fabric E2E evidence` records `fabric_snapshot_id` (with `unavailable` fallback) in `run-metadata.txt` across all exit paths.
- [x] Audited website export performance and naming in `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/website_markdown.py`, and `tools/ci/tests/test_website_doctest.py`: `strip_html_styles` preserves the required upstream master exporter logic, uses disjoint character-class and deterministic container/backtick regex branches without catastrophic backtracking, and strips rendered `<style>` blocks and `style=` attributes from notebook markdown cells and HTML outputs while preserving code cells and non-style attributes.
- [x] Audited Docker, developer, platform secret, and historical `.NET` documentation accuracy against runtime sources (`docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `environment.yml`, `docs/Reference/Developer Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Get Started/Install SynapseML.md`, `docs/Get Started/Set up Cognitive Services.ipynb`, `core/src/main/python/synapse/ml/core/platform/Platform.py`, `README.md`, `docs/Overview.md`, and `website/src/pages/index.js`): local build commands, `ARG SYNAPSEML_VERSION=1.2.0-spark4.0` extraction, Py4J glob expansion, localhost-only Jupyter warnings, JDK 11/17 branch guidance, `find_secret` platform semantics, Binder links, and relative doc links match the Spark 4.0 checkout without premature version bumps.
- [x] Audited notebook and Quick Example documentation accuracy against JVM/Python implementations (`docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Analyze Celebrity Quotes.ipynb`, `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `docs/Use with MLFlow/Overview.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, and `docs/Quick Examples/transformers/cognitive/_*.md`): verified `FlattenBatch` + ANSI-safe `get(..., 0)` and `Address`/`Country` aliases against `Geocoders.scala` and `AzMapsSearchSchemas.scala`, retirement notices against `CheckPointInPolygon.scala`, `ArrayType(MapType(StringType(), StringType()))` chat-template schema against `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceCausalLMTransform.py`, `"jaccard"` against `SAR.scala`, estimator terminology against `FormOntologyLearner.scala`, Scala `sys.env(...)` typing, and `_ContentUnderstanding.md` `DocTable` defaults.
- [x] Audited workflow pins, website config, and validation suites in `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`, `website/docusaurus.config.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, and `website/test/published-spark-ports.lock`: all four `github/codeql-action/*` uses are pinned consistently to `v4.39.6`, footer API references use external `href` with `${version}`, test diagnostics identify exact files/cells/languages, and the supplied local validation evidence (60 Node 24 PR-preview tests and 114 pipeline/SBT checks on unchanged CI source) covers the reviewed surfaces without claiming live CI or publication clearance.