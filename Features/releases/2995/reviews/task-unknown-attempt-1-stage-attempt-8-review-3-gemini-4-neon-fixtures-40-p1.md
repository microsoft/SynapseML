---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 3
timestamp: "2026-12-17T12:55:28Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "678ee8dc64894d990a53219c759a3e5b4bae2f366396729d61e03f9c198d8e21"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-3-gemini-4-neon-fixtures-40-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`: verified `isUidDefault` / `pyStaticDefault` strip codegen UIDs from `.py` and `.pyi` signatures, `pyInitFunc` resets Python UID to `java_obj.uid()` before `_set_uid_default`, `_transfer_params_from_java` refreshes UID defaults across load and `_from_java` round-trips, custom init overrides (`OpenAIPromptPythonOverrides`, `AIPromptPython`, `ContentUnderstandingPython`) remain compatible, and `AIFoundryChatCompletion` forwards `uid` to `OpenAIChatCompletion(uid)`.
- [x] Inspected `project/ReleaseVersion.scala`, `build.sbt`, `sonatype.sbt`, `project/build.scala`, `templates/publish.yml`, and `scripts/release/test_release_version.py`: verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` enforces full-string `[1-9][0-9]*-[1-9][0-9]*` validation (rejecting empty, zero, leading-zero, newline, path-traversal, and unexpanded macro inputs), yields to `SYNAPSEML_RELEASE_TAG`, preserves `-SNAPSHOT` overwrite semantics in `mayOverwrite`, and produces valid PEP 440 local versions via `BuildUtils.pythonizedVersion`.
- [x] Inspected `pipeline.yaml`, `project/CondaPlugin.scala`, `project/CodegenPlugin.scala`, `tools/ci/get_python_version.sh`, `environment.yml`, and `tools/ci/tests/test_pipeline_yaml.py`: verified `FabricE2E` retains `condition: false` on `spark4.0` while scoping `SYNAPSEML_FABRIC_SNAPSHOT_ID` to the job and logging `${SYNAPSEML_FABRIC_SNAPSHOT_ID:-unavailable}` safely under `set -euo pipefail`; verified `InternalCompat` Python lane fails fast on empty `OSS_VERSION`, builds the wheel with a minimal `synapseml` builder environment pinned to `ThisBuild / version := "$OSS_VERSION"`, enforces a single regular wheel via `shopt -s nullglob`, installs offline with `--no-index --no-deps --force-reinstall`, and verifies both PEP 440 version equality and byte-exact `Utils.py` content before and after `sbt testPythonAIFuncCommon` using synthetic test fixtures.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, and `docs/**/*.ipynb`: verified exact upstream master exporter integration (`d82160b56577fa20fc662099a101d08c324f10b0`), linear-time regex patterns without catastrophic backtracking, scoped stripping to Markdown cells and `text/html` outputs before `MarkdownExporter` (preserving code cells such as `linestyle=` and `<style>` string literals), and absence of `raw` cells, `text/markdown` outputs, or embedded CRLF in `docs/**/*.ipynb` sources.
- [x] Inspected `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`, `README.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `docs/Get Started/Set up Cognitive Services.ipynb`, `docs/Quick Examples/transformers/cognitive/_*.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Use with MLFlow/Overview.md`, `docs/Overview.md`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/guideExamples.test.js`, and `website/test/installDocs.test.js`: verified consistent `v4.39.6` SHA pins, preserved `1.2.0` / `1.2.0-spark4.0` runtime references without premature version bumps, ANSI-safe `pyspark.sql.functions.get(..., 0)` with `FlattenBatch()`, explicit UDF `returnType`, strict `sys.env(...)` typing in Scala quick examples, localhost-bound Docker Jupyter instructions with Py4J glob expansion, and external `${version}` footer API links.