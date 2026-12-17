---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 3
timestamp: "2026-12-17T08:50:49Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "7a0f11998e8dfb58ca06074e40fe9bd55229cb9eeb3292599e9878ecb12a0456"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-3-gemini-4-neon-narrow-40-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Audited `project/ReleaseVersion.scala`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `pipeline.yaml`, `templates/sbt_cache.yml`, `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/core/env/PackageUtils.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` fails closed on blank, malformed, leading-zero, or unexpanded pipeline tokens (`[1-9][0-9]*-[1-9][0-9]*`), yields to `SYNAPSEML_RELEASE_TAG`, maps to valid PEP 440 local versions via `BuildUtils.pythonizedVersion`, permits snapshot overwrite in `ReleaseVersion.mayOverwrite`, avoids stale `target/` or `~/.m2/repository` cache reuse, keeps `FabricE2E` disabled (`condition: false`) on `spark4.0`, and writes `fabric_snapshot_id=${SYNAPSEML_FABRIC_SNAPSHOT_ID:-unavailable}` safely under `set -euo pipefail`.
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/core.py`, `.github/workflows/website-deploy.yml`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`: `strip_html_styles` runs before `MarkdownExporter` with linear-time non-backtracking regex patterns and immutable module state (safe under `ParallelChannel` multiprocessing), preserves `<style>` inside fenced code blocks such as `docs/Explore Algorithms/AI Services/Quickstart - Snow Leopard Detection.ipynb`, and `website-deploy.yml` executes Python docgen before Node 24 `npm test`.
- [x] Audited `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Analyze Celebrity Quotes.ipynb`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/Geocoders.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/CheckPointInPolygon.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/MiniBatchTransformer.scala`: `FlattenBatch` aligns batched output rows (including null batch outputs), Spark `get(..., 0)` and `try_element_at(..., 1)` avoid Spark 4.0 ANSI-mode `SparkArrayIndexOutOfBoundsException` on empty result arrays, and retirement notices match `CheckPointInPolygon`'s `UnsupportedOperationException`.
- [x] Audited `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb` against `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceCausalLMTransform.py`: `@udf(returnType=ArrayType(MapType(StringType(), StringType())))` prevents PySpark from coercing chat message lists to `StringType`, satisfying `_predict_single_chat`'s `isinstance(prompt, list)` branch.
- [x] Audited `docs/Quick Examples/estimators/core/_Recommendation.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`, `docs/Quick Examples/transformers/cognitive/_*.md` (38 `sys.env(...)` calls across 7 files), `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, and `docs/Use with MLFlow/Overview.md`: fixing `"jacccard"` to `"jaccard"` eliminates silent fallback to co-occurrence, replacing `sys.env.getOrElse(..., None)` with `sys.env(...)` fixes Scala `Any`-vs-`String` type errors and fails fast when credentials are absent, and replacing U+00A0 spaces fixes Python syntax errors.
- [x] Audited `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `environment.yml`, `docs/Get Started/Set up Cognitive Services.ipynb`, `core/src/main/python/synapse/ml/core/platform/Platform.py`, `website/src/pages/index.js`, `website/docusaurus.config.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `README.md`, `docs/Overview.md`, `docs/Reference/Dotnet Setup.md`, and `docs/Reference/Quickstart - LightGBM in Dotnet.md`: `sed` extracts `1.2.0-spark4.0` uniquely, `get_python_version.sh` extracts `3.12.11`, container launch expands `py4j-*.zip` safely with `--pull=never` and `127.0.0.1` port binding, secret instructions match `find_secret` per platform, relative doc links resolve to existing files, and version pins (`1.2.0`, `1.2.0-spark4.0`, `docs/next/Reference/Docker%20Setup`) remain within pre-bump sync scope.
- [x] Audited `.github/workflows/codeql.yml` and `.github/workflows/scorecards.yml`, and reviewed supplied local validation evidence (60 Node 24 PR-preview tests passed with real converted notebooks and no skips; 114 pipeline/SBT checks passed on unchanged CI source; no live release or publisher tests; no tests executed during this read-only review): all four `github/codeql-action/*` steps align on commit `819595899d1cfe1cc8699600736abce75d59edb3` (`v4.39.6`), avoiding cross-step CLI/database version drift.