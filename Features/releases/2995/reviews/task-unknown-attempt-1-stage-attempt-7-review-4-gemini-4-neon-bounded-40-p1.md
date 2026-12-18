---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 4
timestamp: "2026-12-17T11:57:43Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "f0ef3826a42298f2de2e2bd2ca4101d6f47fc49ccf599902d151449595a0fec7"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-7-review-4-gemini-4-neon-bounded-40-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified UID-default code generation and Java round-trip data flow line by line across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`: `isUidDefault` guards non-empty `uid + "_"`, `pyInitFunc` calls `self._resetUid(java_obj.uid())` before `_set_uid_default`, `_transfer_params_from_java` refreshes recorded UID defaults, and `AIFoundryChatCompletion(uid)` forwards `uid` to `OpenAIChatCompletion(uid)` without altering hand-written subclass `__init__` inheritance.
- [x] Verified version resolution, Fabric snapshot isolation, and `InternalCompat` Python wheel gating line by line across `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `build.sbt`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` enforces `[1-9][0-9]*-[1-9][0-9]*` (rejecting empty, leading-zero, and trailing-newline inputs), `FabricE2E` retains `condition: false` on the Spark 4.0 port, `Install OSS wheel for Internal Python` resolves `python_version` via `tools/ci/get_python_version.sh` and checks for exactly one wheel file, and `check_oss_python` PEP 440 normalization aligns with `BuildUtils.pythonizedVersion` before and after `sbt testPythonAIFuncCommon`.
- [x] Verified HTML style stripping regexes, nbformat v4 cell/output handling, and code-preservation tests across `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`: `_HTML` and `_MARKDOWN` preserve comments, fenced/indented/inline code, quoted attributes, code cells, streams, and `text/plain` outputs using disjoint attribute alternatives without catastrophic backtracking.
- [x] Verified website configuration, landing page links, and test contracts across `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/src/installArtifacts.js`, `website/versions.json`, `website/test/published-spark-ports.lock`, `website/test/guideExamples.test.js`, and `website/test/installDocs.test.js`: footer API references use external `href` for `1.2.0`, the Docker tab intentionally targets `docs/next/Reference/Docker%20Setup` before the 1.2.1 bump, published versions and lock remain unchanged, and all referenced files exist.
- [x] Verified notebook code, Spark 4.0 API types/indexing, relative links, documentation updates, and workflow pins across `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb` (`ArrayType(MapType(StringType(), StringType()))` matching `HuggingFaceCausalLM._predict_single_chat`), `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb` and `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb` (0-based ANSI-safe `get(..., 0)` after `FlattenBatch`), `docs/Explore Algorithms/AI Services/Quickstart - Analyze Celebrity Quotes.ipynb` (1-based `try_element_at(..., 1)`), `docs/Quick Examples/estimators/core/_Recommendation.md` (`jaccard` matching `SAR.scala`), `docs/Quick Examples/transformers/cognitive/*.md` (`sys.env(...)` returning `String`), `README.md`, `docs/Overview.md`, `docs/Get Started/`, `docs/Reference/`, `docs/Use with MLFlow/Overview.md`, `tools/docker/demo/README.md`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml` (consistent `v4.39.6` SHA across all four `codeql-action` references).