---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 4
timestamp: "2026-12-17T12:54:01Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "0344aa3338e0541b7dd6e277815937e4c229303993804a51c887e4d2204992ca"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-4-gemini-4-neon-fixtures-40-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified UID-derived default detection, `_resetUid(java_obj.uid())` ordering, `.pyi` stub defaults, and `_transfer_params_from_java` refresh across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, `ThisBuild / version` override behavior, `InternalCompat` wheel build/install, PEP 440 `check_oss_python` verification, and synthetic version fixtures across `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `build.sbt`, and `project/build.scala`.
- [x] Verified upstream docgen exporter preservation (`tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`), website config/tests (`website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`), and workflow SHA pins (`.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`).
- [x] Verified Spark 4.0 ANSI-safe expressions, schemas, and API links across all 9 modified notebooks under `docs/Explore Algorithms/`, `docs/Use with MLFlow/Overview.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, and all 39 Scala class imports plus SAR `"jaccard"` in `docs/Quick Examples/` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/` and `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`.
- [x] Cross-checked the new PySpark local-build guide in `docs/Reference/Developer Setup.md` (lines 176-217) against `project/CodegenPlugin.scala` (lines 381-396) and `core/src/main/python/synapse/ml/core/init_spark.py` (lines 19-27, 106-154, 168-209), identifying a Spark 4.0 branch-integration defect.

## Issues

### Issue 1: Local PySpark setup commands fail on Spark 4.0 because init_spark reads Maven local, not Ivy local
- **Severity**: Medium
- **File**: `docs/Reference/Developer Setup.md`
- **Line(s)**: 176-217
- **Description**: The added "Run a local build from PySpark" section instructs developers to run `sbt installPipPackage` and states that `init_spark()` reads `publishLocal` artifacts from the local Ivy repository. In `project/CodegenPlugin.scala` (lines 381-396), `installPipPackage` runs `publishLocal` (local Ivy) and does not run `publishM2` (local Maven). On this Spark 4.0 branch, `core/src/main/python/synapse/ml/core/init_spark.py` (lines 19-27, 106-154, and 168-209) searches only `~/.m2/repository/com/microsoft/azure` for snapshot builds and ignores `~/.ivy2/local`.
- **Risk**: Developers who follow this guide on a clean Spark 4.0 checkout hit `RuntimeError: Could not locate locally published SynapseML jars` in `init_spark()` before Spark starts. On a checkout with an older `~/.m2/repository` publish, `_discover_aggregator_version()` falls back to `versions[-1]` (line 153) and loads stale JVM artifacts instead of the new build.
- **Suggested Fix**: Change the command on line 184 from `sbt installPipPackage` to `sbt installPipPackage publishM2` so one sbt session builds the wheel and publishes matching JVM artifacts to `~/.m2/repository` with one `sbt-dynver` version. Update lines 212-214 to reference `publishM2` and the local Maven repository (`~/.m2/repository`) instead of `publishLocal` and the local Ivy repository.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Driver resolution for issue 1

Fixed in `docs/Reference/Developer Setup.md` on tree `a55113590eece6fb2b41ca13868f22f932d287b2`.
The Spark 4.x helper searches the Maven cache for a local snapshot.
The instructions now run `sbt installPipPackage publishM2` in one session to keep the versions consistent.
The guide names the Maven cache instead of the Ivy cache.
The rendered guide contains the new command. All 61 website tests passed without skips.
The same correction applies to the Spark 4.1 and 4.3 syncs.