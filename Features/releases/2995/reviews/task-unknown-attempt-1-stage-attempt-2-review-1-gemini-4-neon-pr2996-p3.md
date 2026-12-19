---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 1
timestamp: "2026-12-18T20:12:14Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "14095f84511e79074e3be8b2014f145937037cfa99af0dcbbcf0834d2dcd87f3"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-1-gemini-4-neon-pr2996-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Compared all 28 files in Part 3/3 under `website/versioned_docs/version-1.2.1/`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and `website/versions.json` against `website/versioned_docs/version-1.2.0/` and `docs/` to isolate introduced 1.2.1 changes from pre-existing content.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala` (lines 381-395), and `core/src/main/python/synapse/ml/core/init_spark.py` (lines 14-25, 134-160, 180-217), confirming the Spark 4.x `publishM2` omission.
- [x] Verified `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` credential-free in-memory `AnalyzeText` example against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `core/src/main/python/synapse/ml/core/schema/Utils.py`.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` commands, build args, loopback port bindings, and `#python` link against `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `environment.yml`, and `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/R Setup.md` source-only R policy, 1.2.1 port coordinates, and `sbt packageR` output paths against `build.sbt`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/CodegenConfig.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Dotnet Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Quickstart - LightGBM in Dotnet.md`, `Quick Examples/transformers/cognitive/_{Face,FormRecognizer,SpeechToText,TextAnalytics,Translator}.md` Scala `sys.env(...)` fixes, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and `website/versions.json` against `website/docusaurus.config.js`, `website/src/installArtifacts.js`, and `website/test/`.

## Issues

### Issue 1: PySpark local-build instructions omit publishM2 for Spark 4.x branches
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 10-14, 185-221
- **Description**: Step 1 (lines 10-14) expands the 1.2.1 Developer Setup guide to cover `master` (Spark 3.5) and Spark 4.x branches. However, "Run a local build from PySpark" (lines 185-221) instructs all contributors to run only `sbt installPipPackage`. It also states that Spark loads `publishLocal` artifacts from the local Ivy repository. In `project/CodegenPlugin.scala` (lines 381-395), `installPipPackage` runs `publishLocal` and does not run `publishM2`. On `spark4.0`, `core/src/main/python/synapse/ml/core/init_spark.py` (lines 14-25, 134-160, 180-217) treats every hyphenated version as a snapshot and reads the aggregate POM and module JARs only from `~/.m2/repository`. The branch document `docs/Reference/Developer Setup.md` (lines 189-227) already requires `sbt installPipPackage publishM2`, whereas this 1.2.1 snapshot omits it.
- **Risk**: Contributors who follow the 1.2.1 guide on a Spark 4.x checkout hit a `RuntimeError` from `init_spark()` when `~/.m2/repository` has no `synapseml_2.13` artifacts. When `~/.m2/repository` contains an older build, `_discover_aggregator_version()` falls back to the last sorted directory and loads stale JARs instead of the new build.
- **Suggested Fix**: Mirror Step 1's branch split in "Run a local build from PySpark". Instruct contributors on `master` (Spark 3.5) to run `sbt installPipPackage` for local Ivy artifacts. Instruct contributors on Spark 4.x branches to run `sbt installPipPackage publishM2` in one sbt session so the Python wheel and local Maven (`~/.m2/repository`) artifacts share the same version.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution on `564addbc7ffd94eda151d7a3650926e4f5cfeeaf`

The versioned `Reference/Developer Setup.md` now distinguishes local
Ivy installation on Spark 3.5 from `sbt installPipPackage publishM2` on
Spark 4.x. The latter writes the Maven artifacts that `init_spark()` needs.
The shared snapshot matches the primary source. The new local-build
assertions in `website/test/installDocs.test.js` passed.
