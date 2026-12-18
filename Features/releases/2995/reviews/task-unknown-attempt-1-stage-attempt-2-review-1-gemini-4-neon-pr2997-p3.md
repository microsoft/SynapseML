---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 1
timestamp: "2026-12-18T20:14:23Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "71e255fdf3136364f1c6af1f3748f8fa235d1afb1d90a5e2d5cd947ffe3be71b"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-1-gemini-4-neon-pr2997-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified `website/versions.json` and `website/versioned_sidebars/version-1.2.1-sidebars.json` against `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `website/sidebars.js`, and existing files under `website/versioned_docs/version-1.2.1/`.
- [x] Compared all 17 `website/versioned_docs/version-1.2.1/Quick Examples/transformers/**` files against `website/versioned_docs/version-1.2.0/Quick Examples/transformers/**` and verified `website/src/theme/DocumentationTable/index.js`; confirmed the only diff is the Scala `sys.env("...")` fix in the five cognitive partials (`_Face.md`, `_FormRecognizer.md`, `_SpeechToText.md`, `_TextAnalytics.md`, `_Translator.md`) and all relative MDX partial imports resolve.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `environment.yml`, and `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md#python`.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/R Setup.md`, `Dotnet Setup.md`, `Quickstart - LightGBM in Dotnet.md`, and `Contributor Guide.md` against `project/CodegenPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`, `website/src/installArtifacts.js`, `website/test/rSetupDocs.test.js`, and relative target paths.
- [x] Verified `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`, `Autologging.md`, and `Install.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `website/test/guideExamples.test.js`; confirmed credential-free LightGBM persistence and in-memory `AnalyzeText` usage without saving credentials.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala` (lines 381-396), and `core/src/main/python/synapse/ml/core/init_spark.py` (lines 14-26, 108-223), identifying the missing Spark 4.x `publishM2` instruction.
- [ ] Local test execution not performed (read-only review mode; inspected source, docs, and test definitions only).

## Issues

### Issue 1: Local PySpark build instructions omit publishM2 required on Spark 4.x branches
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 10-12, 180-222
- **Description**: Step 1 expands this shared 1.2.1 guide to cover both `master` (Spark 3.5) and Spark 4.x branches (lines 10-12). However, `Run a local build from PySpark` (lines 180-222) instructs all developers to run `sbt installPipPackage` only. It states that Spark finds artifacts from `publishLocal` in the local Ivy repository. In `project/CodegenPlugin.scala` (lines 381-396), `installPipPackage` executes `publishLocal` (Ivy) and does not execute `publishM2`. On `spark4.1`, `core/src/main/python/synapse/ml/core/init_spark.py` (lines 14-26, 108-223) searches only `~/.m2/repository` and never reads `~/.ivy2/local`. The branch doc `docs/Reference/Developer Setup.md` (lines 186-228) already documents `sbt installPipPackage publishM2`, so the 1.2.1 copy omits the Spark 4.x requirement.
- **Risk**: Developers who follow the published 1.2.1 guide on a Spark 4.x checkout fail local PySpark verification. `init_spark()` raises `RuntimeError` when `~/.m2/repository` has no `synapseml_2.13` artifacts. When an older snapshot exists in `~/.m2/repository`, `_discover_aggregator_version()` silently loads that stale version instead of the new build.
- **Suggested Fix**: Update `Run a local build from PySpark` in `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` to list branch-specific commands, matching Step 1. Keep `sbt installPipPackage` (local Ivy repository via `publishLocal`) for `master` (Spark 3.5). Specify `sbt installPipPackage publishM2` in one sbt session (local Maven repository `~/.m2/repository`) for Spark 4.x branches so wheel and JVM versions match. Sync the shared 1.2.1 doc across primary and port PRs.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution on `4a8d079cd33fc4579f1ade336fd37d27e2c4b85b`

The versioned `Reference/Developer Setup.md` now distinguishes local
Ivy installation on Spark 3.5 from `sbt installPipPackage publishM2` on
Spark 4.x. The latter writes the Maven artifacts that `init_spark()` needs.
The shared snapshot matches the primary source. The new local-build
assertions in `website/test/installDocs.test.js` passed.
