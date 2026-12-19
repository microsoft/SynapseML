---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 6
timestamp: "2026-12-18T20:24:19Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "94595d02472c78ba6bd90840dc7f305c016d7b6a9a41e7343ea9017b7524adc4"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-6-gemini-4-neon-pr2997-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `website/versioned_docs/version-1.2.0/Reference/Developer Setup.md`, `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala`, and `core/src/main/python/synapse/ml/core/init_spark.py`; identified the missing Spark 4.x `publishM2` instruction in `Run a local build from PySpark`.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `docs/Reference/Docker Setup.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`, and `website/test/installDocs.test.js`; confirmed build arguments, `linux/amd64` flags, Py4J glob expansion, `/docs` working directory, and explicit Python wheel note match source.
- [x] Verified `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` against `docs/Use with MLFlow/Overview.md`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, and `website/test/guideExamples.test.js`; confirmed credential-free LightGBM persistence, in-memory `AnalyzeText` scoring, and valid Python setter resolution for `setLanguage("en")`.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/R Setup.md`, `Dotnet Setup.md`, and `Quickstart - LightGBM in Dotnet.md` against `docs/Reference/`, `build.sbt`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/CodegenConfig.scala`, `RCodegen.scala`, `website/test/rSetupDocs.test.js`, and `website/test/installDocs.test.js`; confirmed source-built R paths, package names, coordinates, historical .NET cautions, and relative links.
- [x] Verified the 5 updated cognitive quick examples (`_Face.md`, `_FormRecognizer.md`, `_SpeechToText.md`, `_TextAnalytics.md`, `_Translator.md`), the 15 unchanged `version-1.2.1` snapshots, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/docusaurus.config.js`, `website/src/theme/DocumentationTable/index.js`, and `website/test/documentationTable.test.js`; confirmed `sys.env("...")` typing fixes, archive version selection, and sidebar parity.

## Issues

### Issue 1: Published 1.2.1 Developer Setup omits Spark 4.x publishM2 requirement
- **Severity**: Medium
- **File**: `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md`
- **Line(s)**: 180-222
- **Description**: Step 1 (lines 10-14) expands this new 1.2.1 guide to cover both `master` (Spark 3.5) and Spark 4.x branches. However, "Run a local build from PySpark" (lines 180-222) lists only `sbt installPipPackage` and states that Spark loads artifacts from `publishLocal` in the local Ivy repository. On `spark4.1`, `project/CodegenPlugin.scala` (lines 381-384) runs `publishLocal` inside `installPipPackage`, not `publishM2`. Meanwhile, `core/src/main/python/synapse/ml/core/init_spark.py` (lines 14-24, 134-165, 183-220) reads local builds only from `~/.m2/repository`, and `docs/Reference/Developer Setup.md` (lines 186-229) already documents `sbt installPipPackage publishM2`.
- **Risk**: Developers on Spark 4.x branches follow the published 1.2.1 guide and run `sbt installPipPackage` without `publishM2`. Calling `init_spark()` then fails with `RuntimeError` because `~/.m2/repository` lacks the local `synapseml_2.13` artifacts.
- **Suggested Fix**: Update "Run a local build from PySpark" in the shared 1.2.1 Developer Setup guide to document both branch flows, matching Step 1. Keep `sbt installPipPackage` (local Ivy via `publishLocal`) for `master` (Spark 3.5). Add `sbt installPipPackage publishM2` (local Maven `~/.m2/repository` in the same sbt session) for Spark 4.x branches.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `4a8d079cd33fc4579f1ade336fd37d27e2c4b85b`

The versioned `Reference/Developer Setup.md` now distinguishes local
Ivy installation on Spark 3.5 from `sbt installPipPackage publishM2` on
Spark 4.x. The latter writes the Maven artifacts that `init_spark()` needs.
The shared snapshot matches the primary source. The new local-build
assertions in `website/test/installDocs.test.js` passed.
