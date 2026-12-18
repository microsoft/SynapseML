---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 2
timestamp: "2026-12-18T20:14:50Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "f788fa477c46bbcf34a77262e6282d2daac0889c1337be7ac9638930242bbad9"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-2-gemini-4-neon-pr2997-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `website/versioned_docs/version-1.2.0/Reference/Developer Setup.md`, `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala`, `core/src/main/python/synapse/ml/core/init_spark.py`, and `website/test/` (confirmed no website test covers `Developer Setup.md`).
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `docs/Reference/Docker Setup.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `environment.yml`, and the `#python` anchor in `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`.
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/R Setup.md` against `docs/Reference/R Setup.md`, `website/src/installArtifacts.js`, `project/CodegenPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/CodegenConfig.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`, and `website/test/rSetupDocs.test.js`.
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/Dotnet Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Quickstart - LightGBM in Dotnet.md`, and `website/versioned_docs/version-1.2.1/Reference/Contributor Guide.md` against `docs/Reference/`, `website/docusaurus.config.js` redirects, and relative link targets.
- [x] Inspected `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`, `Autologging.md`, and `Install.md` against `docs/Use with MLFlow/`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`.
- [x] Inspected all 17 Part 3/3 files under `website/versioned_docs/version-1.2.1/Quick Examples/transformers/` against `docs/Quick Examples/transformers/` and `website/versioned_docs/version-1.2.0/Quick Examples/transformers/`, confirming `sys.env(...)` fixes, valid MDX partial imports, and no introduced version or retired-API regressions.
- [x] Inspected `website/versions.json` and `website/versioned_sidebars/version-1.2.1-sidebars.json` against `website/sidebars.js`, `website/versioned_sidebars/version-1.2.0-sidebars.json`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/test/installDocs.test.js`, and `website/test/guideExamples.test.js`.

## Issues

### Issue 1: Shared 1.2.1 Developer Setup omits the Spark 4.x local PySpark publishM2 workflow
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 10-14, 177-218, 239-241
- **Description**: Lines 10-14 convert this shared 1.2.1 page into a multi-branch setup guide for `master` (Spark 3.5) and Spark 4.x branches. However, "Run a local build from PySpark" (lines 177-218) documents only the `master` workflow (`sbt installPipPackage` and `publishLocal` in the local Ivy repository). In `project/CodegenPlugin.scala` (lines 354-368), `installPipPackage` runs `publishLocal` and does not run `publishM2`. On `spark4.1`, `core/src/main/python/synapse/ml/core/init_spark.py` (lines 18-26, 105-154, and 167-205) resolves local snapshot and port artifacts only from `~/.m2/repository`. This leaves the shared 1.2.1 page inconsistent with `docs/Reference/Developer Setup.md` (lines 182-227) and with the multi-branch pattern used in Step 1, `Reference/Docker Setup.md`, and `Reference/R Setup.md`.
- **Risk**: Spark 4.x developers who follow Step 1 and "Run a local build from PySpark" publish artifacts only to the local Ivy repository. When they call `init_spark()`, local PySpark fails with a `RuntimeError` on a clean `~/.m2/repository` or silently loads stale SynapseML artifacts from an earlier `publishM2` run.
- **Suggested Fix**: Make "Run a local build from PySpark" branch-aware in the shared 1.2.1 document so `master` and Spark 4.x branches stay identical and accurate. Keep `sbt installPipPackage` and local Ivy resolution for `master` (Spark 3.5). Add `sbt installPipPackage publishM2` (in one sbt session) and `~/.m2/repository` resolution for Spark 4.x branches, matching `docs/Reference/Developer Setup.md` (lines 182-227). Add `publishM2` under "Environment + Publishing Commands" next to `publishLocal`.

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
