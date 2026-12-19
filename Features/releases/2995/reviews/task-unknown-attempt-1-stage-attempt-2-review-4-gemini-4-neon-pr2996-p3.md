---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-18T20:16:07Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "b149bfed739b1eb44ff367384702576abfbf460204d258b2d8f89fa10d748d96"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-4-gemini-4-neon-pr2996-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Compared `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` (lines 10-14, 180-190, 215-218) against `website/versioned_docs/version-1.2.0/Reference/Developer Setup.md`, `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala` (lines 354-368), and `core/src/main/python/synapse/ml/core/init_spark.py` (lines 15-28, 110-166, 183-222); found missing `publishM2` instructions for Spark 4.x branches.
- [x] Verified `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, and `website/test/guideExamples.test.js`; confirmed credential-free LightGBM persistence and valid `AnalyzeText` Python wrapper calls.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/R Setup.md` and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`, `project/CodegenPlugin.scala`, `tools/docker/demo/Dockerfile`, `tools/ci/get_python_version.sh`, `environment.yml`, `website/src/installArtifacts.js`, `website/test/rSetupDocs.test.js`, and `website/test/installDocs.test.js`; confirmed R package paths/names, Maven coordinates, Docker build arguments, and relative links/anchors.
- [x] Audited all 16 `website/versioned_docs/version-1.2.1/Quick Examples/transformers/` files, `Reference/{Contributor Guide,Dotnet Setup,Quickstart - LightGBM in Dotnet}.md`, `Use with MLFlow/{Autologging,Install}.md`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and `website/versions.json` against `website/versioned_docs/version-1.2.0/`, `docs/`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/TextTranslator.scala`, and `website/docusaurus.config.js`; confirmed only `sys.env(...)` Scala type fixes changed in the five cognitive transformer partials and all sidebar IDs and version entries match.

## Issues

### Issue 1: Local PySpark build instructions omit `publishM2` for Spark 4.x branches
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 180-190, 215-218
- **Description**: Lines 10-14 expand the 1.2.1 guide beyond 1.2.0 to cover both `master` (Spark 3.5) and Spark 4.x branches. However, "Run a local build from PySpark" (lines 180-190 and 215-218) lists only `sbt installPipPackage` and states that `init_spark()` reads artifacts from `publishLocal` in the local Ivy repository. In `project/CodegenPlugin.scala` (lines 354-368), `installPipPackage` runs only `publishLocal` and does not run `publishM2`. On Spark 4.0, `core/src/main/python/synapse/ml/core/init_spark.py` (lines 15-28, 110-166, and 183-222) resolves snapshot versions solely from `~/.m2/repository/com/microsoft/azure/` and ignores the local Ivy repository. The branch source guide `docs/Reference/Developer Setup.md` (lines 190 and 217-220) already requires `sbt installPipPackage publishM2`.
- **Risk**: Developers who follow the 1.2.1 Developer Setup guide on a Spark 4.x checkout fail to start local PySpark with `init_spark()`. When `~/.m2/repository` lacks matching JARs, `init_spark()` raises `RuntimeError`. When an older build remains in `~/.m2/repository/com/microsoft/azure/synapseml_2.13/`, `_discover_aggregator_version()` selects that stale artifact instead of the freshly built Ivy artifacts.
- **Suggested Fix**: Update "Run a local build from PySpark" in `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` (lines 180-190 and 215-218) to document both branch commands, matching the branch split in Step 1. Keep `sbt installPipPackage` with local Ivy resolution for `master` (Spark 3.5). Document `sbt installPipPackage publishM2` in a single `sbt` session for Spark 4.x branches so `init_spark()` resolves the matching aggregate POM and module JARs from `~/.m2/repository`. Mirror the shared wording in `docs/Reference/Developer Setup.md` when syncing release docs across branches.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `564addbc7ffd94eda151d7a3650926e4f5cfeeaf`

The versioned `Reference/Developer Setup.md` now distinguishes local
Ivy installation on Spark 3.5 from `sbt installPipPackage publishM2` on
Spark 4.x. The latter writes the Maven artifacts that `init_spark()` needs.
The shared snapshot matches the primary source. The new local-build
assertions in `website/test/installDocs.test.js` passed.
