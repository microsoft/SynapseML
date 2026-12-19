---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-18T20:17:01Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "95929d1636cebf860e177a61eff4d3d0b55ce5ec299bd2b684360a96f69027d9"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-3-gemini-4-neon-pr2996-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited all 28 Part 3/3 files against `website/versioned_docs/version-1.2.0/`, `website/sidebars.js`, and `website/docusaurus.config.js` to isolate newly introduced 1.2.1 changes and verify all sidebar IDs and redirect targets resolve to existing documents.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala`, and `core/src/main/python/synapse/ml/core/init_spark.py`, confirming a concrete Spark 4.x local-build failure mode (`publishLocal` vs `publishM2`).
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `environment.yml`, and `website/test/installDocs.test.js` (`--platform linux/amd64`, `--pull=never`, `py4j-*.zip` shell expansion, and `SYNAPSEML_VERSION` propagation).
- [x] Verified `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` (`AnalyzeText` `SentimentAnalysis` in-memory scoring and credential-free LightGBM persistence example) against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `website/test/guideExamples.test.js`.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/R Setup.md`, `Dotnet Setup.md`, `Quickstart - LightGBM in Dotnet.md`, `Quick Examples/transformers/cognitive/_*.md`, `website/versions.json`, and `website/versioned_sidebars/version-1.2.1-sidebars.json` against `project/CodegenPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/CodegenConfig.scala`, `website/src/installArtifacts.js`, and `website/test/rSetupDocs.test.js` (confirmed fail-fast `sys.env(...)` calls, R `DESCRIPTION` path and package names, historical `.NET` stubs, and absence of retired `RecognizeText` references).

## Issues

### Issue 1: Versioned Developer Setup omits `publishM2` for Spark 4.x local PySpark builds
- **Severity**: Medium
- **File**: `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md`
- **Line(s)**: `10-14, 180-222`
- **Description**: Step 1 expands this shared guide to cover both `master` (Spark 3.5) and Spark 4.x branches. However, "Run a local build from PySpark" instructs developers to run only `sbt installPipPackage` and states that `init_spark()` finds artifacts from `publishLocal` in the local Ivy repository. In `project/CodegenPlugin.scala` (lines 381-395), `installPipPackage` runs `publishLocal` (`~/.ivy2/local`) and does not run `publishM2` (`~/.m2/repository`). On Spark 4.x (`core/src/main/python/synapse/ml/core/init_spark.py`, lines 14-24, 108-162, 179-221), `_is_snapshot_version` returns true for any version containing `-`, and `init_spark()` discovers local aggregate POMs and JARs only under `~/.m2/repository/com/microsoft/azure`. By contrast, `docs/Reference/Developer Setup.md` (lines 182-222) on this branch documents `sbt installPipPackage publishM2`.
- **Risk**: On a clean Spark 4.x checkout, following the 1.2.1 Developer Setup guide causes `init_spark()` to fail with `RuntimeError` because no artifacts exist in `~/.m2/repository`. If `~/.m2/repository/com/microsoft/azure/synapseml_2.13` contains an earlier snapshot, `_discover_aggregator_version()` falls back to `versions[-1]` and silently loads stale JVM JARs against the new Python wheel.
- **Suggested Fix**: Update "Run a local build from PySpark" in `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` (and keep the shared source guide aligned) to list branch-specific commands as Step 1 does. Keep `sbt installPipPackage` (`publishLocal` to the local Ivy repository) for `master` (Spark 3.5). Document `sbt installPipPackage publishM2` in one `sbt` session for Spark 4.x branches, and explain that Spark 4.x `init_spark()` resolves local snapshots from `~/.m2/repository`.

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
