---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 6
timestamp: "2026-12-18T20:19:40Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "0630377e14e3f3482a43b562aa0f55ea0ae545901fbaec987278b5b169220ebf"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-6-gemini-4-neon-pr2996-p3.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited all 28 files in diff part 3/3 against `website/versioned_docs/version-1.2.0/`, `docs/`, and `website/versioned_sidebars/version-1.2.0-sidebars.json` to separate newly introduced changes from pre-existing content.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala` (lines 381–396), `core/src/main/python/synapse/ml/core/init_spark.py` (lines 18–26, 111–224), and `pipeline.yaml`; identified two cross-branch documentation inaccuracies on the newly multi-branch page.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, and `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md` (`#python` anchor).
- [x] Verified `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md` (lines 163–194) against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala` (lines 111–155), and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 203–229); confirmed credential-free persistence guidance and valid `AnalyzeText` Python API calls.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/R Setup.md`, `Dotnet Setup.md`, and `Quickstart - LightGBM in Dotnet.md` for accurate 1.2.1 coordinates (`1.2.1`, `1.2.1-spark4.0`, `1.2.1-spark4.1`), relative links, and historical `.NET` notices.
- [x] Verified the five updated `website/versioned_docs/version-1.2.1/Quick Examples/transformers/cognitive/_*.md` files (`_Face.md`, `_FormRecognizer.md`, `_SpeechToText.md`, `_TextAnalytics.md`, `_Translator.md`); confirmed every delta replaces ill-typed Scala `sys.env.getOrElse(..., None)` with `sys.env(...)` and that the remaining 15 unchanged transformer, contributor, and MLflow pages match `version-1.2.0`.
- [x] Verified `website/versions.json` prepends `"1.2.1"` cleanly, `website/versioned_sidebars/version-1.2.1-sidebars.json` matches `website/sidebars.js` and existing `version-1.2.1` docs, and `website/src/theme/DocumentationTable/index.js` derives archive links from the active Docusaurus doc version.
- [ ] Local test execution not performed in this read-only review pass; relied on source inspection and caller-supplied validation results.

## Issues

### Issue 1: Local PySpark build steps omit Maven publishing for Spark 4.x
- **Severity**: Medium
- **File**: `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md`
- **Line(s)**: 189–226
- **Description**: Step 1 (lines 10–14) expands this shared 1.2.1 guide to cover both `master` (Spark 3.5) and Spark 4.x branches. However, `Run a local build from PySpark` (lines 196–226) documents only `sbt installPipPackage` and states that `init_spark()` loads `publishLocal` artifacts from the local Ivy repository. On `spark4.0`, `installPipPackage` runs only `publishLocal` (`project/CodegenPlugin.scala`, lines 381–396), while `init_spark()` resolves local snapshot and suffixed builds only from `~/.m2/repository` (`core/src/main/python/synapse/ml/core/init_spark.py`, lines 18–26, 111–224). `docs/Reference/Developer Setup.md` (lines 192–228) already requires `sbt installPipPackage publishM2`.
- **Risk**: Spark 4.x developers follow the documented command and hit a `RuntimeError` in `init_spark()` because no artifacts exist in `~/.m2/repository`.
- **Suggested Fix**: Split the local PySpark build instructions in `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` by branch, matching Step 1. Document `sbt installPipPackage` with local Ivy resolution for `master` (Spark 3.5), and document `sbt installPipPackage publishM2` in one sbt session with `~/.m2/repository` resolution for Spark 4.x branches.

### Issue 2: Fabric cleanup section omits that Fabric E2E is disabled on Spark 4.x
- **Severity**: Low
- **File**: `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md`
- **Line(s)**: 77–80
- **Description**: This shared 1.2.1 guide covers both `master` and Spark 4.x branches (lines 10–14), yet lines 77–80 state unconditionally that CI runs `Fabric cleanup preflight` and Fabric E2E. On `spark4.0`, `pipeline.yaml` disables `FabricE2E` because Fabric's managed runtime does not support Spark 4.0 binaries, and `docs/Reference/Developer Setup.md` (lines 77–81) states that Fabric E2E is disabled on that branch.
- **Risk**: Developers checking CI observability on Spark 4.x branches look for a `Fabric cleanup preflight` task and Fabric E2E evidence artifacts that do not run.
- **Suggested Fix**: Update `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` lines 77–80 to state that CI runs `Fabric cleanup preflight` and Fabric E2E on branches where Fabric E2E is enabled (`master`), and note that Fabric E2E is disabled on Spark 4.x branches until a compatible managed runtime is available.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 2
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

The shared guide now identifies Spark 4.0 as the branch where
Fabric E2E is disabled. Disabling it on all Spark 4.x branches is not
accurate: the Spark 4.1 pipeline still includes a conditional Fabric job.
