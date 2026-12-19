---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 2
timestamp: "2026-12-18T20:14:57Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "cd8ce86f06435206af0c4f45490608724d343001231a14f71abdd6933134deb9"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-2-gemini-4-neon-pr2996-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified version registration and sidebar structure across `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/sidebars.js`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, and `website/test/published-spark-ports.lock`; `"1.2.1"` is prepended consistently and historical `.NET` docs remain redirect-only outside the sidebar.
- [x] Checked all 17 `website/versioned_docs/version-1.2.1/Quick Examples/transformers/` wrapper pages and partials against `docs/Quick Examples/transformers/`, `website/versioned_docs/version-1.2.0/Quick Examples/transformers/`, and `website/src/theme/DocumentationTable/index.js`; MDX imports resolve, Scala `sys.env(...)` fixes replace broken `getOrElse(..., None)` calls, and `<DocTable>` resolves `1.2.1` dynamically without introducing new broken references.
- [x] Checked `website/versioned_docs/version-1.2.1/Reference/{Docker Setup,Dotnet Setup,Quickstart - LightGBM in Dotnet,R Setup,Contributor Guide}.md` against `docs/Reference/`, `tools/docker/demo/{Dockerfile,init_notebook.py,README.md}`, `project/CodegenPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`, and `website/test/{installDocs,rSetupDocs}.test.js`; multi-branch runtime coordinates (`1.2.1`, `1.2.1-spark4.0`, `1.2.1-spark4.1`), source-built R setup, local Docker build steps, and historical `.NET` banners match repository conventions.
- [x] Checked `website/versioned_docs/version-1.2.1/Use with MLFlow/{Overview,Autologging,Install}.md` against `docs/Use with MLFlow/`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `website/test/guideExamples.test.js`; `Overview.md` keeps persistence on the credential-free `LightGBMClassifier` example and replaces deprecated `TextSentiment` persistence with in-memory `AnalyzeText`.
- [x] Cross-checked `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `website/versioned_docs/version-1.2.0/Reference/Developer Setup.md`, `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala`, and `core/src/main/python/synapse/ml/core/init_spark.py`; found a multi-branch consistency defect in `Run a local build from PySpark` (Issue 1).
- [x] Reviewed supplied validation evidence without executing commands (76 website tests after exporting 63 notebooks, 6 release tests, and category-mapping runs on Spark 3.5/4.0/4.1; current-head CI and owner acceptance remain required).

## Issues

### Issue 1: Developer Setup mixes multi-branch JDK guidance with master-only PySpark publish steps
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 10-14, 180-219
- **Description**: Step 1 (lines 10-14) expands the 1.2.1 guide to cover both `master` (JDK 11) and Spark 4.x branches (JDK 17). However, `Run a local build from PySpark` (lines 180-219) documents only `sbt installPipPackage` and local Ivy resolution from `publishLocal`. On `spark4.0`, `installPipPackage` in `project/CodegenPlugin.scala` runs `publishLocal`, not `publishM2`. Meanwhile, `init_spark()` in `core/src/main/python/synapse/ml/core/init_spark.py` resolves local builds with `"-"` in the version strictly from `~/.m2/repository`. This contradicts `docs/Reference/Developer Setup.md` on `spark4.0` and breaks the multi-branch pattern used in `R Setup.md` and `Docker Setup.md`.
- **Risk**: Developers who follow this 1.2.1 guide on `spark4.0` build with JDK 17 and run `sbt installPipPackage` without `publishM2`. On a clean `~/.m2/repository`, `init_spark()` raises `RuntimeError` because no local Maven artifacts exist. When older SynapseML jars exist in `~/.m2/repository`, `_discover_aggregator_version()` selects a cached version. Spark then loads stale JVM classes against the new Python wheel.
- **Suggested Fix**: Update `Run a local build from PySpark` in the shared 1.2.1 `Developer Setup.md` to cover both branch workflows. Keep `sbt installPipPackage` and local Ivy `publishLocal` steps for `master` (Spark 3.5). Add `sbt installPipPackage publishM2` and `~/.m2/repository` resolution steps for `spark4.0`, matching `docs/Reference/Developer Setup.md`. Keep the updated shared 1.2.1 file synchronized with the primary release PR.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Pending driving agent resolution.
- **How verified**: Pending.

## Driver resolution on `564addbc7ffd94eda151d7a3650926e4f5cfeeaf`

The versioned `Reference/Developer Setup.md` now distinguishes local
Ivy installation on Spark 3.5 from `sbt installPipPackage publishM2` on
Spark 4.x. The latter writes the Maven artifacts that `init_spark()` needs.
The shared snapshot matches the primary source. The new local-build
assertions in `website/test/installDocs.test.js` passed.
