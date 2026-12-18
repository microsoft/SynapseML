---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-18T20:17:57Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "19ff6583b9f9aa4a97fad93786cb06b195b75f6860e1108f6e2b5cf9b907be22"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-3-gemini-4-neon-pr2997-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` (lines 10-14, 180-220) against `website/versioned_docs/version-1.2.0/Reference/Developer Setup.md`, `docs/Reference/Developer Setup.md` (lines 186-225), `project/CodegenPlugin.scala` (line 381), `build.sbt` (lines 299-348), and `core/src/main/python/synapse/ml/core/init_spark.py` (lines 14, 108, 134, 162, 215); confirmed Spark 4.x local PySpark instructions omit `publishM2`.
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `.gitattributes`, `environment.yml`, and `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md` (`#python` anchor); verified build args, localhost port binding, `--pull=never`, `py4j` expansion, and explicit kernel wheel install guidance.
- [x] Inspected `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`, `Autologging.md`, and `Install.md` against `version-1.2.0` and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`; verified NBSP cleanup and credential-free in-memory `AnalyzeText` auto-batching and error-column surfacing.
- [x] Inspected all five updated files under `website/versioned_docs/version-1.2.1/Quick Examples/transformers/cognitive/` (`_Face.md`, `_FormRecognizer.md`, `_SpeechToText.md`, `_TextAnalytics.md`, `_Translator.md`) plus the `core/`, `deep_learning/`, and `transformers_*.md` pages against `version-1.2.0`; verified all 30 Scala `sys.env("...")` fail-fast replacements and confirmed all MDX partial imports resolve.
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/R Setup.md`, `Dotnet Setup.md`, `Quickstart - LightGBM in Dotnet.md`, `Contributor Guide.md`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and `website/versions.json` against `project/CodegenPlugin.scala` (`packageR` line 335), `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/theme/DocumentationTable/index.js`, and `website/test/` specs; confirmed coordinates, R package paths, links, and sidebar IDs match.

## Issues

### Issue 1: Spark 4.x local PySpark instructions omit `publishM2` and fail under `init_spark()`
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 10-14, 180-219
- **Description**: Step 1 newly expands this versioned guide to both `master` (Spark 3.5, JDK 11) and Spark 4.x branches (JDK 17). However, `Run a local build from PySpark` (lines 180-219) documents only `sbt installPipPackage` (line 188) and states that Spark resolves artifacts from `publishLocal` in the local Ivy repository (line 218). In `project/CodegenPlugin.scala` (line 381), `installPipPackage` runs `publishLocal` (local Ivy `~/.ivy2/local`) and does not run `publishM2` (`~/.m2/repository`). On Spark 4.x, `core/src/main/python/synapse/ml/core/init_spark.py` resolves local snapshot JARs and the aggregate POM exclusively from `~/.m2/repository` (`_is_snapshot_version`, `_discover_main_jars`, `_discover_aggregator_version`), as documented in `docs/Reference/Developer Setup.md` (lines 186-225).
- **Risk**: Developers on Spark 4.x branches hit two failure modes when they follow the published 1.2.1 guide. On a clean `~/.m2/repository`, `init_spark()` raises `RuntimeError` because no local Maven artifacts exist (`init_spark.py` line 215). On a machine with an older snapshot in `~/.m2/repository`, `_discover_aggregator_version()` silently falls back to `versions[-1]` (`init_spark.py` line 162) and pairs the newly installed Python wheel with stale JVM JARs.
- **Suggested Fix**: Update `Run a local build from PySpark` in `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` to document both branch workflows, matching Step 1. Instruct `master` (Spark 3.5) developers to run `sbt installPipPackage` (local Ivy via `publishLocal`). Instruct Spark 4.x developers to run `sbt installPipPackage publishM2` in one sbt session so `init_spark()` resolves matching snapshot artifacts from `~/.m2/repository`.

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
