---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-18T20:19:27Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "12590da6a704c9a85b24319f296e40540f7aa2de9b7c41f450d529c79f43ff8e"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-4-gemini-4-neon-pr2997-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified all 17 files under `website/versioned_docs/version-1.2.1/Quick Examples/transformers/` against `website/versioned_docs/version-1.2.0/` and `docs/`: confirmed Scala `sys.env("...")` replacements return `String` in `_Face.md`, `_FormRecognizer.md`, `_SpeechToText.md`, `_TextAnalytics.md`, and `_Translator.md`, confirmed all imported partials exist, and confirmed `<DocTable>` omits hardcoded `docsVersion` so `website/src/theme/DocumentationTable/index.js` selects `1.2.1`.
- [x] Verified `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`, `Autologging.md`, and `Install.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`: confirmed `AnalyzeText` setter types, `setLanguage("en")` Py4J dispatch, single-string `shouldAutoBatch` handling, and credential-free persistence guidance.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` against `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, and `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`: confirmed version extraction, build args, `py4j-*.zip` shell expansion, localhost port bindings, and `#python` link resolution.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/R Setup.md`, `Dotnet Setup.md`, `Quickstart - LightGBM in Dotnet.md`, and `Contributor Guide.md` against `project/CodegenPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/RCodegen.scala`, `website/src/installArtifacts.js`, and target Markdown paths: confirmed 1.2.1 coordinates, `sbt packageR` output paths, and relative links.
- [x] Verified `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `docs/Reference/Developer Setup.md`, `project/CodegenPlugin.scala` (lines 381-395), and `core/src/main/python/synapse/ml/core/init_spark.py` (lines 14-26, 108-159, 179-215): found Issue 1.
- [x] Verified `website/versions.json` and `website/versioned_sidebars/version-1.2.1-sidebars.json` against `website/docusaurus.config.js`, `website/sidebars.js`, and `website/versioned_docs/version-1.2.1/`: confirmed valid JSON, leading `1.2.1` version entry, and sidebar document ID parity.

## Issues

### Issue 1: PySpark local-build instructions omit publishM2 for Spark 4.x branches
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 180-190, 215-218
- **Description**: Step 1 (lines 10-14) expands this versioned guide to cover both `master` (Spark 3.5) and Spark 4.x branches. However, "Run a local build from PySpark" (lines 180-190) tells users to run only `sbt installPipPackage`. Lines 215-218 state that Spark resolves local artifacts from `publishLocal` in the local Ivy repository. In `project/CodegenPlugin.scala` (lines 381-395), `installPipPackage` runs `publishLocal` and does not run `publishM2`. On `spark4.1`, `core/src/main/python/synapse/ml/core/init_spark.py` treats every hyphenated version, including `1.2.1-spark4.1`, as a snapshot (line 14). That snapshot path reads local artifacts only from `~/.m2/repository` (lines 18-26, 108-159, 179-215) and ignores `~/.ivy2/local`. By contrast, `docs/Reference/Developer Setup.md` on `spark4.1` already specifies `sbt installPipPackage publishM2`.
- **Risk**: On a clean `spark4.1` checkout, `init_spark()` fails with `RuntimeError` (`core/src/main/python/synapse/ml/core/init_spark.py`, line 214) because `~/.m2/repository` contains no SynapseML artifacts. If `~/.m2/repository` already holds an older `synapseml_2.13` build, `_discover_aggregator_version()` falls back to the last sorted version directory (lines 155-159). Spark then silently loads stale JVM jars instead of the newly built Ivy artifacts.
- **Suggested Fix**: Update "Run a local build from PySpark" to list both branch workflows, matching Step 1. Keep `sbt installPipPackage` and the local Ivy repository note for `master` (Spark 3.5). Add `sbt installPipPackage publishM2` for Spark 4.x branches where `init_spark()` resolves local artifacts from `~/.m2/repository`. Instruct Spark 4.x users to run both tasks in one sbt session so the wheel and Maven artifacts share one version.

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
