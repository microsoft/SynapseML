---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 6
timestamp: "2026-12-17T06:26:54Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "17e665f5b3bacb3f88193066189a11138a297bfd0183de0b6c14933b0fa48cc2"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-6-gemini-4-neon-ready-43-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python codegen and stub generation across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`.
- [x] Verified branch-sync and release documentation accuracy against live branch sources in `.github/skills/synapseml-branches/SKILL.md`, `.github/skills/synapseml-branches/references/branch-spark4-common.md`, `.github/skills/synapseml-branches/references/branch-spark4p3.md`, `scripts/release/release_matrix.py`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `start`, `tools/docker/demo/Dockerfile`, `tools/docker/minimal/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/README.md`, and `scripts/bump-version.py`.
- [x] Reviewed performance, error sanitization, and observability in `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `project/ReleaseVersion.scala`, `pipeline.yaml`, `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, and `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`.
- [x] Reviewed user-facing documentation, notebook updates, and website tests in `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Developer Setup.md`, `docs/Reference/Docker Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and `website/test/notebookCode.test.js`.
- [x] Incorporated supplied local validation evidence without claiming local execution: 59 Node 24 PR-preview tests passed with no skips, and 115 pipeline/SBT checks passed on unchanged CI source.

## Issues

### Issue 1: Duplicate `setServiceName` method emitted in generated Python wrapper and type stub
- **Severity**: Medium
- **File**: `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`
- **Line(s)**: 162-175
- **Description**: `DocumentTranslator` mixes in `HasServiceName`, which declares `serviceName` as a `Param[String]` in `thisStage.params`. `Wrappable` generates `setServiceName` from `thisStage.params` in both `pyParamsSetters` and `pyStubParamSetter`, then appends `pyAdditionalMethods` and `pyStubAdditionalMethods` verbatim. Placing `setServiceName` in `pyAdditionalMethods` emits two `def setServiceName` definitions inside `class DocumentTranslator` in both `DocumentTranslator.py` and `DocumentTranslator.pyi`. Other stages that customize a `Param` setter (`AIPrompt`, `OpenAIPrompt`, `OpenAIToolParams`, `ContentUnderstandingParams`) override `pyParamSetter` instead.
- **Risk**: Generated `DocumentTranslator.pyi` contains an unoverloaded method redeclaration, which fails strict type checkers such as mypy and pyright (including downstream typing gates). Generated `DocumentTranslator.py` contains a shadowed dead method definition with an empty `Args` docstring, which triggers Python linter redefinition errors (`F811`).
- **Suggested Fix**: Import `org.apache.spark.ml.param.Param` in `DocumentTranslator.scala`. Replace the `pyAdditionalMethods` override with an `override protected def pyParamSetter(p: Param[_]): String` that emits the custom `setServiceName` body when `p.name == serviceName.name` and delegates all other parameters to `super.pyParamSetter(p)`. Regenerate Python wrappers and stubs with `sbt codegen` and verify that `DocumentTranslator.py` and `DocumentTranslator.pyi` each contain exactly one `def setServiceName` declaration.

### Issue 2: Branch skill omits `spark4.3` from release-matrix selection and `FabricE2E` release checks
- **Severity**: Low
- **File**: `.github/skills/synapseml-branches/SKILL.md`
- **Line(s)**: 17-18, 62-63
- **Description**: Line 13 lists four active branches (`master`, `spark4.0`, `spark4.1`, and `spark4.3`), and `scripts/release/release_matrix.py` defines all four targets with `DEFAULT_TARGET_KEYS = ("master", "spark4.1")`. Lines 17-18 state that only `spark4.0` requires explicit selection and omit `spark4.3`. Lines 62-63 state that `testFabricE2E: true` requires `FabricE2E` on `master` and `spark4.1`, and omit `spark4.3` even though `pipeline.yaml` (lines 263-264) and `tools/ci/tests/test_pipeline_yaml.py` require `FabricE2E` in `Publish.dependsOn` on `spark4.3`.
- **Risk**: Operators and automated agents that follow `SKILL.md` during release verification misread `spark4.3` release-matrix selection and `Publish` dependency requirements.
- **Suggested Fix**: Update lines 17-18 to state that both `spark4.0` and `spark4.3` require explicit selection in `release_matrix.py` (with `spark4.3` public-only). Update line 62 to include `spark4.3` alongside `master` and `spark4.1` as branches where `testFabricE2E: true` requires `FabricE2E`.

### Issue 3: Shared Spark 4 sync checklist omits `spark4.3` and the `-spark4.3` artifact suffix
- **Severity**: Low
- **File**: `.github/skills/synapseml-branches/references/branch-spark4-common.md`
- **Line(s)**: 20
- **Description**: Lines 3-4 include `Spark 4.3` in the shared Spark 4 branch guide, but Sync decisions step 5 names only Spark 4.0 and 4.1 with `-spark4.0` or `-spark4.1`. On `spark4.3`, all five referenced files (`start`, `tools/docker/demo/Dockerfile`, `tools/docker/minimal/Dockerfile`, `tools/docker/demo/init_notebook.py`, and `tools/docker/demo/README.md`) plus `scripts/bump-version.py` carry `synapseml_2.13` with the `-spark4.3` suffix.
- **Risk**: Syncing `master` into `spark4.3` by following step 5 can miss `-spark4.3` coordinate preservation across Binder, Docker, and version-bump files.
- **Suggested Fix**: Update step 5 on line 20 to cover Spark 4.0, 4.1, and 4.3 with the matching `-spark4.0`, `-spark4.1`, or `-spark4.3` version suffix.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending