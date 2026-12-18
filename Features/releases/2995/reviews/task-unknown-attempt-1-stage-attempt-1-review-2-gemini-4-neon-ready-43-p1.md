---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 2
timestamp: "2026-12-17T06:26:03Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "6b49867715913276765748d48f7cc19ec2425444b899be88093e8335371eb059"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-2-gemini-4-neon-ready-43-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Checked `Wrappable` codegen extension pattern across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPrompt.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIToolParams.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPrompt.scala`.
- [x] Checked SparkML parameter validation and Python wrapper consistency in `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/text/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, and `deep-learning/src/test/python/synapsemltest/dl/test_hugging_face_sentence_embedder_params.py`.
- [x] Checked CI isolation, release versioning, and release-orchestration state compatibility in `project/ReleaseVersion.scala`, `pipeline.yaml`, `templates/publish.yml`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `scripts/release/release_matrix.py`, and `scripts/release/test_release_ops.py`.
- [x] Checked docgen architecture, website validation, and branch documentation conventions across `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/docusaurus.config.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `start`, `scripts/bump-version.py`, `docs/`, `.github/skills/synapseml-branches/SKILL.md`, and `.github/skills/synapseml-branches/references/branch-spark4-common.md`.
- [x] Reviewed supplied validation summary (59 Node 24 PR-preview tests passed with no skips; 115 pipeline/SBT checks passed on unchanged CI source); no commands or tests were executed by this read-only review.

## Issues

### Issue 1: `DocumentTranslator` emits a duplicate `setServiceName` method via `pyAdditionalMethods`
- **Severity**: Medium
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala
- **Line(s)**: 162-175
- **Description**: `DocumentTranslator` mixes in `HasServiceName`, which declares `serviceName` as a SparkML `Param[String]` (`AzureSearch.scala:82`). This change adds `def setServiceName(self, value):` to `pyAdditionalMethods` instead of overriding `pyParamSetter`. `Wrappable.pythonClass()` emits `pyParamsSetters` before `pyAdditionalMethods`, and `Wrappable.pythonStubClass()` emits `paramSetters` before `pyStubAdditionalMethods`. Codegen therefore writes two `def setServiceName` definitions inside the same class in both `DocumentTranslator.py` and `DocumentTranslator.pyi`. Every other `Wrappable` stage that customizes a `Param` setter overrides `pyParamSetter` (`ContentUnderstandingParams.scala:222`, `OpenAIPrompt.scala:155`, `OpenAIToolParams.scala:288`, `AIPrompt.scala:666`) and reserves `pyAdditionalMethods` for non-`Param` methods.
- **Risk**: Duplicate non-`@overload` declarations in `DocumentTranslator.pyi` fail PEP 484 type checkers (`mypy` `no-redef` and `pyright` `reportRedeclaration`). The shadowed first setter in `DocumentTranslator.py` violates Python duplicate-definition lint checks (`F811`) and breaks the `Wrappable` extension contract.
- **Suggested Fix**: Import `org.apache.spark.ml.param.Param` in `DocumentTranslator.scala`. Remove the `pyAdditionalMethods` override. Override `protected def pyParamSetter(p: Param[_]): String` to return the custom `setServiceName` implementation when `p.name == serviceName.name`, and delegate all other parameters to `super.pyParamSetter(p)`.

### Issue 2: Shared Spark 4 sync checklist omits Spark 4.3 suffix rules
- **Severity**: Low
- **File**: .github/skills/synapseml-branches/references/branch-spark4-common.md
- **Line(s)**: 20-23
- **Description**: Lines 3-4 of this reference include Spark 4.0, Spark 4.1, and Spark 4.3 as shared Spark 4 branches. Step 5 of `## Sync decisions` names only Spark 4.0 and 4.1 with `-spark4.0` and `-spark4.1`. On `spark4.3`, `start`, both Dockerfiles, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/README.md`, and `scripts/bump-version.py` all preserve `synapseml_2.13` with the `-spark4.3` version suffix.
- **Risk**: Future `master` to `spark4.3` syncs that follow the shared Spark 4 checklist omit `-spark4.3` preservation checks on Binder, Docker, and version-bump files.
- **Suggested Fix**: Update step 5 of `## Sync decisions` to include Spark 4.3 and the `-spark4.3` version suffix alongside Spark 4.0 and 4.1.

### Issue 3: Branch context skill omits `spark4.3` from release selection and `FabricE2E` release checks
- **Severity**: Low
- **File**: .github/skills/synapseml-branches/SKILL.md
- **Line(s)**: 17-19, 60-63
- **Description**: Line 14 defines `master`, `spark4.0`, `spark4.1`, and `spark4.3` as the four active branches. Lines 17-18 state that `scripts/release/release_matrix.py` selects only `master` and `spark4.1` by default and that Spark 4.0 requires explicit selection, omitting `spark4.3` even though `release_matrix.py` excludes `spark4.3` from `DEFAULT_TARGET_KEYS` as a separate public-only target. Lines 60-63 state `Publish` `FabricE2E` dependency rules for `master`, `spark4.1`, and `spark4.0`, omitting `spark4.3` even though `pipeline.yaml:263-264` includes `FabricE2E` in `Publish` when `testFabricE2E` is `true`.
- **Risk**: Maintainers and agents checking `spark4.3` against the authoritative branch skill lack explicit release-matrix selection and `Publish`/`FabricE2E` gate expectations.
- **Suggested Fix**: Update lines 17-18 to state that both `spark4.0` and `spark4.3` require explicit selection, with `spark4.3` released separately as a public OSS Maven target. Update lines 60-63 to list `spark4.3` alongside `master` and `spark4.1` for the conditional `FabricE2E` dependency in `Publish`.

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

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending