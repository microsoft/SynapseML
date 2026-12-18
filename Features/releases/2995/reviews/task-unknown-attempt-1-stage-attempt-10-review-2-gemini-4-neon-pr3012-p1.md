---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 2
timestamp: "2026-12-18T19:37:03Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "115190b9a1e3f6024ab115ba3dc59e6b9e3797326ef5a93093956efe09c5d55f"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-2-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited SparkML stage and codegen architecture across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/text/UnicodeNormalize.scala`, and `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`.
- [x] Checked all repository overrides of `pyInitFunc`, `pyParamArg`, `pyParamDefault`, `pyParamSetter`, and `pySetParamsFunc`, including `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPython.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptPythonOverrides.scala`.
- [x] Audited CI, versioning, and release-orchestration design across `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `tools/ci/tests/test_pipeline_yaml.py`, and `scripts/release/test_release_ops.py`.
- [x] Audited Markdown sanitization and website checks across `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `website/test/guideExamples.test.js`, and `website/test/installDocs.test.js`.
- [x] Audited `spark4.3` branch-context alignment across `.github/skills/synapseml-branches/`, `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/`, `tools/docker/demo/`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`.

## Issues

### Issue 1: Missing Spark 4.3 entry in synced docs/Overview.md
- **Severity**: Low
- **File**: `docs/Overview.md`
- **Line(s)**: `14-17`
- **Description**: The synced artifact paragraph in `docs/Overview.md` states that `Spark 4.0 and 4.1 use Scala 2.13` and omits Spark 4.3. On the `spark4.3` branch, `README.md` (lines 9-10) and the linked `docs/Get Started/Install SynapseML.md` (lines 16-24) list Spark 4.0, 4.1, and 4.3. This omission breaks the branch-sync convention in `.github/skills/synapseml-branches/references/branch-spark4-common.md`, which requires port-specific reconciliation across all changed `master` paths.
- **Risk**: Users who read `docs/Overview.md` on the `spark4.3` branch see an incomplete Scala 2.13 runtime list that contradicts `README.md` and the linked installation guide.
- **Suggested Fix**: Update line 15 of `docs/Overview.md` to state `Spark 4.0, 4.1, and 4.3 use Scala 2.13` so it matches `README.md` and `docs/Get Started/Install SynapseML.md`.

### Issue 2: Duplicate UID reset and parallel UID-default codegen in cognitive stage overrides
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPython.scala`
- **Line(s)**: `Wrappable.scala:166-185,515-517; ContentUnderstandingParams.scala:198-220; AIPromptPython.scala:32-39`
- **Description**: `Wrappable.scala` now generalizes UID-derived default handling (`isUidDefault`, `pyStaticDefault`, `self._set_uid_default`) and emits `self._resetUid(java_obj.uid())` in `pyInitFunc()` when `java_obj is not None`. Two existing cognitive overrides retain the previous stage-local workarounds. `ContentUnderstandingPython.pyInitFunc()` and `AIPromptPython.initFunc` both add a second `self._resetUid(java_obj.uid())` call to generated `__init__` methods. `ContentUnderstandingPython` also keeps hardcoded `Set("outputCol", "errorCol")` overrides of `pyParamArg` and `pyParamDefault` that emit `self._setDefault(...)` instead of `self._set_uid_default(...)`, although `CognitiveServiceBase.scala` (lines 755-756) defines both defaults as `this.uid + "_output"` and `this.uid + "_error"`.
- **Risk**: Generated Python wrappers for `ContentUnderstanding` and `AIPrompt` run duplicate UID resets, and two competing UID-default codegen patterns remain in the codebase. Future updates to `Wrappable`'s UID-default or `java_obj` lifecycle contract miss `ContentUnderstandingPython`.
- **Suggested Fix**: Remove the `pyParamArg` and `pyParamDefault` overrides and the duplicate `self._resetUid(java_obj.uid())` line from `ContentUnderstandingPython` in `ContentUnderstandingParams.scala` while keeping its `_transfer_params_from_java()` call. Remove the duplicate `if java_obj is not None: self._resetUid(java_obj.uid())` block from `AIPromptPython.initFunc` in `AIPromptPython.scala` while keeping `self._transfer_params_from_java()`.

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

## Driver resolution on `0ec4bf2f62a7a8f5023952055c4d82c3b2a7da54`

`docs/Overview.md` now lists Spark 4.3 with Scala 2.13, consistent
with the installation guide and `build.sbt`. This sync does not create a
new release snapshot.

The second UID assignment is redundant, but it does not assign a different
UID. Both paths read `java_obj.uid()` from the same Java object. On
PySpark 3.5, 4.0 and 4.1 a second assignment preserved parameter parents,
explicit and default maps, explicit `None` and `clear` behavior. The three
UID regression tests also passed on each of these provisional runtimes.
The prompt wrapper imports defaults on Java transfer. ContentUnderstanding
has its own transfer method that refreshes defaults from the Java object,
including the output and error columns. It does not depend on the shared
default-name set for that transfer. Keep these stage hooks unchanged here:
consolidating them is a code-generation cleanup, not a fix for parameter
loss, and would change the runtime inputs to a coordinated release. This
decision does not claim qualification of the final wheel.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
