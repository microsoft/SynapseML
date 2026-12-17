---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 11
round: 2
timestamp: "2026-12-17T10:39:10Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "6a9791fe3c8218617677b4df58c228f41633166c93de6a602468016371d64ce5"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-11-review-2-gemini-4-neon-combined-master-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python codegen, stub generation, and runtime UID default handling in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Inspected `AIFoundryChatCompletion` UID propagation and Scala test coverage in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletion.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`.
- [x] Inspected Fabric snapshot version isolation and `InternalCompat` Python wheel build/verification architecture across `project/ReleaseVersion.scala`, `project/build.scala`, `build.sbt`, `project/BlobMavenPlugin.scala`, `templates/publish.yml`, `pipeline.yaml`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected 1.2.1 documentation, website configuration, Docker scripts, and Node/Python doc checks across `README.md`, `docs/Overview.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Use with MLFlow/Overview.md`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/docker/demo/init_notebook.py`, and `website/versioned_docs/version-1.2.1/`.
- [x] Reviewed supplied local validation evidence; no commands or tests were executed during this read-only review.

## Issues

### Issue 1: Python type stubs diverge from runtime UID-default signatures
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala
- **Line(s)**: 171-184, 339-352
- **Description**: `PythonWrappable` duplicates the `(p, safeGetDefault(p))` parameter classification across `pyParamArg`, `pyParamDefault`, and `pyStubParamArgs`. This change adds the `isUidDefault(v)` branch to `pyParamArg` and `pyParamDefault` so runtime wrappers emit `<param>=None` and call `self._set_uid_default("<param>")`. It leaves `pyStubParamArgs` unchanged, so generated `.pyi` stubs still emit non-optional `<param>: str = ...` in `__init__` and `setParams` for every UID-derived parameter such as `outputCol` and `errorCol`. `WrappableTests` checks only `pyInitFunc()` and does not verify the matching `.pyi` stub.
- **Risk**: Generated PEP 561 `.pyi` stubs contradict the runtime `.py` signatures across all stages with UID-derived column defaults. Static type checkers (`mypy`, `pyright`, Pylance) reject valid constructor calls that pass `None` (for example, `ValueIndexerModel(outputCol=None)`), even though runtime `__init__` declares `outputCol=None` and skips `None` values via `skip_none=True`. Stub-to-runtime checks (`stubtest`) fail because runtime default `None` violates the non-optional `str` stub annotation.
- **Suggested Fix**: Handle `isUidDefault(v)` in `pyStubParamArgs` to emit `Optional` types through `pyStubOptionalType(pyiType)` (matching `ServiceParam`, `ComplexParam`, and unset defaults). Extract one helper in `PythonWrappable` to classify parameter defaults so `pyParamArg`, `pyParamDefault`, and `pyStubParamArgs` share one source of truth. Extend `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` or `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala` to assert that UID-defaulted parameters generate `outputCol=None` in `.py` and `outputCol: Optional[str] = ...` in `.pyi`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution: bounded revision

The original verdict applies to tree `bc6e1ffe81714bd6bb2bcc3c471fdfa92c7dd087`. The follow-up is `2b6a1656833aed6fd51784b0c4dc431dcaf1c605`.

This is local evidence, not CI or release approval.

- `Wrappable.scala` uses the same static-default rule for runtime and stub signatures and takes
  the UID from an existing JVM stage. `WrappableTests.scala` checks both generated files, including
  the UID hook, constructor and setParams defaults, optional input and unchanged getter types.
- `test_featurize.py` covers constructor None, copy, set/clear, persistence and fit/transform.
  The fitted model UID differed after reload before the change. All three UID regressions passed
  with one locally built wheel on Spark 3.5, 4.0 and 4.1; 4.3 is not a wheel consumer in this matrix.
- `tools/ci/tests/test_pipeline_yaml.py` retains environment isolation but allows user-installed
  packaging. The disabled user site reproduced the import failure. All Linux helper tests passed.
