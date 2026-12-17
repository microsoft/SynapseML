---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 6
round: 2
timestamp: "2026-12-17T10:39:39Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "979a785e195652080bb53f09484200ced860fad28d3bbcab6ff8494b72726d59"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-6-review-2-gemini-4-neon-combined-40-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (`safeGetDefault`, `isUidDefault`, `pyParamArg`, `pyParamDefault`, `pyStubParamArgs`, `pyStubAdditionalArgument`, `pyInitFunc`, `pySetParamsFunc`), `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala` for Python runtime/stub parity and `Wrappable` codegen conventions.
- [x] Inspected `core/src/main/python/synapse/ml/core/schema/Utils.py` (`_set_uid_default`, `_transfer_params_from_java`, `from_java`), `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py` to trace UID-default refresh across construction, `_from_java`, persistence load, and `copy`.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletion.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`; confirmed `AIFoundryChatCompletion` now forwards `uid` cleanly to `OpenAIChatCompletion(uid)` and retains `ComplexParamsReadable`, random-UID constructor, and `SynapseMLLogging`.
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, `build.sbt`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`; confirmed `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, `FabricE2E` `condition: false` retention for `spark4.0`, and `InternalCompat` wheel build/install plus `check_oss_python` version and `Utils.py` byte verification.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/docgen/setup.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`; confirmed the upstream `master` style-stripping integration preserves code cells and non-HTML outputs before `MarkdownExporter`.
- [x] Inspected `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`, `README.md`, `docs/**`, `tools/docker/demo/README.md`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and `scripts/bump-version.py`; confirmed `spark4.0` branch conventions, `EXPECTED_FILES` version anchors, unbumped `1.2.0` / `1.2.0-spark4.0` coordinates, and retained `docs/next/Reference/Docker%20Setup` link.

## Issues

### Issue 1: Python stub generator omits Optional for UID-derived None defaults
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala
- **Line(s)**: 171-184, 331-342
- **Description**: `pyParamArg` now emits `None` as the runtime default in `__init__` and `setParams` when `isUidDefault` returns true. `pyStubParamArgs` duplicates the `(p, safeGetDefault(p))` pattern match and omits the `isUidDefault` branch. Generated `.py` wrappers now declare `outputCol=None` (and similar UID-derived parameters such as `errorCol` and `featuresCol`), while generated `.pyi` stubs still declare non-optional `outputCol: str = ...`. This breaks the `PythonWrappable` stub convention established in `pyStubParamArgs` and `pyStubAdditionalArgument`, where every `None`-default argument uses `Optional[T]`.
- **Risk**: Generated PEP 561 type stubs contradict runtime signatures across stages with UID-derived defaults, including `ValueIndexerModel`, `ImageTransformer`, `OpenAIChatCompletion`, `AIFoundryChatCompletion`, and other `CognitiveServicesBase` subclasses. Strict type checkers (`mypy`, `pyright`) reject valid calls that pass `None` or an `Optional[str]` value to `__init__` or `setParams`. Stub verification tools (`stubtest`) fail on the incompatible `None` runtime default.
- **Suggested Fix**: Extract a helper in `PythonWrappable` to classify parameters that use `None` as their Python argument default (`ComplexParam`, missing defaults, and `isUidDefault` values). Use this helper in both `pyParamArg` and `pyStubParamArgs` so `.pyi` stubs emit `pyStubOptionalType(pyiType)` for UID-derived defaults. Add a regression assertion in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` or `PyCodegenSuite.scala` verifying that `ValueIndexerModel` emits `outputCol: Optional[str] = ...` in its `.pyi` stub alongside `outputCol=None` in its `.py` wrapper.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution: bounded revision

The original verdict applies to tree `697e3373c841e774e9e86e01052a137a0cb5a0de`. The follow-up is `cd2a435eb21d3cb40a8bcb42208ca03dd8b423ae`.

This is local evidence, not CI or release approval.

- `Wrappable.scala` uses the same static-default rule for runtime and stub signatures and takes
  the UID from an existing JVM stage. `WrappableTests.scala` checks both generated files, including
  the UID hook, constructor and setParams defaults, optional input and unchanged getter types.
- `test_featurize.py` covers constructor None, copy, set/clear, persistence and fit/transform.
  The fitted model UID differed after reload before the change. All three UID regressions passed
  with one locally built wheel on Spark 3.5, 4.0 and 4.1; 4.3 is not a wheel consumer in this matrix.
- `tools/ci/tests/test_pipeline_yaml.py` retains environment isolation but allows user-installed
  packaging. The disabled user site reproduced the import failure. All Linux helper tests passed.
