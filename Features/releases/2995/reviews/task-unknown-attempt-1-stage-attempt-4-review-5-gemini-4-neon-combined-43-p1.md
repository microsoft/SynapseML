---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 5
timestamp: "2026-12-17T10:41:50Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "caa2e46ea5e41074d23f45aa48058c468f74a980d693a12c5d9c5349335a30b2"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-5-gemini-4-neon-combined-43-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected runtime UID-default codegen, Python bridge, and tests in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`; identified missing assertions, an untested `.pyi` stub mismatch, and missing automated persistence/`copy` tests.
- [x] Inspected stage fixes and tests in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, and `deep-learning/src/test/python/synapsemltest/hf/test_hugging_face_sentence_embedder_params.py`; verified positive, negative, mock, and round-trip assertions.
- [x] Inspected CI, versioning, and release tooling changes and tests in `pipeline.yaml`, `project/ReleaseVersion.scala`, `tools/ci/get_python_version.sh`, `tools/ci/tests/test_pipeline_yaml.py`, `tools/ci/tests/test_python_version.py`, `scripts/release/test_release_version.py`, `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py`; verified coverage of Fabric snapshot IDs, `EsrpRelease@14`/`AGENT_USE_NODE24`, InternalCompat OSS wheel and `check_oss_python` checks, JSON depth guards, legacy OSS Maven ledgers, and optional `build.repository.name`.
- [x] Inspected docgen and website tests in `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `website/test/guideExamples.test.js`, and `website/test/installDocs.test.js`; verified style-stripping edge cases, notebook export preservation, and supplied local validation evidence without inferring Python wheel qualification for Spark 4.3.

## Issues

### Issue 1: UID-default codegen tests omit emission assertions and `.pyi` stub coverage, missing `Optional` in `pyStubParamArgs`
- **Severity**: Medium
- **File**: core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala
- **Line(s)**: 16-21 (and core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala:171-184, 339-351)
- **Description**: `Wrappable.scala` updates `pyParamArg` (line 175) to emit `outputCol=None` and `pyParamDefault` (line 182) to emit `self._set_uid_default("outputCol")` for UID-derived defaults, but `pyStubParamArgs` (lines 339-351) still emits non-optional `outputCol: str = ...`. In `WrappableTests.scala` (lines 16-21), the test checks only UID equality, absence of `"stage_one_output"`, and presence of `self._setDefault(inputCol="input")`. The test omits assertions for `outputCol=None` and `self._set_uid_default("outputCol")`. Neither `WrappableTests.scala` nor `PyCodegenSuite.scala` tests `.pyi` stub output for a UID-default parameter.
- **Risk**: Dropping `self._set_uid_default("outputCol")` from `pyParamDefault` leaves `WrappableTests` green while breaking runtime UID defaults across generated Python wrappers. In addition, generated `.pyi` stubs disagree with the `.py` runtime signature, so static type checkers reject `outputCol=None` even though `__init__` defaults to `None` and accepts it.
- **Suggested Fix**: Add a `case (_, Some(v)) if isUidDefault(v)` branch in `pyStubParamArgs` in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` to emit `pyStubOptionalType(pyiType)`. In `WrappableTests.scala`, assert `first.contains("outputCol=None")` and `first.contains("""self._set_uid_default("outputCol")""")`. Add a stub test in `WrappableTests.scala` or `PyCodegenSuite.scala` that asserts `outputCol: Optional[str] = ...` in the generated `.pyi` file for a UID-default stage.

### Issue 2: `test_featurize.py` lacks automated `save`/`load`, `copy`, and explicit `None` tests for `_set_uid_default`
- **Severity**: Low
- **File**: core/src/test/python/synapsemltest/featurize/test_featurize.py
- **Line(s)**: 17-29 (exercising core/src/main/python/synapse/ml/core/schema/Utils.py:190-228)
- **Description**: `test_model_uid_default_survives_java_round_trip` tests default creation, explicit override, in-memory `ValueIndexerModel._from_java`, and `clear(outputCol)`. The `core` Python test suite has no automated test for `save`/`load` persistence, `copy()`, explicit `ValueIndexerModel(outputCol=None)`, or the `java_obj=` constructor path on a stage that uses `_set_uid_default`.
- **Risk**: `Utils.py` adds `_uid_default_names` and the `param.name in uid_defaults` branch in `_transfer_params_from_java` specifically so loaded and copied stages refresh UID defaults when the Java object changes. Relying on ad-hoc local checks instead of committed tests leaves `save`/`load` and `copy()` regressions undetected in CI, including on `spark4.3`, which is outside the primary-wheel consumer matrix.
- **Suggested Fix**: Extend `core/src/test/python/synapsemltest/featurize/test_featurize.py` to test `ValueIndexerModel(outputCol=None)`, `copy()` with both unset and overridden `outputCol`, and a `write().save(...)` / `ValueIndexerModel.load(...)` round-trip that verifies `loaded.getOutputCol() == first.uid + "_output"` and `not loaded.isSet(loaded.outputCol)`.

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

## Driver resolution: bounded revision

The original verdict applies to tree `6de1ddb66ddc3c0c9b9d40362dd54eb4f107dbae`. The follow-up is `f8cc8bc5f48b8eef1d9efc212c876e9c2163cc5c`.

This is local evidence, not CI or release approval.

- `Wrappable.scala` uses the same static-default rule for runtime and stub signatures and takes
  the UID from an existing JVM stage. `WrappableTests.scala` checks both generated files, including
  the UID hook, constructor and setParams defaults, optional input and unchanged getter types.
- `test_featurize.py` covers constructor None, copy, set/clear, persistence and fit/transform.
  The fitted model UID differed after reload before the change. All three UID regressions passed
  with one locally built wheel on Spark 3.5, 4.0 and 4.1; 4.3 is not a wheel consumer in this matrix.
- `tools/ci/tests/test_pipeline_yaml.py` retains environment isolation but allows user-installed
  packaging. The disabled user site reproduced the import failure. All Linux helper tests passed.
