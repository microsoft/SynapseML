---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 11
round: 5
timestamp: "2026-12-17T10:41:27Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "4cd70dd28b51815075bb762306dcb0db2ecbd4c245ae368865879a44491064fb"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-11-review-5-gemini-4-neon-combined-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected UID-default codegen and runtime bridge changes alongside tests in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 165-190), `core/src/main/python/synapse/ml/core/schema/Utils.py` (lines 190-226), `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala` (line 50), `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` (lines 16-21), `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala` (lines 16-22), and `core/src/test/python/synapsemltest/featurize/test_featurize.py` (lines 17-29).
- [x] Audited Fabric snapshot isolation and SBT version resolution coverage in `project/ReleaseVersion.scala`, `project/build.scala`, and `scripts/release/test_release_version.py`; verified positive cases, `BuildUtils.pythonizedVersion`, `mayOverwrite`, 17 invalid snapshot ID cases, and release-tag precedence.
- [x] Audited CI pipeline assertions and Bash script tests in `pipeline.yaml` and `tools/ci/tests/test_pipeline_yaml.py`, covering `FabricE2E` `SYNAPSEML_FABRIC_SNAPSHOT_ID` scoping and evidence capture, `InternalCompat` single-wheel selection, and `check_oss_python` version and shadowed-helper checks across release, port, and snapshot version formats.
- [x] Audited docgen HTML style stripping and website example/install suites in `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`; verified regex branch coverage, real `WebsiteChannel` notebook conversion, Docusaurus link resolution, Python compilation of MLflow snippets, and `docs` vs `website/versioned_docs/version-1.2.1` parity.
- [x] Verified review relied only on source/test inspection and driver-supplied validation evidence without running commands or editing files.

## Issues

### Issue 1: Python UID-default test exercises only private round-trip helpers
- **Severity**: Medium
- **File**: `core/src/test/python/synapsemltest/featurize/test_featurize.py`
- **Line(s)**: 17-29
- **Description**: `test_model_uid_default_survives_java_round_trip` invokes only private `_transfer_params_to_java` and `_from_java` helpers on one stage with an explicit `outputCol` override. The test omits public `write().save()` and `load()` persistence, `copy()`, round-tripping an unset UID default, and the `java_obj` constructor path used by `Estimator._create_model`.
- **Risk**: `ComplexParamsMixin._set_uid_default` and `_transfer_params_from_java` refresh UID defaults specifically when persistence replaces the Java stage. Because CI runs no committed persistence or `copy()` check for UID defaults, regressions in `load()`, `copy()`, or unset `DefaultParamsWritable` defaults escape automated Python test suites.
- **Suggested Fix**: Extend `core/src/test/python/synapsemltest/featurize/test_featurize.py` to test `write().save()` and `load()`, `copy()`, unset UID-default round-trips, and fitted model creation via `ValueIndexer.fit()` (or `java_obj=`). Add a persistence check on a `DefaultParamsWritable` stage with a UID default (such as `Explode`) to verify `load()` refreshes unset defaults without `clear()`.

### Issue 2: Scala codegen test omits positive assertions for generated UID-default code
- **Severity**: Low
- **File**: `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`
- **Line(s)**: 16-21
- **Description**: The test asserts only that `pyInitFunc()` matches across two UIDs, excludes `"stage_one_output"`, and contains `self._setDefault(inputCol="input")`. Neither `WrappableTests.scala` nor `OpenAIChatCompletionToolsSuite.scala` asserts that `pyParamArg` emits `outputCol=None` or that `pyParamDefault` emits `self._set_uid_default("outputCol")`.
- **Risk**: A codegen regression that drops UID-derived defaults from `pyParamDefault` (returning `None`) or renders an incorrect fallback argument in `pyParamArg` passes Scala unit tests undetected.
- **Suggested Fix**: Assert in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` that `first` contains `outputCol=None` and `self._set_uid_default("outputCol")`, and verify `pySetParamsFunc()` also renders `outputCol=None`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driving-agent resolution
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driving-agent resolution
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
