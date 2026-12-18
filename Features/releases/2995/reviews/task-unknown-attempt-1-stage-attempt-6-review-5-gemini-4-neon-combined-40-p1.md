---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 6
round: 5
timestamp: "2026-12-17T10:42:10Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "9fe26c653694ded0f56b2f8ca56ef3613693bb12f8c1ba8543277a002af4f176"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-6-review-5-gemini-4-neon-combined-40-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected runtime UID default code and tests across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Inspected Fabric snapshot isolation and InternalCompat OSS wheel verification across `project/ReleaseVersion.scala`, `project/build.scala`, `scripts/release/test_release_version.py`, `pipeline.yaml`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected HTML style stripping and website/docgen test suites across `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `.github/workflows/website-deploy.yml`, and `.github/workflows/pr-validation.yml`.
- [x] Verified branch-integration scope (`spark4.0` pre-bump sync preserving `1.2.0` published references, `next` local Docker guide, and exact upstream exporter behavior) and reviewed supplied local validation evidence without claiming command execution.

## Issues

### Issue 1: WrappableTests does not assert emitted UID-default constructor signature or hook
- **Severity**: Low
- **File**: core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala
- **Line(s)**: 16-21
- **Description**: The test verifies that `ValueIndexerModel.pyInitFunc()` produces identical output for two UIDs, omits `stage_one_output`, and keeps `self._setDefault(inputCol="input")`. It does not assert that `pyInitFunc()` emits `outputCol=None` or `self._set_uid_default("outputCol")`.
- **Risk**: Removing or altering the `isUidDefault` branch in `Wrappable.pyParamDefault` (`core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, line 182) emits `self._setDefault(outputCol=None)` or drops default registration while `WrappableTests` and `OpenAIChatCompletionToolsSuite` still pass. Scala-only unit runs miss that regression until full codegen and PySpark tests run.
- **Suggested Fix**: Add assertions in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` verifying that `first` contains `outputCol=None` and `self._set_uid_default("outputCol")`.

### Issue 2: InternalCompat helper test disables user site-packages while importing third-party packaging
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1207-1220
- **Description**: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` invokes `sys.executable` with `-E -s -B` to execute `check_oss_python` from `pipeline.yaml`. The `check_oss_python` script imports `packaging.version.Version`, which is a third-party dependency of `pytest`. The `-s` flag excludes user site-packages from `sys.path`.
- **Risk**: On POSIX environments where `pip` installs `pytest` and `packaging` into user site-packages without a system `python3-packaging` package (matching non-root `python3 -m pip install` in `pipeline.yaml` `CIHelpers`), the subprocess fails with `ModuleNotFoundError` for `packaging` even though `pytest` runs cleanly.
- **Suggested Fix**: Remove `-s` from the wrapper on line 1207 so the subprocess uses `-E -B`. The `tmp_path` working directory stays at `sys.path[0]` and shadows installed `synapseml` packages and distribution metadata.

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
