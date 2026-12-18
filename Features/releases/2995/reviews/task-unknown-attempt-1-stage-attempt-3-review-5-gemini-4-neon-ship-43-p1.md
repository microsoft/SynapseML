---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 5
timestamp: "2026-12-17T10:02:51Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "57b36f6f4867f205c2afb9936b6e16015783ccb64453012c8e4fd46c80fe1bbe"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-5-gemini-4-neon-ship-43-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `pipeline.yaml` (`InternalCompat` wheel build lines 1895-1917, `check_oss_python` lines 2054-2070, `FabricE2E` `SYNAPSEML_FABRIC_SNAPSHOT_ID` lines 606 and 723, `Release` `EsrpRelease@14` and `AGENT_USE_NODE24` lines 838 and 979) alongside `tools/ci/tests/test_pipeline_yaml.py`, `sonatype.sbt` (line 46), and `project/build.scala` (`BuildUtils.pythonizedVersion`, lines 26-36).
- [x] Inspected `scripts/release/release_ops.py` and `scripts/release/test_release_ops.py` (legacy OSS Maven ledger migration for `status`/`resume`/`adopt`/`evidence`, omitted `repository.name`, and `_retry` publisher scope) plus `scripts/release/release_config.py` and `scripts/release/test_release_config.py` (iterative depth check and UTF-16/UTF-32/BOM `strict_json` tests).
- [x] Inspected `project/ReleaseVersion.scala` and `scripts/release/test_release_version.py` (`SYNAPSEML_FABRIC_SNAPSHOT_ID` valid/invalid formats, `pythonizedVersion`, `mayOverwrite`, and explicit release tag precedence).
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala` and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py` (single `.py`/`.pyi` setter, URL derivation/copy/transfer, invalid `None`/`42` rejection with `assert_no_jvm_calls`, and load/update/save/load persistence).
- [x] Inspected `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/__init__.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `scripts/bump-version.py`, and `scripts/test_bump_version.py`, and reconciled them against the caller-supplied validation summary (no commands executed during this read-only review).

## Issues

### Issue 1: InternalCompat wheel-install test mocks discard conda creation, flatten sbt arguments, and skip missing-version checks
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1229-1261
- **Description**: The test stubs for `Install OSS wheel for Internal Python` hide key script failures. The `conda()` stub ignores every call except `activate`, so it drops `conda create --yes -n synapseml -c conda-forge "python=$python_version" setuptools wheel` and `conda shell.bash hook`. The `sbt()` stub prints `"$*"`, which joins positional arguments with spaces and hides quoting errors in `sbt "set ThisBuild / version := \"$OSS_VERSION\"" packageSynapseML`. The test also omits the unset or empty `OSS_VERSION` guard from `pipeline.yaml` line 1897 and omits `stderr` checks on the zero-wheel and two-wheel failure assertions.
- **Risk**: A regression that deletes `conda create`, drops `setuptools` or `wheel`, passes the wrong Python version, breaks `sbt` argument quoting, or removes the `OSS_VERSION` guard passes `CIHelpers` and fails later in the PR `InternalCompat` Python lane.
- **Suggested Fix**: Record each mocked command `argv` cleanly (for example, write one argument per line or JSON argument arrays to log files in `tmp_path`). Assert the exact `conda create` arguments (including `-n synapseml`, `python=3.13`, `setuptools`, and `wheel`), the `conda shell.bash hook` call, and the exact two-argument `sbt` invocation. Add a test case with `OSS_VERSION` unset or empty, and assert the wheel-count error message in `stderr` for both zero-wheel and two-wheel runs.

### Issue 2: InternalCompat stale-wheel check test omits PR snapshot version normalization and negative stderr assertions
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1298-1319
- **Description**: `InternalCompat` runs only on pull requests, where `sbt-dynver` with `dynverSeparator := "-"` (`sonatype.sbt` line 46) produces multi-hyphen snapshot versions such as `1.2.0-spark4.3-42-1fb63c5e-SNAPSHOT`, and `BuildUtils.pythonizedVersion` (`project/build.scala` lines 26-36) normalizes wheel metadata to `1.2.0+spark4.3.42.1fb63c5e.snapshot`. This test exercises only the single-hyphen release string `1.2.1-spark4.1` against `1.2.1+spark4.1`, where `OSS_VERSION.replace("-", "+", 1)` already equals the metadata string without PEP 440 `Version` normalization. In addition, the stale-version and shadowed-helper assertions on lines 1317 and 1319 check only `returncode != 0` and ignore `stderr`.
- **Risk**: Removing PEP 440 `Version` normalization breaks every real PR `InternalCompat` run while this test still passes. Unrelated crashes such as `ImportError`, `KeyError`, or `InvalidVersion` also satisfy the negative assertions.
- **Suggested Fix**: Add a positive test case with a multi-hyphen PR snapshot `OSS_VERSION` (such as `1.2.0-spark4.3-42-1fb63c5e-SNAPSHOT`) against normalized wheel metadata (`1.2.0+spark4.3.42.1fb63c5e.snapshot`) and a mismatching snapshot negative case. Assert that `stderr` contains `"not a stale installation"` on every negative assertion.

### Issue 3: New InternalCompat Bash tests lack POSIX guards and rely on ambient interpreter, PYTHONPATH, symlinks, and OS path separators
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1213-1261, 1283-1319
- **Description**: Unlike the other Bash-executing tests in `tools/ci/tests/test_pipeline_yaml.py` (lines 865, 895, 911, 1032, and 1081), both new `InternalCompat` tests omit `@pytest.mark.skipif(os.name != "posix", ...)`. `test_internal_python_installs_one_candidate_wheel_before_packaging` calls `symlink_to` (which fails on Windows without symlink privileges) and formats `wheel.relative_to(tmp_path)` with OS-native backslashes while Bash globs emit forward slashes. `test_internal_python_rejects_a_stale_version_or_shadowed_helper` invokes bare `python` inside Bash with inherited `PATH` and `PYTHONPATH` instead of binding `python` to `sys.executable` and clearing `PYTHONPATH`.
- **Risk**: The wheel-install test fails on Windows hosts even when Git Bash is available. The stale-wheel test fails on `python3`-only hosts where `python` is absent or lacks `packaging`, and an ambient `PYTHONPATH` entry shadows `tmp_path/synapse/ml/core/schema/Utils.py`.
- **Suggested Fix**: Mark both Bash tests with `@pytest.mark.skipif(os.name != "posix", reason=...)`, or copy `get_python_version.sh` and compare `wheel.relative_to(tmp_path).as_posix()`. In `test_internal_python_rejects_a_stale_version_or_shadowed_helper`, define a `python()` wrapper that invokes `sys.executable` (or prepend a wrapper directory to `PATH`) and remove `PYTHONPATH` from the subprocess environment.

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

## Driver resolution: combined revision

The original verdict above applies to tree `1fb63c5e0d0d6e81fd818b3c8ae7fdef27724f08`. All InternalCompat findings in this report
are addressed locally in `6de1ddb66ddc3c0c9b9d40362dd54eb4f107dbae`; no commit, CI, or release approval is implied.

- `tools/ci/tests/test_pipeline_yaml.py`: Bash tests now follow the POSIX guard, copy the helper,
  and run the active Python interpreter without ambient Python paths. A regular fixture package
  prevents an installed SynapseML package from overriding the test. Checks cover the working
  directory, builder environment, separate SBT arguments, activation order, missing version,
  missing/duplicate/non-file wheels, plain and port versions, and multi-hyphen PR snapshots.
- `pipeline.yaml`: failed checks now name the wheel matches or the installed version, imported
  module, and specific mismatch. Negative tests check stderr and that invalid inputs do not install.
- Before the fix both Bash tests failed on Windows and all four new diagnostic cases failed on
  Linux. Afterward, `python -m pytest tools/ci/tests/test_pipeline_yaml.py -k test_internal_python`
  passed six Linux cases. Windows passed two portable cases and skipped the four Bash cases.
  Full Linux pipeline, version, website helper and Node preview suites passed without skips.
