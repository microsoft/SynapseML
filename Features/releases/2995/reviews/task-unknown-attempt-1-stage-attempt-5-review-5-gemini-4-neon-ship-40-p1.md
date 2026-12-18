---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 5
timestamp: "2026-12-17T09:58:48Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "7c9dd70a5540fe09c9846526f9dc9437ae60293fd1a687fe6d38e8c3c3fe519d"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-5-review-5-gemini-4-neon-ship-40-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, and `scripts/release/test_release_version.py`; verified Fabric snapshot isolation, 17 invalid `SYNAPSEML_FABRIC_SNAPSHOT_ID` rejections, release-tag precedence, `pythonizedVersion`, and `mayOverwrite` coverage.
- [x] Inspected `pipeline.yaml` and `tools/ci/tests/test_pipeline_yaml.py` for `FabricE2E` snapshot scoping (lines 487-501, 709-721, 949-1033) and both new `InternalCompat` Python wheel and import-guard tests (lines 1081-1129, 1151-1187).
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`; verified exact upstream master exporter integration and rendered-HTML vs code/output preservation coverage.
- [x] Inspected `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `README.md`, and modified docs/notebooks; confirmed release link, SAR, MLflow compile, Content Understanding, Docker tab, and Binder assertions match the Spark 4.0 pre-bump scope.
- [x] Reviewed caller-supplied local validation evidence (61 Node 24 PR-preview tests, 131 pipeline/SBT/website helper checks, and real 1.2.1 import checks); no commands were executed during this read-only review.

## Issues

### Issue 1: Wheel-install test drops `conda create`, flattens `sbt` args, and skips failure diagnostics
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1081-1129
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` drops `conda create` in its shell stub (line 1098), flattens `sbt` arguments with `$*` (line 1099), and asserts only `returncode != 0` on lines 1117 and 1129. The test does not verify `conda create` arguments, `steps[index]["workingDirectory"]`, or unset `OSS_VERSION` handling.
- **Risk**: Regressions in conda builder creation, `sbt` argument quoting, `workingDirectory` selection, or the missing-`OSS_VERSION` guard pass unnoticed. Any unrelated early Bash error satisfies both wheel-count failure assertions.
- **Suggested Fix**: Record `conda create` calls in the stub and assert `-n synapseml`, `-c conda-forge`, `python=3.13`, `setuptools`, and `wheel`. Print `sbt` arguments with explicit delimiters (`printf '[%s]' "$@"`) and assert two separate arguments. Assert `steps[index]["workingDirectory"] == "$(Build.SourcesDirectory)"`. Assert `Expected one OSS wheel` in `stderr` and no `pip install` call in `stdout` for both the zero-wheel and two-wheel runs. Add a negative run with `OSS_VERSION` unset.

### Issue 2: Import-guard test omits PR `-SNAPSHOT` versions, skips `stderr` checks, and relies on bare `python`
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1151-1187
- **Description**: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` tests only a single-hyphen version (`1.2.1-spark4.1`) against `check_oss_python()`. In `pipeline.yaml`, `InternalCompat` runs only on PR builds, where `OSS_VERSION` is a multi-hyphen `-SNAPSHOT` string (for example, `1.2.0-spark4.0-5-abcdef12-SNAPSHOT`). Both negative assertions on lines 1185 and 1187 check only `returncode != 0`, and the script calls bare `python` from `PATH` instead of `sys.executable`.
- **Risk**: A regression in PEP 440 normalization of multi-hyphen `-SNAPSHOT` versions escapes CI helper tests. Any unrelated exception in the negative runs passes without triggering the intended guard message. Running `python3 -m pytest` inside an unactivated virtual environment invokes the wrong `python` binary or fails on missing `packaging`.
- **Suggested Fix**: Add passing and stale-version cases using a multi-hyphen `-SNAPSHOT` `OSS_VERSION` paired with `BuildUtils.pythonizedVersion` metadata (for example, `1.2.0+spark4.0.5.abcdef12.snapshot`). Assert `Verified SynapseML` in `stdout` on passing runs and `Internal must import the OSS candidate` in `stderr` on both failing runs. Shim `python` to `shlex.quote(sys.executable)` in the Bash invocation.

### Issue 3: New `InternalCompat` Bash tests fail on Windows hosts
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1081-1129, 1151-1187
- **Description**: Both `test_internal_python_installs_one_candidate_wheel_before_packaging` and `test_internal_python_rejects_a_stale_version_or_shadowed_helper` omit the `@pytest.mark.skipif(os.name != "posix", ...)` guard used by the other Bash tests in this file (lines 733, 763, 779, 900, and 949). Line 1104 calls `symlink_to(...)`, line 1125 formats `wheel.relative_to(tmp_path)` with OS-native separators instead of POSIX slashes, and line 1176 substitutes raw Windows `str(tmp_path)` into a double-quoted Bash string.
- **Risk**: Local `pytest` runs on Windows fail with symlink privilege errors (`WinError 1314`), path separator mismatches against Bash glob output, and mangled backslash paths.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both tests. Replace `symlink_to(...)` with `shutil.copy(...)` and use `wheel.relative_to(tmp_path).as_posix()` on line 1125.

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

The original verdict above applies to tree `4b5a690fb00a1d69f870cf570be9f1a13111cd12`. All InternalCompat findings in this report
are addressed locally in `697e3373c841e774e9e86e01052a137a0cb5a0de`; no commit, CI, or release approval is implied.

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
