---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 5
timestamp: "2026-12-17T09:57:41Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "52e3e7a42433c939018d3c0feb4e81f0b33e04dcb0a073379fbf6b8795b98cce"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-5-gemini-4-neon-ship-master-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py` (Fabric snapshot isolation, invalid ID rejection, `mayOverwrite("maven", ...)`, and `FabricE2E` exclusivity).
- [x] Inspected `pipeline.yaml` (`CIHelpers`, `FabricE2E`, `InternalCompat` wheel install and `check_oss_python`), `tools/ci/get_python_version.sh`, `tools/ci/tests/test_python_version.py`, and `tools/ci/tests/test_pipeline_yaml.py` lines 1087-1193.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, and generated `website/versioned_docs/version-1.2.1/Explore Algorithms/Responsible AI/Quickstart - Snow Leopard Detection.md` against its source `.ipynb` (confirmed rendered `<img style=...>` stripping and Python code `<style>` preservation).
- [x] Inspected `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/rSetupDocs.test.js`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`.
- [x] Reviewed caller-supplied local validation evidence (69 Node 24 PR-preview tests, 128 pipeline/SBT/website helper checks, three-runtime 1.2.1 import check); no commands were executed in this read-only review.

## Issues

### Issue 1: Wheel-install test mock discards `conda create` and leaves `workingDirectory`, `OSS_VERSION` guard, and failure output untested
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1087-1135
- **Description**: In `test_internal_python_installs_one_candidate_wheel_before_packaging`, the `conda` shell stub at line 1104 handles only `activate` and silently drops `conda create` and `conda shell.bash hook`. Although lines 1108-1112 write `environment.yml` with `python=3.13` and link `tools/ci/get_python_version.sh`, the test never records or asserts the `conda create --yes -n synapseml -c conda-forge python=3.13 setuptools wheel` call. The test also omits an assertion on `steps[index]["workingDirectory"] == "$(Build.SourcesDirectory)"` and never runs with unset or empty `OSS_VERSION` to exercise `: "${OSS_VERSION:?Missing version from Publish OSS to local Maven}"` (`pipeline.yaml` line 1886). Lines 1123 and 1135 check only `returncode != 0`, without asserting the `Expected one OSS wheel` error in `stderr` or confirming that `pip install` does not execute.
- **Risk**: Regressions that drop `conda create`, remove `setuptools` or `wheel`, target the wrong conda environment, change `workingDirectory` in multi-repo `InternalCompat`, or remove the missing-`OSS_VERSION` guard pass unit tests and fail only in Azure Pipelines.
- **Suggested Fix**: Record all `conda` subcommands in the mock and assert `conda create --yes -n synapseml -c conda-forge python=3.13 setuptools wheel` in `result.stdout`. Assert `steps[index]["workingDirectory"] == "$(Build.SourcesDirectory)"`. Add a negative case with unset `OSS_VERSION` asserting a non-zero exit code and `Missing version from Publish OSS to local Maven` in `stderr`. For the zero-wheel and two-wheel cases, assert `Expected one OSS wheel` in `stderr` and assert `pip install` does not appear in `stdout`.

### Issue 2: `check_oss_python` test omits multi-hyphen `-SNAPSHOT` PR versions, checks no error text, and depends on bare `python` on `PATH`
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1157-1193
- **Description**: `InternalCompat` executes on pull requests where `Publish OSS to local Maven` exports multi-hyphen `-SNAPSHOT` strings (such as `1.2.0-spark4.1-15-6dd5a36d-SNAPSHOT`), while `BuildUtils.pythonizedVersion` (`project/build.scala` lines 25-33) writes lowercase dot-separated metadata (`1.2.0+spark4.1.15.6dd5a36d.snapshot`). `test_internal_python_rejects_a_stale_version_or_shadowed_helper` tests only `"1.2.1-spark4.1"` against `Version: 1.2.1+spark4.1`. Because `.replace("-", "+", 1)` already produces the exact string `"1.2.1+spark4.1"`, the test never exercises `packaging.version.Version` normalization on multi-hyphen `-SNAPSHOT` inputs. In addition, lines 1191 and 1193 assert only `returncode != 0` without checking `stderr` for the expected `Internal must import the OSS candidate` diagnostic, and line 1182 runs bare `python` from `PATH` instead of `sys.executable`.
- **Risk**: A change that breaks PEP 440 normalization of PR `-SNAPSHOT` versions passes this test and fails every `InternalCompat` PR run. Unrelated shell or import errors satisfy the bare `returncode != 0` checks. Running `python3 -m pytest` or an unactivated virtualenv where `python` is missing or lacks `packaging` fails this test for environment reasons.
- **Suggested Fix**: Add a test case with a multi-hyphen `-SNAPSHOT` `OSS_VERSION` (for example, `1.2.1-spark4.1-15-6dd5a36d-SNAPSHOT`) against its `BuildUtils.pythonizedVersion` metadata (`1.2.1+spark4.1.15.6dd5a36d.snapshot`). Assert the expected `Internal must import the OSS candidate` message in `stderr` for both the mismatched-version and shadowed-helper failures. Wrap the bash invocation with a `python()` function forwarding to `shlex.quote(sys.executable)` so the test uses the active test interpreter.

### Issue 3: New Bash-executing pipeline tests omit the POSIX skip guard and fail on Windows paths and symlinks
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1087-1135, 1157-1193
- **Description**: All five existing Bash-executing tests in `tools/ci/tests/test_pipeline_yaml.py` (lines 739, 769, 785, 906, 955) carry `@pytest.mark.skipif(os.name != "posix", ...)`. Both new Bash-executing tests omit that decorator. At line 1110, `test_internal_python_installs_one_candidate_wheel_before_packaging` calls `Path.symlink_to()`, which raises `OSError` (`WinError 1314`) on standard Windows environments without symlink privileges. At line 1131, it compares Bash forward-slash glob output against OS-native `wheel.relative_to(tmp_path)` instead of `.as_posix()`, producing backslashes on Windows. At line 1182, `test_internal_python_rejects_a_stale_version_or_shadowed_helper` interpolates OS-native `str(tmp_path)` into a double-quoted Bash argument.
- **Risk**: Local `pytest tools/ci/tests/test_pipeline_yaml.py` runs fail on Windows workstations even though the rest of the file skips POSIX-only Bash checks cleanly.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both functions, matching the existing Fabric and certificate Bash tests in this file, and use `wheel.relative_to(tmp_path).as_posix()` at line 1131.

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

## Driver resolution: combined revision

The original verdict above applies to tree `7ed3cf3f3e26194fae74c767dad00ed7671d7e98`. All InternalCompat findings in this report
are addressed locally in `bc6e1ffe81714bd6bb2bcc3c471fdfa92c7dd087`; no commit, CI, or release approval is implied.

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
