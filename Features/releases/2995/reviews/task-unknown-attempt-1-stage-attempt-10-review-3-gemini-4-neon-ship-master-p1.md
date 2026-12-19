---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 3
timestamp: "2026-12-17T10:07:40Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "a4d3dd71da863c415f84e36010f9f2ffab9f4eb4763795c50b9b207fe1881fd6"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-3-gemini-4-neon-ship-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read-only source inspection performed on `project/ReleaseVersion.scala`, `pipeline.yaml` (`FabricE2E`, lines 580-770), `templates/publish.yml`, `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricOperations.scala`, and `scripts/release/test_release_version.py`; verified strict positive-integer validation (`[1-9][0-9]*-[1-9][0-9]*`), fail-closed rejection of empty or unexpanded macro values, release-tag precedence, and consistent `BuildInfo.version` propagation across Maven upload, `.m2` hashing, and Fabric job coordinates.
- [x] Read-only source inspection performed on `pipeline.yaml` (`CIHelpers`, lines 117-133; `InternalCompat`, lines 1650-2095), `build.sbt`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, and `tools/ci/tests/test_pipeline_yaml.py`; verified PEP 440 equivalence between `BuildUtils.pythonizedVersion` and `OSS_VERSION.replace("-", "+", 1)`, single-wheel cardinality enforcement, minimal `synapseml` builder conda environment compatibility with `packageSynapseML`, and identified two robustness defects in the new Bash-executing tests.
- [x] Read-only source inspection performed on `.github/workflows/website-deploy.yml`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, `tools/ci/tests/test_website_doctest.py`, `README.md`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `docs/`, `website/versioned_docs/version-1.2.1/`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/form/FormRecognizer.scala`; verified version consistency, API symbol links, notebook code preservation checks, and no newly introduced failure modes.
- [ ] No tests or commands were executed in this review pass (read-only lens; validation relies on source inspection and caller-supplied evidence).

## Issues

### Issue 1: Missing POSIX skip guards and Windows-incompatible paths in InternalCompat Bash tests
- **Severity**: Medium
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: 1087-1137, 1152-1193
- **Description**: Both new `InternalCompat` tests execute `bash -c` without the `@pytest.mark.skipif(os.name != "posix", ...)` decorator that guards the other Bash pipeline tests at lines 739, 769, 785, 906, and 955. Line 1110 calls `Path.symlink_to()`, which raises `OSError` (`WinError 1314`) on Windows hosts without symlink privileges. Line 1132 compares `wheel.relative_to(tmp_path)` (backslash-separated on Windows) against forward-slash Bash glob output. Line 1181 inserts `str(tmp_path)` with Windows backslashes into a double-quoted Bash argument.
- **Risk**: Running `pytest` on `tools/ci/tests/test_pipeline_yaml.py` fails on Windows developer environments even when Bash is installed, while the existing Bash pipeline tests skip cleanly.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both test functions. Replace `wheel.relative_to(tmp_path)` with `wheel.relative_to(tmp_path).as_posix()` at line 1132 and `str(tmp_path)` with `tmp_path.as_posix()` at line 1181.

### Issue 2: `check_oss_python` test invokes bare `python` instead of `sys.executable`
- **Severity**: Medium
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: 1180-1187
- **Description**: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` runs `check_oss_python` through `bash -c` with an unmodified `os.environ`. The inline script invokes bare `python` rather than `sys.executable`. In `pipeline.yaml` (`CIHelpers`, lines 124-129), CI installs dependencies and runs `pytest` with `python3 -m pytest` without activating conda or requiring a `python` binary on `PATH`. On POSIX hosts without `python` on `PATH`, or when `pytest` runs from an unactivated virtual environment whose `python3` differs from system `python`, `bash` exits with status 127 or runs an interpreter that lacks the `packaging` module.
- **Risk**: The `CIHelpers` job and local `python3 -m pytest` runs fail with `python: command not found` or `ModuleNotFoundError` for `packaging`, even when the active test interpreter has all required dependencies.
- **Suggested Fix**: Import `sys` and bind `python` to `sys.executable` in the Bash test harness before invoking `check_oss_python` (prepend `python() { "$TEST_PYTHON" "$@"; }` and pass `"TEST_PYTHON": sys.executable` in `env`). Assert that `stderr` contains the candidate mismatch message on the negative checks at lines 1191 and 1193.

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
