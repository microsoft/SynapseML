---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 5
timestamp: "2026-12-17T09:58:21Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "75894510bc8c6cb0b8ca7f9a5d9d9606b7f08658b9ef60ae4fac970d3a798c56"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-5-gemini-4-neon-ship-41-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `pipeline.yaml` (`FabricE2E` lines 604 and 721, `InternalCompat` lines 1895-1915 and 2055-2102, `CIHelpers` lines 120-135) alongside `tools/ci/tests/test_pipeline_yaml.py` (lines 487-502, 1033-1127, 1165-1272) and `core/src/main/python/synapse/ml/core/` package layout.
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, `sonatype.sbt`, and `scripts/release/test_release_version.py`; verified full branch coverage for `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, isolation suffixing, `pythonizedVersion`, `mayOverwrite`, and `SYNAPSEML_RELEASE_TAG` precedence.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, and `.github/workflows/website-deploy.yml`; verified unit and end-to-end coverage of HTML style stripping and code-cell preservation.
- [x] Inspected `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `README.md`, and updated documentation under `docs/`; verified assertions for Overview link resolution, footer API links, Docker local-build guidance under `next`, Binder launchers, SAR `jaccard`, MLflow Python compilation, and `ContentUnderstanding` `DocTable` links.
- [x] Reviewed caller-supplied local validation evidence (61 Node 24 PR-preview tests, 131 pipeline/SBT/website helper checks, three-runtime import checks); no commands were executed in this read-only review.

## Issues

### Issue 1: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` lacks package and interpreter isolation
- **Severity**: Medium
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: `1235-1272`
- **Description**: The test creates `tmp_path/synapse/ml/core/schema/Utils.py` without `__init__.py` files in `core` and `core/schema`. In SynapseML, `core/src/main/python/synapse/ml/core/__init__.py` and `core/src/main/python/synapse/ml/core/schema/__init__.py` define regular packages. Under PEP 420, Python selects a regular package over a namespace directory even when `tmp_path` appears first on `sys.path`. The test also inherits `PYTHONPATH` from `os.environ`, invokes bare `python` instead of `sys.executable`, and omits the `os.name != "posix"` skip guard used on lines 817-1033 in this file.
- **Risk**: Running pytest inside an environment that installs `synapseml` or sets `PYTHONPATH` causes `check_oss_python` to import the external `Utils.py` and fail the valid `1.2.1-spark4.1` assertion. Running pytest where `python` is absent or points to a different interpreter without `packaging` breaks the test. Running on Windows breaks the Bash path interpolation.
- **Suggested Fix**: Write empty `__init__.py` files in `tmp_path/synapse/ml/core` and `tmp_path/synapse/ml/core/schema`. Remove `PYTHONPATH` from the subprocess environment and set `PYTHONNOUSERSITE=1`. Define a Bash `python` shim that delegates to `sys.executable` (or prepend `Path(sys.executable).parent` to `PATH`). Add `@pytest.mark.skipif(os.name != "posix", reason="Internal Python pipeline scripts require Bash")`.

### Issue 2: `test_internal_python_installs_one_candidate_wheel_before_packaging` drops `conda create` arguments, skips guard branches, and breaks on Windows
- **Severity**: Medium
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: `1165-1214`
- **Description**: The `conda` shell stub records only `conda activate` and discards `conda create` and `conda shell.bash hook` without output or assertions. The test does not assert `workingDirectory` (`$(Build.SourcesDirectory)`), does not test unset or empty `OSS_VERSION`, and does not test the `[ ! -f "${wheels[0]}" ]` non-file guard. The zero-wheel and two-wheel negative assertions check only `returncode != 0` and ignore `stderr`. The test also calls `Path.symlink_to`, compares `wheel.relative_to(tmp_path)` against Bash forward-slash glob output, and omits `@pytest.mark.skipif(os.name != "posix", ...)`.
- **Risk**: Regressions in `pipeline.yaml` (lines 1897-1912) that drop `setuptools` or `wheel`, target the wrong Conda environment, break `get_python_version.sh` argument wiring, change `workingDirectory`, or fail for unrelated reasons pass this test undetected. Non-POSIX test runs fail on symlink creation and path separator mismatch.
- **Suggested Fix**: Echo `conda $*` for `create` and `shell.bash` in the mock and assert `conda create --yes -n synapseml -c conda-forge python=3.13 setuptools wheel` runs before `sbt`. Assert `steps[index]["workingDirectory"] == "$(Build.SourcesDirectory)"`. Assert `"Expected one OSS wheel for 1.2.1-spark4.1, found 0"` and `"found 2"` in `stderr`. Add negative cases for empty `OSS_VERSION` and a directory matching `synapseml-*.whl`. Add `@pytest.mark.skipif(os.name != "posix", reason="Internal Python pipeline scripts require Bash")`, or replace `symlink_to` with `shutil.copyfile` and use `.as_posix()`.

### Issue 3: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` omits PR `-SNAPSHOT` and hyphenless version normalization cases and stderr assertions
- **Severity**: Low
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: `1248-1272`
- **Description**: In `pipeline.yaml` (line 2064), `check_oss_python` normalizes `OSS_VERSION` with `Version(os.environ["OSS_VERSION"].replace("-", "+", 1))` against wheel metadata formatted by `BuildUtils.pythonizedVersion`. Non-release `InternalCompat` PR builds produce multi-hyphen uppercase snapshot versions such as `1.2.0-spark4.1-12-abcdef12-SNAPSHOT` (wheel metadata `1.2.0+spark4.1.12.abcdef12.snapshot`), and `master` releases produce hyphenless versions such as `1.2.1`. The test exercises only `1.2.1-spark4.1` and checks only `returncode != 0` on negative cases without asserting `stderr` diagnostics.
- **Risk**: Changes to `check_oss_python` version parsing that break PR snapshot normalization or hyphenless `master` versions escape unit test detection. Unexpected runtime errors in negative runs satisfy `returncode != 0` without verifying the rejection guard.
- **Suggested Fix**: Parametrize the test over a multi-hyphen `-SNAPSHOT` version (with `pythonizedVersion` metadata), a port release version (`1.2.1-spark4.1`), and a hyphenless release version (`1.2.1`). Assert `"Verified SynapseML"` in `stdout` for passing runs and `"Internal must import the OSS candidate"` in `stderr` for both mismatch and shadowed-helper failures.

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

The original verdict above applies to tree `294d6cd71d2bcd54b3c3f4cc4b95d824880b3fa1`. All InternalCompat findings in this report
are addressed locally in `30afff0f6306dd893a8dca5483bde4c044c5d1d2`; no commit, CI, or release approval is implied.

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
