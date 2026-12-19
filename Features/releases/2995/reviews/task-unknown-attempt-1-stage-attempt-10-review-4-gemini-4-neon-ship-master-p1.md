---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 4
timestamp: "2026-12-17T09:59:07Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "5ba09576ad1803dcbb2f0d84d55bd646b7a44de739763b5bc92123fd0a778268"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-4-gemini-4-neon-ship-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `project/ReleaseVersion.scala`, `project/build.scala`, `pipeline.yaml` (`FabricE2E`), `templates/publish.yml`, `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, and `scripts/release/test_release_version.py`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, `-fabric-<id>-SNAPSHOT` resolution, PEP 440 local version conversion, `mayOverwrite` behavior, and release-tag precedence.
- [x] Traced `pipeline.yaml` (`InternalCompat` lines 1884-1904 and 2044-2090), `build.sbt` (`packageSynapseML`), `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegen.scala`, and `tools/ci/tests/test_pipeline_yaml.py`; confirmed wheel build/install logic and `check_oss_python` PEP 440 normalization, and identified two defects in the new `InternalCompat` tests.
- [x] Verified `tools/ci/tests/test_website_doctest.py`, `tools/docgen/docgen/website_markdown.py`, `website/test/notebookCode.test.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `website/src/pages/index.js`, and `website/src/theme/DocumentationTable/index.js` line by line for regex, AST, URL, and metadata correctness.
- [x] Audited `README.md`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `start`, `tools/docker/{demo,minimal}/`, `tools/helm/zeppelin/zeppelin-env.sh`, updated `docs/` guides and notebooks (verified against `SAR.scala`, `FormRecognizer.scala`, and `FormOntologyLearner.scala`), and the Part 1 `website/versioned_docs/version-1.2.1/` directories for version consistency and export preservation.

## Issues

### Issue 1: PEP 420 regular-package precedence and bare PATH python break the InternalCompat import-check test
- **Severity**: Medium
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: 1157-1193
- **Description**: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` creates `tmp_path/synapse/ml/core/schema/Utils.py` without `__init__.py` files in any parent directory. The real `synapseml` wheel installs regular packages with `__init__.py` at `synapse/ml/core/__init__.py` and `synapse/ml/core/schema/__init__.py` (from `core/src/main/python/synapse/ml/core/` and `PyCodegen.makeInitFiles`). Under PEP 420, Python resolves a regular package in `site-packages` ahead of a namespace directory earlier on `sys.path`. In addition, line 1182 runs bare `python` from `PATH` instead of `sys.executable`.
- **Risk**: When `synapseml` is installed in the test environment, `from synapse.ml.core.schema import Utils` loads `Utils.py` from `site-packages` instead of `tmp_path`. The byte comparison against `source` fails on the valid `run("1.2.1-spark4.1")` call and fails `pytest`. When `pytest` runs from `python3` or a virtual environment without a matching `python` on `PATH`, the test invokes the wrong interpreter or fails with a missing executable or missing `packaging` module.
- **Suggested Fix**: Create empty `__init__.py` files in `tmp_path/synapse`, `tmp_path/synapse/ml`, `tmp_path/synapse/ml/core`, and `tmp_path/synapse/ml/core/schema` so `tmp_path` shadows any installed `synapseml` package. Prepend a shell function `python() { <quoted sys.executable> "$@"; }` to the Bash command so `check_oss_python` uses the active `pytest` interpreter.

### Issue 2: New InternalCompat Bash tests omit the POSIX skip guard and use POSIX-only path assumptions
- **Severity**: Medium
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: 1087-1135, 1157-1193
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` and `test_internal_python_rejects_a_stale_version_or_shadowed_helper` invoke `subprocess.run(["bash", "-c", ...])` without `@pytest.mark.skipif(os.name != "posix", ...)`. All five earlier Bash tests in this file (lines 739, 769, 785, 906, and 955) include that guard. In `test_internal_python_installs_one_candidate_wheel_before_packaging`, line 1110 calls `Path.symlink_to`, and line 1131 compares Bash glob output (forward slashes) against `wheel.relative_to(tmp_path)` (backslashes on Windows). In `test_internal_python_rejects_a_stale_version_or_shadowed_helper`, line 1182 substitutes raw `str(tmp_path)` into a double-quoted Bash string.
- **Risk**: Running `python -m pytest tools/ci/tests/test_pipeline_yaml.py` on Windows fails. Hosts without `bash` raise `FileNotFoundError`. Windows hosts with Git Bash fail on `symlink_to` without symlink privileges (`WinError 1314`) and fail line 1131 because `wheel.relative_to(tmp_path)` formats backslashes while Bash outputs forward slashes. Unescaped Windows paths inside double-quoted Bash strings break backslash handling or path resolution across shells.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both tests. Replace `wheel.relative_to(tmp_path)` on line 1131 with `wheel.relative_to(tmp_path).as_posix()`. Replace `symlink_to` on line 1110 with `shutil.copyfile`, and pass `tmp_path` via a positional shell argument instead of raw string interpolation inside double quotes.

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
