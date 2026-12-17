---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 4
timestamp: "2026-12-17T09:59:25Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "b6a913a09be75a53548f4f827d596b93a3659762d74972c8023d2b5219baeee0"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-5-review-4-gemini-4-neon-ship-40-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala`, `build.sbt`, `sonatype.sbt`, `project/build.scala`, and `scripts/release/test_release_version.py`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` strict regex validation (`[1-9][0-9]*-[1-9][0-9]*`), `-SNAPSHOT` suffix stripping, `SYNAPSEML_RELEASE_TAG` precedence, `BuildUtils.pythonizedVersion`, `mayOverwrite`, and preserved Spark 4.0.1 / Scala 2.13.16 / Python 3.12.11 runtime pins.
- [x] Inspected `pipeline.yaml`, `project/CodegenPlugin.scala`, `tools/ci/get_python_version.sh`, and `tools/ci/tests/test_pipeline_yaml.py`; verified `FabricE2E` stays disabled (`condition: false`), `InternalCompat` builds one candidate wheel in a minimal `synapseml` conda environment and verifies PEP 440 version equality and `Utils.py` bytes via `check_oss_python`, and identified Windows portability defects in two new Bash tests in `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, and `.github/workflows/website-deploy.yml`; verified exact upstream exporter preservation, style stripping on markdown cells and `text/html` outputs without altering code cells, and `tools/docgen` dependency installation before conversion and `npm test`.
- [x] Inspected modified notebooks, quick examples, Docker guides, `.NET` historical pages, `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`; verified `FlattenBatch` + 0-based `get(..., 0)` and 1-based `try_element_at(..., 1)` indexing, `SAR` `"jaccard"` and `FormOntologyLearner` / `GetCustomModel` / `HuggingFaceCausalLMTransform` API matches, relative Markdown links and anchors, preserved `1.2.0` / `1.2.0-spark4.0` published references, and `github/codeql-action` v4.39.6 SHA pins.

## Issues

### Issue 1: New Internal Python Bash tests fail on Windows
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1081-1128, 1146-1185
- **Description**: Two new Internal Python tests invoke `subprocess.run(["bash", "-c", ...])` without a `@pytest.mark.skipif(os.name != "posix", ...)` guard. In `test_internal_python_installs_one_candidate_wheel_before_packaging`, line 1104 creates a symlink with `symlink_to`, and line 1124 compares `wheel.relative_to(tmp_path)` against Bash glob output. On Windows, `wheel.relative_to(tmp_path)` uses backslashes, while Bash globbing outputs forward slashes. In `test_internal_python_rejects_a_stale_version_or_shadowed_helper`, line 1176 substitutes Windows `str(tmp_path)` directly into the Bash command. The five earlier Bash tests in this file and all symlink tests in `tools/ci/tests/` skip non-POSIX hosts.
- **Risk**: Local `pytest tools/ci/tests/test_pipeline_yaml.py` runs fail on Windows. Line 1104 raises `OSError` without symlink privileges, line 1124 fails the substring assertion even under Git Bash, and line 1176 fails when `bash` is absent or resolves to WSL.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="Internal Python pipeline scripts require Bash")` to both tests. Replace `wheel.relative_to(tmp_path)` at line 1124 with `wheel.relative_to(tmp_path).as_posix()`. Replace `str(tmp_path)` at line 1176 with `tmp_path.as_posix()`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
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
