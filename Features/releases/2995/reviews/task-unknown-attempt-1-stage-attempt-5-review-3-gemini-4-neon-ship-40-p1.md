---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 3
timestamp: "2026-12-17T09:59:16Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "8f545c880ffa39ae2926ef4a6a93762007612bef3cf6a6970166c69773f1d8f8"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-5-review-3-gemini-4-neon-ship-40-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `pipeline.yaml` (`FabricE2E` lines 587-735 and `InternalCompat` lines 1660-2115), `build.sbt` (lines 155-215), `project/CondaPlugin.scala`, `project/CodegenPlugin.scala`, `project/BlobMavenPlugin.scala`, `sonatype.sbt`, and `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala` for wheel-packaging, version-override, `conda` activation, and snapshot-isolation failure modes.
- [x] Inspected `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, and `templates/publish.yml` for `SYNAPSEML_FABRIC_SNAPSHOT_ID` boundary validation, release-tag precedence, and `-SNAPSHOT` normalization.
- [x] Inspected `tools/ci/tests/test_pipeline_yaml.py` (lines 730-1195) and `.github/workflows/pr-validation.yml` (lines 60-90) and identified missing POSIX guards, Windows path-separator/symlink breakage, and bare `python` lookup in the two new `InternalCompat` tests.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/docusaurus.config.js`, and `website/src/pages/index.js` for style-stripping boundaries, preview/lock behavior, and link resolution within the upstream master exporter scope.
- [x] Inspected updated notebooks, quick examples, Docker guides, and workflows (`Geospatial Services.ipynb`, `Quickstart - Flooding Risk.ipynb`, `Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `Set up Cognitive Services.ipynb`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/{README.md,Dockerfile,init_notebook.py}`, `docs/Quick Examples/transformers/cognitive/_*.md`, `.github/workflows/{codeql,scorecards}.yml`) against backing Spark 4.0 schemas and runtime code (`Geocoders.scala`, `AzMapsSearchSchemas.scala`, `HuggingFaceCausalLMTransform.py`).

## Issues

### Issue 1: New InternalCompat Bash tests fail on Windows and unactivated Python environments
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1081-1130, 1151-1187
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` and `test_internal_python_rejects_a_stale_version_or_shadowed_helper` run `bash -c` without `@pytest.mark.skipif(os.name != "posix", ...)`. Sibling Bash tests in the same file (lines 733, 763, 779, 900, and 949) carry that decorator. Line 1104 calls `Path.symlink_to`, which raises `OSError` on Windows accounts without symlink privileges. Line 1125 matches `{wheel.relative_to(tmp_path)}` against Bash output; on Windows, `Path.relative_to` uses backslashes while Bash glob expansion emits forward slashes. Line 1176 embeds raw `str(tmp_path)` inside Bash double quotes and invokes bare `python` from `PATH` instead of `sys.executable`.
- **Risk**: Local `pytest` runs on Windows fail deterministically instead of skipping POSIX-only Bash tests. On POSIX hosts, `python3 -m pytest` or an unactivated virtual environment fails when `python` is absent from `PATH` or points to an interpreter without `packaging`.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both tests. Replace `wheel.relative_to(tmp_path)` with `wheel.relative_to(tmp_path).as_posix()`. In `test_internal_python_rejects_a_stale_version_or_shadowed_helper`, quote `str(tmp_path)` with `shlex.quote` (or pass it via an environment variable) and define a `python` shell wrapper that executes `sys.executable`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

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
