---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 6
timestamp: "2026-12-17T09:56:14Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "cf123f6f48e8d9c761d2600a9c275ceebb312b063b136c9cc527ffff6c347d4d"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-6-gemini-4-neon-ship-41-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified performance and regex safety of `tools/docgen/docgen/website_markdown.py` and `tools/docgen/docgen/channels.py` against `tools/ci/tests/test_website_doctest.py` and `website/test/notebookCode.test.js`; confirmed exact upstream `master` exporter preservation and minimal `synapseml` builder conda environment usage against `project/CondaPlugin.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, and `build.sbt`.
- [x] Verified observability and naming clarity in `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, `pipeline.yaml` (`FabricE2E` `SYNAPSEML_FABRIC_SNAPSHOT_ID` / `fabric_snapshot_id` metadata and `InternalCompat` wheel/import checks), and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Verified Docker documentation accuracy in `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, and `website/src/pages/index.js` against `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, and `website/test/installDocs.test.js`, including intentional retention of the `docs/next/Reference/Docker%20Setup` link before the `1.2.1` bump.
- [x] Verified notebook and API reference documentation accuracy across `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `docs/Get Started/Set up Cognitive Services.ipynb`, `docs/Overview.md`, `docs/Reference/Developer Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Use with MLFlow/Overview.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, and `docs/Quick Examples/transformers/cognitive/*.md` against `core/src/main/python/synapse/ml/core/platform/Platform.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/AzMapsSearchSchemas.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/form/FormOntologyLearner.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstanding.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`, `website/src/theme/DocumentationTable/index.js`, `website/docusaurus.config.js`, and `website/test/guideExamples.test.js`.
- [x] Verified consistent GitHub Actions SHA pins (`v4.39.6`) in `.github/workflows/codeql.yml` and `.github/workflows/scorecards.yml` and confirmed no version bump or premature `website/test/published-spark-ports.lock` edit occurred in this sync.
- [x] Reviewed supplied local validation evidence without claiming local test execution (61 Node 24 PR-preview tests, 131 pipeline/SBT version/website helper checks, import check across three runtimes, and converted-notebook previews; no live release or publisher tests).

## Issues

### Issue 1: Incomplete failure diagnostics in InternalCompat Python candidate checks
- **Severity**: Low
- **File**: pipeline.yaml
- **Line(s)**: 1905-1908, 2055-2068
- **Description**: The `check_oss_python` function evaluates both `version("synapseml")` and `Path(Utils.__file__).read_bytes()` against the expected OSS candidate. When either check fails, line 2067 raises `SystemExit` with only the expected version. The message omits the installed version, the imported `Utils.__file__` path, and which condition failed. In the `Install OSS wheel for Internal Python` step, line 1906 prints only the matched wheel count and omits the matched filenames when the glob matches multiple files.
- **Risk**: CI logs hide whether a failure comes from stale package metadata, a shadowed `Utils.py` module on `sys.path`, or extra wheels in the output directory. Engineers spend an extra CI cycle to inspect the environment and isolate the root cause.
- **Suggested Fix**: Store `installed = version("synapseml")` and compare both conditions explicitly in `check_oss_python`. Include the expected version, the installed version, `Utils.__file__`, and whether `Utils.py` bytes matched in the `SystemExit` message. Print `${wheels[*]}` in the line 1906 error message when the wheel glob does not match exactly one file.

### Issue 2: New InternalCompat Bash unit tests break on Windows hosts
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1165-1213, 1235-1273
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` and `test_internal_python_rejects_a_stale_version_or_shadowed_helper` invoke `bash -c` without the `@pytest.mark.skipif(os.name != "posix", ...)` decorator used by the other Bash pipeline tests at lines 817, 847, 863, 984, and 1033. Line 1188 creates a symlink with `Path.symlink_to`, which fails on Windows without symlink privileges. Line 1209 compares Bash forward-slash output against `wheel.relative_to(tmp_path)` without `.as_posix()`, and line 1260 injects `str(tmp_path)` instead of `tmp_path.as_posix()`.
- **Risk**: Running `pytest tools/ci/tests/test_pipeline_yaml.py` on a native Windows checkout fails with privilege errors or path-separator mismatches instead of skipping Bash-only tests cleanly.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both tests. Use `wheel.relative_to(tmp_path).as_posix()` on line 1209 and `tmp_path.as_posix()` on line 1260. Replace the symlink at line 1188 with `shutil.copy2` or keep the test POSIX-guarded.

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
