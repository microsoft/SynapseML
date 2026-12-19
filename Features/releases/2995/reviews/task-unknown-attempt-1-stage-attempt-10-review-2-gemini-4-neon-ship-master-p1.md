---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 2
timestamp: "2026-12-17T09:58:09Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "8d8d9d87914060cdfb0cbf35fe0691e4c65202efee392845b5490205c4694c9c"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-2-gemini-4-neon-ship-master-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified `project/ReleaseVersion.scala`, `build.sbt`, `project/build.scala`, `pipeline.yaml` (`FabricE2E`), and `scripts/release/test_release_version.py`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` stays scoped to `FabricE2E`, enforces `[1-9][0-9]*-[1-9][0-9]*` fail-closed validation, yields `-SNAPSHOT` versions compatible with `ReleaseVersion.mayOverwrite` and `BuildUtils.pythonizedVersion`, and defers to `SYNAPSEML_RELEASE_TAG`.
- [x] Verified `pipeline.yaml` (`InternalCompat`), `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `build.sbt`, and `environment.yml`: `Install OSS wheel for Internal Python` creates the minimal `synapseml` wheel-builder environment, pins `ThisBuild / version` to `$OSS_VERSION`, enforces a single wheel via Scala-version-agnostic glob, and installs it into `synapseml-internal`; `check_oss_python` verifies both PEP 440 metadata version and `core/src/main/python/synapse/ml/core/schema/Utils.py` bytes before fixture generation and after tests.
- [x] Verified `tools/ci/tests/test_pipeline_yaml.py` (lines 739-955, 1087-1193) and `tools/ci/tests/test_sbt_retry.py`: found the two new `InternalCompat` Bash tests omit `@pytest.mark.skipif(os.name != "posix", ...)`, use `Path.symlink_to` and platform-dependent `wheel.relative_to(tmp_path)`, and invoke bare `python` instead of `sys.executable`.
- [x] Verified `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`: `WebsiteChannel` preserves the upstream `MarkdownExporter`, isolates zero-dependency `strip_html_styles` into `website_markdown.py`, and restricts stripping to Markdown HTML and `text/html` cell outputs.
- [x] Verified `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and `scripts/bump-version.py`: version anchors, external footer API `href` links, version-relative Markdown links in `docs/Overview.md`, and default `DocTable` version delegation align with repository conventions.
- [x] Verified `README.md`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `start`, `tools/docker/{demo,minimal}/*`, updated `docs/` guides/notebooks, and spot-checked `website/versioned_docs/version-1.2.1/` pages for 1.2.1 coordinate alignment and preservation.

## Issues

### Issue 1: New InternalCompat Bash tests omit the POSIX guard and assume POSIX paths and bare python
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1087-1135, 1157-1193
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` (lines 1087-1135) and `test_internal_python_rejects_a_stale_version_or_shadowed_helper` (lines 1157-1193) execute embedded Bash snippets with `subprocess.run(["bash", "-c", ...])` without the `@pytest.mark.skipif(os.name != "posix", ...)` decorator used by the earlier Bash tests in this file (lines 739, 769, 785, 906, and 955). The first test also creates a symlink with `Path.symlink_to` (line 1110) and checks `wheel.relative_to(tmp_path)` (line 1131) against forward-slash Bash glob output. The second test substitutes `str(tmp_path)` into Bash (line 1182) and executes bare `python` instead of `sys.executable`.
- **Risk**: Local `pytest` runs on Windows fail with symlink privilege errors, backslash-versus-slash assertion mismatches, or invalid Windows paths in Bash. POSIX runs from an unactivated virtual environment fail when bare `python` is absent from `PATH` or points to a different interpreter without `packaging`.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both tests. Replace `wheel.relative_to(tmp_path)` with `wheel.relative_to(tmp_path).as_posix()`. In `test_internal_python_rejects_a_stale_version_or_shadowed_helper`, prepend `str(Path(sys.executable).parent)` to `PATH` or define a Bash `python` function that delegates to `sys.executable`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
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
