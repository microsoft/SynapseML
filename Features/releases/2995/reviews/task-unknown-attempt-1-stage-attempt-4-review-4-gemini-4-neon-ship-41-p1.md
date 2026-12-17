---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 4
timestamp: "2026-12-17T10:02:51Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "ef25c70785c361d0935c3959bd1616514685f7846c968fcd84903eea4d575688"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-4-gemini-4-neon-ship-41-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, and `pipeline.yaml` (`FabricE2E` `SYNAPSEML_FABRIC_SNAPSHOT_ID`); verified regex `[1-9][0-9]*-[1-9][0-9]*` fail-closed validation, `mayOverwrite("maven", ...)` snapshot compatibility, and job-level env propagation.
- [x] Inspected `pipeline.yaml` (`InternalCompat` wheel build and `check_oss_python`), `sonatype.sbt`, `build.sbt`, `project/build.scala`, `project/CondaPlugin.scala`, `project/CodegenPlugin.scala`, `tools/ci/get_python_version.sh`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/{PyCodegen,PythonMethodExtractor}.scala`; verified `ThisBuild / version` propagation, PEP 440 equivalence between `BuildUtils.pythonizedVersion` and `Version(OSS_VERSION.replace("-", "+", 1))`, and minimal builder conda env sufficiency.
- [x] Inspected `tools/ci/tests/test_pipeline_yaml.py` lines 1165-1273 and `core/src/main/python/synapse/ml/core/{__init__.py,schema/__init__.py}`; identified PEP 420 regular-package shadowing when `synapseml` is installed and Windows/POSIX portability bugs in both new Bash tests.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/__init__.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`; verified regex determinism, code/comment/attribute preservation, `nbformat` v4 string normalization, and `CIHelpers` dependency compatibility.
- [x] Inspected `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/{guideExamples,installDocs}.test.js`, `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/{Docker Setup,Developer Setup,Dotnet Setup,Quickstart - LightGBM in Dotnet}.md`, `tools/docker/demo/{README.md,Dockerfile,init_notebook.py}`, `docs/Use with MLFlow/Overview.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, and all eight modified `docs/Quick Examples/transformers/cognitive/_*.md` files; verified relative links, anchors, `sys.env("...")` `String` typing, `ContentUnderstanding` `DocTable` source path, and SAR `"jaccard"` consistency.
- [x] Inspected all nine modified notebooks under `docs/`, `deep-learning/src/test/python/synapsemltest/hf/test_HuggingFaceCausalLMTransform.py`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`; verified `FlattenBatch` ordering, 0-based `get(..., 0)` and 1-based `try_element_at(..., 1)` ANSI-safe indexing, `HuggingFaceCausalLM` chat UDF return schema, and consistent 40-hex CodeQL action SHA pins.

## Issues

### Issue 1: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` fails when `synapseml` exists in `site-packages`
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1249-1273
- **Description**: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` creates `tmp_path/synapse/ml/core/schema/Utils.py` without `__init__.py` files. Under PEP 420, Python treats `tmp_path/synapse/ml/core` as an implicit namespace package. Every installed `synapseml` wheel contains regular packages `synapse/ml/core/__init__.py` and `synapse/ml/core/schema/__init__.py` (enforced in `project/CodegenPlugin.scala` line 371). PEP 420 gives a regular package anywhere on `sys.path` higher priority than an earlier namespace package. When `synapseml` exists in `site-packages`, `from synapse.ml.core.schema import Utils` loads `site-packages/synapse/ml/core/schema/Utils.py` instead of `tmp_path/synapse/ml/core/schema/Utils.py`.
- **Risk**: `assert result.returncode == 0` on line 1269 fails in any Python environment that has `synapseml` installed, because the installed `Utils.py` bytes do not match `"candidate = True\n"`.
- **Suggested Fix**: Create empty `__init__.py` files in `tmp_path/synapse`, `tmp_path/synapse/ml`, `tmp_path/synapse/ml/core`, and `tmp_path/synapse/ml/core/schema` before running `check_oss_python`. Regular packages in `tmp_path` take precedence at `sys.path[0]` over any `synapseml` installation in `site-packages` or `PYTHONPATH`.

### Issue 2: New Internal Python Bash tests omit the POSIX guard and fail on Windows paths and symlinks
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1165-1211, 1235-1273
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` and `test_internal_python_rejects_a_stale_version_or_shadowed_helper` call `subprocess.run(["bash", "-c", ...])` without `@pytest.mark.skipif(os.name != "posix", ...)`. All five Fabric Bash tests in the same file (lines 817, 847, 863, 984, 1033) carry that POSIX guard. On Windows (`os.name == "nt"`), line 1188 calls `Path.symlink_to`, which raises `OSError` (`WinError 1314`) without symlink privileges. Line 1207 formats `wheel.relative_to(tmp_path)` with backslashes (`\`), while the Bash glob `target/scala-*/generated/package/python/synapseml-*.whl` outputs forward slashes (`/`), so the stdout assertion fails on Windows. Line 1260 also embeds raw Windows backslashes from `str(tmp_path)` inside a double-quoted Bash argument.
- **Risk**: Local `pytest` runs of `tools/ci/tests/test_pipeline_yaml.py` fail on Windows hosts, even with Git Bash and Windows symlink privileges.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="Internal Python pipeline scripts require Bash")` to both tests. Replace `symlink_to` on line 1188 with `shutil.copyfile` and use `wheel.relative_to(tmp_path).as_posix()` on line 1207 for path-separator safety.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Pending resolution.
- **How verified**: Pending verification.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: Pending resolution.
- **How verified**: Pending verification.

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
