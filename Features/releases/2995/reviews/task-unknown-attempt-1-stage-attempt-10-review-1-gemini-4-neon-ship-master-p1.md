---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 1
timestamp: "2026-12-17T09:59:35Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "5f29af0c2342ea1e2573478e9f34c8cb2ee2539b4223adb7cb27ae9caede2eb1"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-1-gemini-4-neon-ship-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified Fabric snapshot isolation in `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, `pipeline.yaml` (`FabricE2E`), `templates/publish.yml`, `project/build.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricOperations.scala`, and `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`: strict `[1-9][0-9]*-[1-9][0-9]*` validation fails closed on blank, malformed, or unexpanded macros, preserves `SYNAPSEML_RELEASE_TAG` precedence, keeps `-SNAPSHOT` overwrite semantics, and isolates per-attempt coordinates and blob folders.
- [x] Verified `InternalCompat` OSS wheel packaging and import verification in `pipeline.yaml`, `build.sbt` (`packageSynapseML`), `project/build.scala` (`pythonizedVersion`, `activateCondaEnv`, `packagePythonWheelCmd`), `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, and `core/src/main/python/synapse/ml/core/schema/Utils.py`: `OSS_VERSION` character validation prevents SBT/shell injection, `ThisBuild / version` propagates to subprojects, PEP 440 normalization matches `pythonizedVersion`, and the exact-one-wheel check fails closed across `scala-2.12` and `scala-2.13`.
- [x] Audited newly added pipeline tests in `tools/ci/tests/test_pipeline_yaml.py` (lines 1087-1135 and 1157-1194) against `core/src/main/python/synapse/ml/core/__init__.py`, `core/src/main/python/synapse/ml/core/schema/__init__.py`, and existing `@pytest.mark.skipif(os.name != "posix", ...)` guards (lines 739, 769, 785, 906, 955); identified two concrete test defects.
- [x] Verified website configuration, helpers, and tests in `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`: release version `1.2.1`, external footer API `href` links, relative overview install link, and HTML style stripping match repository contracts while leaving `website/test/published-spark-ports.lock` untouched pre-publication.
- [x] Verified Part 1/3 documentation, notebook, Docker, Helm, and versioned doc updates across `README.md`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `start`, `tools/docker/*`, `tools/helm/zeppelin/zeppelin-env.sh`, modified `docs/` files, and Part 1/3 `website/versioned_docs/version-1.2.1/` files against Scala sources (`SAR.scala`, `ContentUnderstanding.scala`, `FormRecognizer.scala`, `FormOntologyLearner.scala`): version bumps to `1.2.1` / `1.2.1-spark4.0` / `1.2.1-spark4.1` and API links are consistent with zero stale `1.2.0`/`1.1.3`/`1.0.15` references or inline HTML style leaks in the reviewed files.

## Issues

### Issue 1: Missing `__init__.py`, unpinned `python` lookup, and missing POSIX guard in `check_oss_python` test
- **Severity**: Low
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: 1157-1194
- **Description**: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` creates `tmp_path/synapse/ml/core/schema/Utils.py` without `__init__.py` files in `synapse/ml/core` or `synapse/ml/core/schema`. Real `synapseml` wheels install regular packages at `core/src/main/python/synapse/ml/core/__init__.py` and `core/src/main/python/synapse/ml/core/schema/__init__.py`. Under PEP 420, regular packages in `site-packages` take precedence over namespace directories in `tmp_path`. In addition, the test invokes bare `python` from `PATH` instead of `sys.executable` and omits the `@pytest.mark.skipif(os.name != "posix", ...)` guard used by the other Bash tests in this file (lines 739, 769, 785, 906, and 955).
- **Risk**: The test fails on the valid `run("1.2.1-spark4.1")` check whenever `synapseml` is installed in the active Python environment, including the repository `synapseml` conda environment. It also fails on POSIX hosts that expose only `python3`, inside unactivated virtual environments where `PATH` resolves a different interpreter without `packaging`, and on Windows hosts where `str(tmp_path)` injects backslash paths into a double-quoted Bash argument.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat checks require Bash")` to the test. Create empty `__init__.py` files in `tmp_path/synapse/ml/core` and `tmp_path/synapse/ml/core/schema`. Define a Bash `python()` wrapper around `sys.executable` (quoted with `shlex.quote`) before running `check`.

### Issue 2: Windows-incompatible symlink, path assertion, and missing POSIX guard in OSS wheel install test
- **Severity**: Low
- **File**: `tools/ci/tests/test_pipeline_yaml.py`
- **Line(s)**: 1087-1135
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` runs the pipeline Bash script without `@pytest.mark.skipif(os.name != "posix", ...)`. Line 1110 calls `Path.symlink_to` to link `tools/ci/get_python_version.sh`. Line 1131 compares `wheel.relative_to(tmp_path)` against Bash glob output without calling `.as_posix()`.
- **Risk**: On Windows without Developer Mode or administrator privileges, `Path.symlink_to` raises `OSError` (`WinError 1314`). Even with symlink privileges and Git Bash available, `wheel.relative_to(tmp_path)` emits backslashes while Bash globbing emits forward slashes, so the pip command assertion fails.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat install step requires Bash")` to match the other Bash tests in this file. Replace `.symlink_to(...)` with `shutil.copyfile(...)` and use `wheel.relative_to(tmp_path).as_posix()` in the stdout assertion.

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

## Driver Decision

Medium precommit review. SynapseML 1.2.1 release candidate for master, including optional Spark 4.0 and Spark 4.1, corrected examples, versioned docs and Fabric job snapshot isolation. Source 6dd5a36dfa6ebfba499c52cd7a86cad8bfe5198c, target/merge base d82160b56577fa20fc662099a101d08c324f10b0, staged tree 7ed3cf3f3e26194fae74c767dad00ed7671d7e98, manifest bcca3d4fce00385fcfbff832076e41c502ea576fdb6d5b2c7e84219c9d595c59.
Repository six-theme requirement and human parallelism; one authorized additional full pass, stage attempt 10, 3 disjoint file-boundary parts under one manifest, six independent lenses per part. All must be clean on this exact tree. The user allows the release feature evidence folder; no ADO task ID.
Driver estimate: broad generated documentation or port sync, bounded version selection and multi-job artifact interactions, no new publisher or runtime architecture. Primary gpt-6.3-astra. Human-selected complementary gemini-4-neon, supported live reasoning levels low,medium,high,xhigh, highest xhigh. Google Choosing a Model guidance for repository engineering and large diffs. Authenticated enterprise GitHub Copilot CLI only, public OSS input; no direct third-party endpoints, private logs, or credentials. No model substitution or retry. Local evidence only; not CI or publication clearance.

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
