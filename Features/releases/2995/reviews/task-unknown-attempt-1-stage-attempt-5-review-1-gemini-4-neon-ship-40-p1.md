---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 1
timestamp: "2026-12-17T10:01:33Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "582eb2569e383e313c773060ba8f334f16ec7a57734df6a42da8d589734ded49"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-5-review-1-gemini-4-neon-ship-40-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified Spark 4.0 port runtime, version pins, and Fabric policy remain unchanged across `build.sbt` (Spark `4.0.1`, Scala `2.13.16`), `environment.yml` (Python `3.12.11`, JDK 17), `tools/docker/demo/Dockerfile` (`SYNAPSEML_VERSION=1.2.0-spark4.0`, `SPARK_VERSION=4.0.1`, JDK 17), `tools/docker/demo/init_notebook.py` (`synapseml_2.13`), `website/docusaurus.config.js` (`1.2.0`), `website/versions.json`, `website/test/published-spark-ports.lock`, `docs/Reference/Developer Setup.md`, and `pipeline.yaml` (`FabricE2E` retains `condition: false`).
- [x] Verified `.github/workflows/codeql.yml` and `.github/workflows/scorecards.yml` pin all four `github/codeql-action/*` actions to full commit SHA `819595899d1cfe1cc8699600736abce75d59edb3` (`v4.39.6`).
- [x] Verified `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, and `pipeline.yaml` (`FabricE2E`) enforce strict `[1-9][0-9]*-[1-9][0-9]*` validation on `SYNAPSEML_FABRIC_SNAPSHOT_ID`, preserve `SYNAPSEML_RELEASE_TAG` precedence, keep `-SNAPSHOT` overwrite semantics, and record `fabric_snapshot_id` in evidence output.
- [x] Verified `pipeline.yaml` (`InternalCompat`) validates `OSS_VERSION` before interpolation, builds one candidate OSS wheel in a minimal `synapseml` conda builder environment, installs it with `--no-index --no-deps --force-reinstall` into `synapseml-internal`, and runs `check_oss_python` before fixture creation and after `sbt testPythonAIFuncCommon`.
- [x] Verified `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js` integrate the upstream `master` exporter (`d82160b56577fa20fc662099a101d08c324f10b0`) with linear-time regexes and pre-export style stripping limited to markdown cells and `text/html` outputs.
- [x] Verified all modified notebooks, guides, Docker documentation, and website files (`README.md`, `docs/**`, `tools/docker/demo/README.md`, `website/src/pages/index.js`, `website/test/{guideExamples,installDocs}.test.js`) against underlying implementations (`HuggingFaceCausalLMTransform.py`, `CheckPointInPolygon.scala`, `Geocoders.scala`, `SAR.scala`, `ContentUnderstanding.scala`, `Platform.py`, `DocumentationTable/index.js`) and existing file paths (`docs/Explore Algorithms/LightGBM/Overview.md`).
- [x] Inspected `tools/ci/tests/test_pipeline_yaml.py` (`lines 1081-1187`) alongside sibling POSIX guards (`lines 733, 763, 779, 900, 949`, `tools/ci/tests/test_sbt_retry.py`) and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegen.scala` (`lines 117-125`), identifying two Low-severity test portability and isolation defects in the newly added `InternalCompat` tests.
- [ ] Local test execution was not performed in this read-only review; supplied validation evidence reports 61 Node 24 PR-preview tests and 131 pipeline, SBT version, and website helper checks passed on POSIX.

## Issues

### Issue 1: New InternalCompat Bash tests fail on Windows
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1081-1129, 1151-1187
- **Description**: Both newly added tests execute `subprocess.run(["bash", "-c", ...])` without `@pytest.mark.skipif(os.name != "posix", ...)`. The five other Bash tests in this file (`lines 733, 763, 779, 900, 949`) and the symlink test in `tools/ci/tests/test_sbt_retry.py` include that POSIX guard. In addition, `test_internal_python_installs_one_candidate_wheel_before_packaging` calls `Path.symlink_to` (`line 1104`), which fails on Windows hosts without symlink privilege, and checks `wheel.relative_to(tmp_path)` (`line 1125`), which emits backslashes on Windows while Bash globbing emits forward slashes.
- **Risk**: Running `pytest tools/ci/tests/test_pipeline_yaml.py` on native Windows fails deterministically, even when Git Bash and symlink privileges exist.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both tests, and compare `wheel.relative_to(tmp_path).as_posix()` on `line 1125`.

### Issue 2: Namespace fixture in check_oss_python test loses to installed regular packages
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1164-1184
- **Description**: `test_internal_python_rejects_a_stale_version_or_shadowed_helper` creates `tmp_path/synapse/ml/core/schema/Utils.py` without `__init__.py` files. Installed `synapseml` wheels (`PyCodegen.scala`, `lines 117-125`) and the repository source tree (`core/src/main/python/synapse/ml/core/__init__.py`) define `synapse.ml` and `synapse.ml.core` as regular packages. Under Python PEP 420 import resolution, a regular package later on `sys.path` overrides an implicit namespace directory at `sys.path[0]`.
- **Risk**: Running `pytest tools/ci/tests/test_pipeline_yaml.py` in a Python environment with `synapseml` installed or `core/src/main/python` on `PYTHONPATH` imports the external `Utils.py` instead of the temporary fixture and fails the positive assertion on `line 1184`.
- **Suggested Fix**: Create empty `__init__.py` files in `tmp_path/synapse`, `tmp_path/synapse/ml`, `tmp_path/synapse/ml/core`, and `tmp_path/synapse/ml/core/schema` so `tmp_path` defines a regular package that takes precedence over `site-packages` and `PYTHONPATH`.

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

## Driver Decision

Medium precommit review. Merge current master to Spark 4.0 before the release version change. Keep the port runtime, current published references, Fabric policy, CI isolation, guide fixes and updated action pins. Do not bump versions in this sync.. Source 5d914f7f2cb89d4db812c18594a6c34611febde3, target/merge base 5d914f7f2cb89d4db812c18594a6c34611febde3, staged tree 4b5a690fb00a1d69f870cf570be9f1a13111cd12, manifest a69e9c79cad10b366e1f65a93bb02925d0fb8d552906a62a2da8f761e12facb3.
Repository six-theme requirement and human parallelism; one authorized additional full pass, stage attempt 5, 1 disjoint file-boundary parts under one manifest, six independent lenses per part. All must be clean on this exact tree. The user allows the release feature evidence folder; no ADO task ID.
Driver estimate: broad generated documentation or port sync, bounded version selection and multi-job artifact interactions, no new publisher or runtime architecture. Primary gpt-6.3-astra. Human-selected complementary gemini-4-neon, supported live reasoning levels low,medium,high,xhigh, highest xhigh. Google Choosing a Model guidance for repository engineering and large diffs. Authenticated enterprise GitHub Copilot CLI only, public OSS input; no direct third-party endpoints, private logs, or credentials. No model substitution or retry. Local evidence only; not CI or publication clearance.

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
