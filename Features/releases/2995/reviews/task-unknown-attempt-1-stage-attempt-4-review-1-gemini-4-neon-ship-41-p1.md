---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 1
timestamp: "2026-12-17T09:58:28Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "e63528b780648135f89ac8df3a279b9859279410b4fa9a73fe02d02faaf22d4d"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-1-gemini-4-neon-ship-41-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified Spark 4.1 port runtime and no-bump scope across `build.sbt` (Spark 4.1.1, Scala 2.13.17), `environment.yml` (Python 3.13, PySpark 4.1.1, OpenJDK 17), `.github/workflows/pr-validation.yml`, `tools/docker/demo/Dockerfile`, `website/docusaurus.config.js` (`1.2.0`), and `website/src/installArtifacts.js` / `published-spark-ports.lock` (unchanged).
- [x] Verified GitHub Actions SHA pins in `.github/workflows/codeql.yml` and `.github/workflows/scorecards.yml` all reference `github/codeql-action/*@819595899d1cfe1cc8699600736abce75d59edb3` (`v4.39.6`).
- [x] Audited Fabric snapshot isolation across `project/ReleaseVersion.scala`, `pipeline.yaml` (`FabricE2E`), `templates/sbt_cache.yml`, `templates/publish.yml`, and `scripts/release/test_release_version.py`; confirmed strict `[1-9][0-9]*-[1-9][0-9]*` validation, fail-closed handling of empty/unexpanded values, and release-tag precedence.
- [x] Audited `InternalCompat` Python wheel build and import guard in `pipeline.yaml` against `build.sbt`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegen.scala`, and `tools/ci/tests/test_pipeline_yaml.py`; confirmed PEP 440 normalization parity and single-wheel enforcement, and identified Windows test portability failures in the two new Bash tests.
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py` against all `<style` / `style=` occurrences in `docs/**/*.ipynb`; confirmed linear-time disjoint regexes and preservation of code blocks, HTML comments, and quoted attributes.
- [x] Audited notebook, quick-example, Docker guide, and website updates against runtime implementations (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/Geocoders.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/MiniBatchTransformer.scala`, `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceCausalLMTransform.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`, and `website/test/{guideExamples,installDocs,notebookCode}.test.js`); confirmed intentional `next` Docker link retention in `website/src/pages/index.js`.

## Issues

### Issue 1: New InternalCompat Bash tests fail on native Windows hosts
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 1166-1211, 1228-1267
- **Description**: `test_internal_python_installs_one_candidate_wheel_before_packaging` and `test_internal_python_rejects_a_stale_version_or_shadowed_helper` omit the `@pytest.mark.skipif(os.name != "posix", ...)` guard that the other Bash tests in this file use. In addition, `test_internal_python_installs_one_candidate_wheel_before_packaging` calls `Path.symlink_to(...)` on line 1188 and compares `wheel.relative_to(tmp_path)` on line 1207 against Bash glob output. On Windows, `Path.symlink_to(...)` raises `OSError` without symlink privileges, and `wheel.relative_to(tmp_path)` formats backslashes (`\`) while Bash emits forward slashes (`/`).
- **Risk**: Running `python -m pytest tools/ci/tests/test_pipeline_yaml.py` fails on native Windows workstations even when Git Bash and symlink privileges exist.
- **Suggested Fix**: Add `@pytest.mark.skipif(os.name != "posix", reason="InternalCompat pipeline scripts require Bash")` to both tests. Replace `wheel.relative_to(tmp_path)` with `wheel.relative_to(tmp_path).as_posix()`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver Decision

Medium precommit review. Merge current master to Spark 4.1 before the release version change. Keep the port runtime, current published references, Fabric policy, CI isolation, guide fixes and updated action pins. Do not bump versions in this sync.. Source 79b434dcf9618b0456a2474af6f73c9bc10e42e0, target/merge base 79b434dcf9618b0456a2474af6f73c9bc10e42e0, staged tree 294d6cd71d2bcd54b3c3f4cc4b95d824880b3fa1, manifest c54d025045f9959938cefbaf7c747ae688c862e3ea7a3bdc38dabf5b75816465.
Repository six-theme requirement and human parallelism; one authorized additional full pass, stage attempt 4, 1 disjoint file-boundary parts under one manifest, six independent lenses per part. All must be clean on this exact tree. The user allows the release feature evidence folder; no ADO task ID.
Driver estimate: broad generated documentation or port sync, bounded version selection and multi-job artifact interactions, no new publisher or runtime architecture. Primary gpt-6.3-astra. Human-selected complementary gemini-4-neon, supported live reasoning levels low,medium,high,xhigh, highest xhigh. Google Choosing a Model guidance for repository engineering and large diffs. Authenticated enterprise GitHub Copilot CLI only, public OSS input; no direct third-party endpoints, private logs, or credentials. No model substitution or retry. Local evidence only; not CI or publication clearance.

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
