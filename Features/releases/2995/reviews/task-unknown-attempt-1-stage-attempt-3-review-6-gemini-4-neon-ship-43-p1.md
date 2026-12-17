---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 6
timestamp: "2026-12-17T10:00:24Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "dfaf33f06db7f59704d2ff2e847273f81d6fcdffb354f82cde600c398cff0c7c"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-6-gemini-4-neon-ship-43-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited regex and parser performance in `scripts/release/release_config.py` (`_check_json_depth`, `strict_json`) and `tools/docgen/docgen/website_markdown.py` (`strip_html_styles`, `_HTML`, `_CONTAINERS`, `_QUOTES`, `_MARKDOWN`); confirmed linear scanning without nested-quantifier backtracking and preserved upstream exporter behavior in `tools/docgen/docgen/channels.py`.
- [x] Audited CI observability and version-isolation changes in `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, and `tools/ci/tests/test_pipeline_yaml.py`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` scoping and metadata recording, `Release`-only `AGENT_USE_NODE24` with `EsrpRelease@14` (`contenttype: Maven`), and `InternalCompat` Python wheel installation and import checks (`check_oss_python`).
- [x] Audited release-state migration and validation paths in `scripts/release/release_ops.py` (`_operation`, `_accepted_operation`, `_validate_state`, `_validate_build`, `_evidence_build`, `validate_producer_evidence`, `_validate_attempts`, `_retry`) and `scripts/release/test_release_ops.py`; confirmed legacy OSS Maven state handling and non-retryable Maven invariant.
- [x] Audited Scala/Python API polish, docstrings, naming clarity, and error handling in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala` (compared against `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`), `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py` (compared against `core/src/main/scala/com/microsoft/azure/synapse/ml/causal/BaseDiffInDiffEstimator.scala`), `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`.
- [x] Audited documentation accuracy, links, Spark 4.3 runtime alignment, and version-bump compatibility across `.github/skills/synapseml-branches/SKILL.md`, `.github/skills/synapseml-branches/references/*.md`, `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/{Docker Setup,Developer Setup,Dotnet Setup,Quickstart - LightGBM in Dotnet}.md`, `tools/docker/demo/{Dockerfile,README.md}`, `scripts/bump-version.py`, `website/{docusaurus.config.js,src/pages/index.js,test/*.test.js}`, and all updated notebooks and Quick Examples under `docs/`.
- [x] Verified `.github/workflows/codeql.yml` and `.github/workflows/scorecards.yml` pin all `github/codeql-action/*` steps consistently to `v4.39.6` (`819595899d1cfe1cc8699600736abce75d59edb3`) and confirmed `CheckPointInPolygon.scala` matches the retirement notices in `docs/Explore Algorithms/AI Services/{Geospatial Services,Quickstart - Flooding Risk}.ipynb`.
- [ ] Local command and test execution skipped because this review is read-only; verified against source files and the caller-supplied local validation evidence.

## Issues

### Issue 1: InternalCompat check_oss_python omits actual version and module path on failure
- **Severity**: Low
- **File**: pipeline.yaml
- **Line(s)**: 2068-2069
- **Description**: In `check_oss_python`, the failure condition combines two distinct checks: installed `synapseml` package version metadata and `Utils.py` file bytes. When either check fails, `SystemExit` prints only the expected version. It omits the installed version, the resolved `Utils.__file__` path, and which check failed, even though line 2070 logs `Utils.__file__` on success.
- **Risk**: Hosted CI agents discard the environment after the job finishes. Without the installed version and `Utils.__file__` path in the failure log, maintainers cannot tell which check failed. They cannot distinguish stale package metadata from a shadowed module path without adding debug commits and rerunning `InternalCompat`.
- **Suggested Fix**: Store `actual = Version(version("synapseml"))` and `actual_utils = Path(Utils.__file__)` before the comparison. Include the expected version, actual version, resolved `Utils.__file__` path, and whether version metadata or `Utils.py` bytes mismatched in the `SystemExit` message. Update `test_internal_python_rejects_a_stale_version_or_shadowed_helper` in `tools/ci/tests/test_pipeline_yaml.py` to assert these diagnostic fields in stderr.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution: combined revision

The original verdict above applies to tree `1fb63c5e0d0d6e81fd818b3c8ae7fdef27724f08`. All InternalCompat findings in this report
are addressed locally in `6de1ddb66ddc3c0c9b9d40362dd54eb4f107dbae`; no commit, CI, or release approval is implied.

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
