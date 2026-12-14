---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 5
timestamp: "2026-12-03T17:47:58Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "fdad619bf6dc81c19c12f226d03ef3361e1f14ecb4d8927cf8707592a6691bc8"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-1-review-5-gemini-4-carbon.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `pipeline.yaml` (lines 50–155, 760–885) alongside `tools/ci/tests/test_pipeline_yaml.py` (lines 110–216, 361–379, 1219–1271) and `tools/ci/tests/test_e2e_impact.py` (lines 448–547) to verify removal of `ContentUnderstandingDiagnostic`, removal of its three queue parameters, step-level `runContentUnderstandingLive` gating, and `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` wiring.
- [x] Inspected `tools/ci/e2e_impact.py` (lines 17–219) and `tools/ci/tests/test_e2e_impact.py` (lines 11–446) to audit `valid_path`, `requires_content_understanding`, `select_changed_paths`, `suites_for_changes`, `main()`, fail-open paths, and CLI output assertions.
- [x] Inspected `tools/ci/diagnose_content_understanding.py` (lines 1–225) and `tools/ci/tests/test_diagnose_content_understanding.py` (lines 1–450) to verify `configure_defaults` removal and CLI parser/dispatch test coverage.
- [x] Inspected `tools/ci/run_content_understanding_e2e.py`, `tools/ci/run_content_understanding_notebook.py`, `tools/ci/tests/test_content_understanding_e2e.py`, `tools/ci/tests/test_content_understanding_notebook.py`, `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstanding.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/nbtest/DatabricksUtilities.scala`, `tools/ci/README.md`, and `docs/Explore Algorithms/AI Services/Content Understanding.md` to cross-check runtime dependencies, preview opt-in behavior, and documented CI test contracts.
- [ ] Live test execution and live Azure Pipelines condition evaluation were not run in this read-only review pass; evaluated source, test suites, and supplied validation evidence (`215 passed` on Linux/WSL, `201 passed, 14 skipped` on Windows, `black --check` clean).

## Issues

### Issue 1: CLI contract and fail-open tests never exercise divergent `OUTPUTS` vs `CU_OUTPUT` decisions or PR override/error fail-open paths for CU
- **Severity**: Medium
- **File**: tools/ci/tests/test_e2e_impact.py
- **Line(s)**: 287-445
- **Description**: In `test_cli_emits_exact_complete_output_contract` (lines 417–445), `e2e_impact.py` is only invoked with `{PYTHON_TEST: "changed\n"}` across `reason in ["PullRequest", "Schedule", "Manual"]`. On `PullRequest`, both `OUTPUTS` and `CU_OUTPUT` (`runContentUnderstandingLive`) emit `"false"`; on `Schedule` and `Manual`, both emit `"true"`. Neither divergent PR case that justifies an independent `CU_OUTPUT` is tested through `main()` (`tools/ci/e2e_impact.py` lines 206–216): (1) a CU Python test or Quick Example doc PR where `OUTPUTS` must be `"false"` while `runContentUnderstandingLive` is `"true"`, and (2) an unrelated runtime PR (`RUNTIME_PATH`) where `OUTPUTS` must be `"true"` while `runContentUnderstandingLive` is `"false"`. In addition, all fail-open and override tests at lines 300–414 (`SYNAPSEML_FULL_TESTS` override, shallow clones, symlinks/gitlinks, mismatched PR metadata, source-branch checkouts, and `changed_paths` exceptions) assert only `select_suites(...) == ALL_SUITES` and never assert `select_changed_paths(...) is None` or `requires_content_understanding(select_changed_paths(...)) is True`.
- **Risk**: A bug in `main()` coupling `CU_OUTPUT` to `selected` (for example `decision = "true" if selected else "false"`) would pass every test in `test_e2e_impact.py` while silently skipping live CU validation on CU test/Quick Example PRs and running billable CU steps on unrelated runtime PRs. Likewise, a future refactor between `select_suites` and `select_changed_paths` (such as handling `SYNAPSEML_FULL_TESTS` in `select_suites` or returning `[]` on error) could break CU fail-open/full-test guarantees documented in `tools/ci/README.md` without failing any test.
- **Suggested Fix**: Expand `test_cli_emits_exact_complete_output_contract` (or add a parametrized PR CLI test) covering both divergent PR cases (`OUTPUTS=false` + `CU_OUTPUT=true` on a CU Python test or `_ContentUnderstanding.md` change; `OUTPUTS=true` + `CU_OUTPUT=false` on `RUNTIME_PATH`). Also assert `select_changed_paths(...) is None` (or `requires_content_understanding(select_changed_paths(...)) is True`) in `test_forced_or_unknown_full_test_option_runs_everything` (including against a real `{"README.md": "changed\n"}` PR checkout) and across the git tamper/error fail-open tests at lines 300–414.

### Issue 2: `test_pipeline_yaml.py` does not guard non-CU `PythonTests` steps, matrix overrides, or condition combinators for `runContentUnderstandingLive`
- **Severity**: Medium
- **File**: tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: 110-216
- **Description**: `test_cu_live_validation_reuses_shared_foundry_and_existing_pr_approval` (lines 127–216) verifies that `(snapshot, credentials, live, notebook)` contain `ne(variables['runContentUnderstandingLive'], 'false')`, but has three assertion gaps:
  1. It never asserts that **no other step** in `PythonTests` (especially `"Install and package deps"`, `"Test Python Code"`, `"Publish Content Understanding notebook evidence"`, `"Publish Test Results"`, `"Generate Codecov report"`, and the coverage templates) references `runContentUnderstandingLive` or `detectTestImpact`. (`test_selection_preserves_all_expected_coverage_uploads` in `test_e2e_impact.py` line 546 checks only job-level `job["condition"]`, not step conditions.)
  2. Lines 182–185 check `"succeeded()" in condition`, `"eq(variables['PACKAGE'], 'cognitive')" in condition`, and `"ne(variables['runContentUnderstandingLive'], 'false')" in condition` as loose substrings instead of verifying the `and(...)` structure, and do not verify that no `PythonTests["strategy"]["matrix"]` entry overrides the job-level `runContentUnderstandingLive` variable.
  3. `test_build_has_no_cu_resource_setup_or_diagnostic_only_mode` (lines 110–125) checks `data["parameters"]` and `"diagnose_content_understanding" not in _pipeline_text()`, but does not assert that the removed parameter identifiers (`diagnoseContentUnderstanding`, `inspectContentUnderstandingDeployments`, `configureContentUnderstandingDefaults`) or `cu-analyzer-diagnostic` are absent from the raw pipeline/template text (Azure Pipelines silently expands `${{ parameters.<removed> }}` to `''` without YAML parse failure).
- **Risk**: Accidentally adding `runContentUnderstandingLive` to `"Test Python Code"` or coverage steps would silently skip ordinary cognitive Python tests and break the 54-upload Codecov gate on unrelated PRs while all CI helper tests pass; an `or(...)` typo in a CU step condition or a matrix variable override would similarly go undetected offline.
- **Suggested Fix**: Assert that the exact set of `PythonTests` steps whose `condition` mentions `runContentUnderstandingLive` is `{snapshot, credentials, live, notebook}` and that `"detectTestImpact"` appears in no step condition; assert the whitespace-normalized exact condition `and(succeeded(),eq(variables['PACKAGE'],'cognitive'),ne(variables['runContentUnderstandingLive'],'false'))` on those four steps; assert `"runContentUnderstandingLive"` is absent from every `PythonTests["strategy"]["matrix"]` leg; and assert none of the three removed parameter names or `cu-analyzer-diagnostic` appear in `_pipeline_text()`.

### Issue 3: `requires_content_understanding` omits shared CU parent/packaging/template inputs and leaves allowlist and prefix-guard branches untested
- **Severity**: Medium
- **File**: tools/ci/e2e_impact.py
- **Line(s)**: 77-104
- **Description**: There are both untested branches in `requires_content_understanding` (`tools/ci/e2e_impact.py` lines 77–104) and false-negative skip paths for direct CU dependencies:
  1. **Untested branches (`tools/ci/tests/test_e2e_impact.py` lines 155–194)**: `"tools/ci/tests/test_e2e_impact.py"` and `"tools/ci/tests/test_pipeline_yaml.py"` match only via the explicit tuple at lines 86–92 (neither contains a CU/`aidefaults` substring), yet neither is in `test_cu_code_docs_and_gate_changes_enable_live_tests`. Conversely, `test_unrelated_changes_do_not_enable_cu_live_tests` contains no unrelated `tools/ci/` file (e.g., `"tools/ci/sbt_retry.sh"`) and no path outside `("cognitive/", "docs/", "tools/ci/")` containing a CU token (e.g., `"reviews/pr-2879/content_understanding.md"`), leaving the `path.startswith(...)` prefix guard unverified. `test_uncertain_changes_keep_cu_live_tests_enabled` also tests invalid paths only as the sole element, never after a valid non-CU path (e.g., `["README.md", "../README.md"]`).
  2. **False-negative impact gaps**: `Quickstart - Azure Content Understanding in Spark.ipynb` is excluded from Databricks/Synapse notebook E2E (`DatabricksUtilities.scala` line 115), making `PythonTests` (`PACKAGE: cognitive`) its only PR live check. However, `requires_content_understanding` returns `False` for direct `ContentUnderstanding` parent/auth classes (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`, `ServiceHeaderValues.scala`), Spark/wheel/JAR bootstrap and packaging inputs checked by `run_content_understanding_notebook.py` (`core/src/main/python/synapse/ml/core/init_spark.py`, `project/CodegenPlugin.scala`, `build.sbt`, `environment.yml`), and the pipeline templates executed by `PythonTests` (`templates/conda.yml`, `templates/kv.yml`, `templates/sbt_cache.yml`, `templates/update_cli.yml`).
- **Risk**: Removing entries from the explicit allowlist or dropping the `startswith` guard would not fail `test_e2e_impact.py`, and PRs modifying `CognitiveServiceBase.scala`, `ServiceHeaderValues.scala`, `init_spark.py`, `CodegenPlugin.scala`, `build.sbt`, `environment.yml`, or `PythonTests` templates will skip live CU E2E and CU notebook wheel/JAR verification before merge.
- **Suggested Fix**: Add direct CU parent/bootstrap/packaging/template paths to `requires_content_understanding` (or explicitly document any intentionally deferred to post-merge `master` builds), add the missing allowlist paths (`test_e2e_impact.py`, `test_pipeline_yaml.py`, `AIDefaults.py`, `run_content_understanding_notebook.py`, `diagnose_content_understanding.py`) to `test_cu_code_docs_and_gate_changes_enable_live_tests`, add `"tools/ci/sbt_retry.sh"` and `"reviews/pr-2879/content_understanding.md"` to `test_unrelated_changes_do_not_enable_cu_live_tests`, and add `["README.md", "../README.md"]` plus backslash/colon/control-character cases to `test_uncertain_changes_keep_cu_live_tests_enabled`.

### Issue 4: Preview live-test enablement lacks runner environment-propagation coverage and contradicts `Content Understanding.md`
- **Severity**: Low
- **File**: tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: 38-66
- **Description**: Requirement 3 enables the preview E2E test via `CONTENT_UNDERSTANDING_TEST_PREVIEW=1` in `pipeline.yaml` (line 854). In `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py` (lines 118–121), `test_preview_docx_layout_preserves_metadata` uses `@unittest.skipUnless(os.environ.get("CONTENT_UNDERSTANDING_TEST_PREVIEW") == "1", ...)`, so if `CONTENT_UNDERSTANDING_TEST_PREVIEW` is ever dropped or not `"1"` in the child `pytest` process, `pytest` silently skips the preview case and still exits `0`. `tools/ci/tests/test_content_understanding_e2e.py` was not updated to assert that `run_content_understanding_e2e.main()` preserves `CONTENT_UNDERSTANDING_TEST_PREVIEW=1` for the child `pytest` invocation (e.g., `kwargs.get("env")` is unset or preserves `CONTENT_UNDERSTANDING_TEST_PREVIEW`). Additionally, `docs/Explore Algorithms/AI Services/Content Understanding.md` (lines 721 and 742–743) still states that `PythonTests` *"runs the live GA suite"* and *"The preview case remains opt-in via `CONTENT_UNDERSTANDING_TEST_PREVIEW=1`; normal CI validates GA"*, contradicting `pipeline.yaml` and `tools/ci/README.md` and omitting PR impact gating.
- **Risk**: A future refactor of `run_content_understanding_e2e.py` that constructs an explicit subprocess `env` dictionary without `CONTENT_UNDERSTANDING_TEST_PREVIEW` would silently revert CI to GA-only with green test results, and contributors reading `Content Understanding.md` get inaccurate guidance on what CI validates.
- **Suggested Fix**: Update `test_runs_generated_suite_once_and_propagates_result` in `tools/ci/tests/test_content_understanding_e2e.py` to set `CONTENT_UNDERSTANDING_TEST_PREVIEW=1` and assert that `subprocess.run` either inherits `os.environ` (`"env" not in kwargs` or `kwargs["env"] is None`) or passes `CONTENT_UNDERSTANDING_TEST_PREVIEW == "1"` through `kwargs["env"]` (and ensure `"CONTENT_UNDERSTANDING_TEST_PREVIEW"` is absent from `notebook["env"]` in `test_pipeline_yaml.py`). Update `docs/Explore Algorithms/AI Services/Content Understanding.md` lines 721–744 to reflect `runContentUnderstandingLive` PR gating and preview test enablement in CI.

### Issue 5: Rewritten CLI entrypoint in `diagnose_content_understanding.py` only tests rejected `--configure-defaults`, leaving `--inspect-models` and default CLI dispatch untested and inheriting ambient `os.environ`
- **Severity**: Low
- **File**: tools/ci/tests/test_diagnose_content_understanding.py
- **Line(s)**: 437-450
- **Description**: `tools/ci/diagnose_content_understanding.py` (lines 211–224) replaced the mutually exclusive argument group and ternary dispatch with `parser.add_argument("--inspect-models", action="store_true")` and `run = inspect_models if arguments.inspect_models else diagnose`. However, `test_removed_defaults_configuration_option_is_rejected` (lines 437–450) only tests that `--configure-defaults` exits with code `2`:
  1. Neither remaining CLI path (`--inspect-models` -> `inspect_models` and no arguments -> `diagnose`) is tested anywhere in `test_diagnose_content_understanding.py` (existing tests call `diagnostic.inspect_models(...)` and `diagnostic.diagnose(...)` directly in Python).
  2. The test does not assert `not hasattr(diagnostic, "configure_defaults")` to guard the module API alongside the CLI flag.
  3. `subprocess.run(...)` inherits ambient `os.environ` without stripping `CONTENT_UNDERSTANDING_ENDPOINT` and `CONTENT_UNDERSTANDING_API_KEY` (and without a `timeout`), so if `--configure-defaults` were ever reintroduced while live credentials are set in a developer's shell, running pytest would make live mutating requests against that resource.
- **Risk**: Inverting or breaking `--inspect-models` vs default `diagnose` in `__main__` would pass the entire test suite undetected, and subprocess CLI tests are not hermetically isolated from ambient developer credentials.
- **Suggested Fix**: Pass a sanitized `env` (removing `CONTENT_UNDERSTANDING_ENDPOINT` and `CONTENT_UNDERSTANDING_API_KEY`) and `timeout=30` in `test_removed_defaults_configuration_option_is_rejected`, assert `not hasattr(diagnostic, "configure_defaults")`, and add offline CLI dispatch tests (via `runpy.run_module` with mocked `inspect_models`/`diagnose` or sanitized subprocess invocations) verifying that `[]` invokes `diagnose` and `["--inspect-models"]` invokes `inspect_models`.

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

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 4
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 5
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `85262d7a19244650d8634069fb78aa3239dc73fc9b4c060564de799b38b42909`.

These reports originated under closed preliminary PR #2879. Their
numbered directory, attempt/round/model filenames and input hashes
are intentionally preserved; relocation is not a new review.

Base commit: `09b68e15928600019eb48d619a5d48c49aa678e8`.
Reviewed HEAD: `1706f9079f72e517e6d62c7762f14645396bbb67` plus the
candidate's uncommitted source snapshot, not HEAD alone.
Final source diff SHA-256: `d0708ef5191aaa66b9821db119feb205c3a997a46d3867f28c70f1dd8d922d8f`.

Final batch 8 had two clean and four issues_found results.
All final findings were resolved with focused tests. The last
two-file corrections were NOT reviewed by another model:
the engineer explicitly stopped further review dispatch.
Current runner validation: 52 passed on Linux and Windows.
Earlier complete helper validation: 318 passed on Linux with
no skips; unchanged non-runner helpers retain that coverage.
Black 22.3.0 and whitespace checks passed. Live Azure/Spark
requests were not run locally; Azure execution remains separate.


### Finding 1
- **Disposition**: Addressed in the final source candidate.
- **What/why (output-contract)**: Added select_outputs as the shared CLI decision function, opposite-direction CLI cases, literal Azure output assertions, and exact FULL_OUTPUTS mapping assertions across metadata, shallow history, type-change, override and detection-error cases. Catch accidental coupling of CU and notebook decisions and preserve conservative behavior when detection is uncertain.
- **Verification**: CLI tests assert all four emitted stdout/Azure variable pairs, including CU-only, notebook-only, full override and malformed merge metadata. Real-Git cases exercise CU input deletion and exact-content rename out to an unrelated path through select_outputs.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (pipeline-contract)**: Asserted the complete and(...) condition, exactly four gated PythonTests steps, no job/matrix override, consumer-variable binding and unchanged coverage gates. Removed flag identifiers are checked throughout the raw pipeline. Protect ordinary Python tests, publishing and all coverage uploads from being gated through the CU alias.
- **Verification**: Pipeline YAML tests and selector consumer/coverage integration tests.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (shared-inputs)**: Added named CU_FILES and CU_PREFIXES for shared Cognitive authentication, core HTTP/params/schema/contracts, Python bootstrap, wrapper/test generation, handler UDF packing, JAR discovery, packaging and PythonTests setup dependencies, plus the Quick Examples import page. Changes directly affecting CU must not skip its live coverage merely because their names lack a CU token.
- **Verification**: Positive dependency-path tests and independent CLI output cases.
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.
