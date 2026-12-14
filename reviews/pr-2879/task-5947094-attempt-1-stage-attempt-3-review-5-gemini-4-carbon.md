---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 5
timestamp: "2026-12-03T18:58:56Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "af11374fab62e28c59730b810c0540d55ecb9fa5ef1462a900a10263415196c6"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-3-review-5-gemini-4-carbon.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/ci/e2e_impact.py` (lines 1-278) and `tools/ci/tests/test_e2e_impact.py` (lines 1-684) alongside repository paths under `cognitive/`, `core/`, `docs/`, `project/`, `templates/`, and `tools/ci/` to verify `CU_FILES`, `CU_PREFIXES`, `CU_TOKEN_PREFIXES`, `CU_PATH_TOKENS`, fail-open Git error handling, and output-variable assertions.
- [x] Inspected `pipeline.yaml` (lines 45-165, 755-910) and `tools/ci/tests/test_pipeline_yaml.py` (lines 1-1200) to verify removal of `ContentUnderstandingDiagnostic` and its three parameters, step-level `runContentUnderstandingLive` gating in `PythonTests`, `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'`, and unfiltered ordinary Python/coverage steps.
- [x] Inspected `tools/ci/diagnose_content_understanding.py` (lines 1-229) and `tools/ci/tests/test_diagnose_content_understanding.py` (lines 1-473) to verify `--configure-defaults` removal, credential-free isolated CLI rejection testing, and `--inspect-models` / default `diagnose` dispatch.
- [x] Inspected `tools/ci/run_content_understanding_e2e.py` (lines 1-41), `tools/ci/tests/test_content_understanding_e2e.py` (lines 1-74), `tools/ci/run_content_understanding_notebook.py` (lines 1-550), and `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py` (lines 1-215) to verify preview-flag propagation and live runner contracts.
- [x] Verified documentation alignment across `docs/Explore Algorithms/AI Services/Content Understanding.md` (lines 718-780) and `tools/ci/README.md` (lines 95-220) against the supplied offline validation evidence (no tests were executed during this read-only review).

## Issues

### Issue 1: Key-blind `all(select_outputs(...).values())` assertions weaken fail-open output completeness checks
- **Severity**: Medium
- **File**: `tools/ci/tests/test_e2e_impact.py`
- **Line(s)**: 412, 419-423, 428-433, 450, 458, 463, 483-487
- **Description**: Four fail-open tests (`test_non_pr_runs_do_not_even_consult_git`, `test_forced_or_unknown_full_test_option_runs_everything`, `test_git_failure_is_visible_and_runs_everything`, and `test_detection_errors_cannot_emit_skip_decisions`) previously asserted exact set equality (`select_suites(...) == ALL_SUITES`), and three additional fail-open tests (`test_symlinks_and_gitlinks_under_safe_paths_cannot_skip_tests`, `test_incomplete_or_mismatched_pr_metadata_runs_everything`, `test_source_checkout_cannot_impersonate_a_merge`) added output checks. All seven now assert `all(select_outputs(...).values())`. In Python, `all({}.values())` is `True`, and `all(partial_dict.values())` is `True` even if `CU_OUTPUT` or any `OUTPUTS` variable is omitted from the returned mapping.
- **Risk**: A regression in `select_outputs` that drops `runContentUnderstandingLive` (or returns an incomplete/empty dictionary on the `paths is None` fallback path) would still pass all seven fail-open unit tests, and any failure produces an opaque `assert False` without naming the missing or `False` variable. Many of these parametrized cases (`IndividualCI`, `BatchedCI`, `""`, `"yes"`, `"$(fullTests)"`, and the monkeypatched `OSError`/`TimeoutExpired`/`ValueError`/`UnicodeDecodeError` paths) are not covered by `test_cli_emits_exact_complete_output_contract`.
- **Suggested Fix**: Define the expected full fail-open mapping once (e.g., `ALL_ENABLED_OUTPUTS = {**{variable: True for variable in OUTPUTS.values()}, CU_OUTPUT: True}`) and assert exact dictionary equality (`assert select_outputs(...) == ALL_ENABLED_OUTPUTS`) across all seven fail-open tests, as well as checking the full `select_outputs(clone, env)` dictionary in `test_shallow_history_fails_open_unless_both_parents_are_available`.

### Issue 2: Positive CU trigger constants lack filesystem/invariant guards and leave multiple rules and documented triggers untested
- **Severity**: Medium
- **File**: `tools/ci/tests/test_e2e_impact.py`
- **Line(s)**: 12-25, 156-198
- **Description**: Unlike `GOVERNANCE_FILES` (an exemption list where a moved/renamed file safely falls back to `ALL_SUITES`), `CU_FILES`, `CU_PREFIXES`, and `CU_TOKEN_PREFIXES` form a positive trigger allowlist where any unmatched valid path returns `False` and skips live CU validation. However, `test_e2e_impact.py` does not verify that entries in `CU_FILES` and `CU_PREFIXES`/`CU_TOKEN_PREFIXES` exist under `ROOT` or satisfy structural invariants (trailing `"/"` on prefixes, lowercase non-empty `CU_PATH_TOKENS` for `path.lower()` matching). In addition, `test_cu_code_docs_and_gate_changes_enable_live_tests` uses a partial hand-picked list that never exercises 8 of the 25 `CU_FILES` (`tools/ci/README.md`, `tools/ci/sbt_retry.sh`, `cognitive/src/main/python/synapse/ml/services/__init__.py`, `cognitive/src/main/python/synapse/ml/services/ai/AIDefaults.py`, `cognitive/src/test/python/synapsemltest/services/test_AIDefaults.py`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/ai/AIDefaultsSuite.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/DropColumns.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/Lambda.scala`), 3 of the 10 `CU_PREFIXES` (`core/src/main/scala/org/apache/spark/ml/`, `core/src/main/scala/com/microsoft/azure/synapse/ml/core/schema/`, `core/src/main/scala/com/microsoft/azure/synapse/ml/logging/`), or the standalone diagnostic files (`tools/ci/diagnose_content_understanding.py`, `tools/ci/tests/test_diagnose_content_understanding.py`) explicitly promised in `tools/ci/README.md`.
- **Risk**: If any audited shared file or package in `CU_FILES` or `CU_PREFIXES` is later moved, renamed, or mistyped—or if an uppercase character is introduced in `CU_PATH_TOKENS` or a trailing slash is omitted in `CU_PREFIXES`—`CIHelpers` will remain green while future PRs touching that dependency silently skip live CU tests (`runContentUnderstandingLive=false`).
- **Suggested Fix**: Add a repository-invariant test in `test_e2e_impact.py` asserting that: (1) every path in `CU_FILES` is `valid_path(p)`, `(ROOT / p).is_file()`, and `requires_content_understanding([p])` is `True`; (2) every prefix in `CU_PREFIXES` and `CU_TOKEN_PREFIXES` ends with `"/"`, has `valid_path(prefix.rstrip("/"))`, and `(ROOT / prefix.rstrip("/")).is_dir()`; (3) every prefix in `CU_PREFIXES` matches at least one real file under `ROOT / prefix.rstrip("/")` via `requires_content_understanding`; and (4) every token in `CU_PATH_TOKENS` is non-empty and `token == token.lower()`. Also include `tools/ci/diagnose_content_understanding.py` and `tools/ci/tests/test_diagnose_content_understanding.py` in the positive CU trigger test cases to lock in the documented standalone-diagnostic contract.

### Issue 3: `test_content_understanding_e2e.py` only tests `CONTENT_UNDERSTANDING_TEST_PREVIEW="1"` and omits the unset opt-in default
- **Severity**: Low
- **File**: `tools/ci/tests/test_content_understanding_e2e.py`
- **Line(s)**: 39-74
- **Description**: `test_runs_generated_suite_once_and_propagates_result` unconditionally sets `monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")` and asserts `preview_values == ["1"]`, leaving the unset (`None`) / opt-out path untested. `docs/Explore Algorithms/AI Services/Content Understanding.md` specifies that CI sets `CONTENT_UNDERSTANDING_TEST_PREVIEW=1` in the pipeline step environment while preview remains opt-in locally.
- **Risk**: If `tools/ci/run_content_understanding_e2e.py` were modified to hardcode `CONTENT_UNDERSTANDING_TEST_PREVIEW="1"` internally (breaking local opt-in behavior and making unexpected billable preview calls locally), or if `CONTENT_UNDERSTANDING_TEST_PREVIEW` leaked from the ambient test environment, `test_content_understanding_e2e.py` would still pass.
- **Suggested Fix**: Parametrize preview configuration in `test_runs_generated_suite_once_and_propagates_result` (or add a companion case) covering both `None` (using `monkeypatch.delenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", raising=False)`) and `"1"`, asserting `preview_values == [preview]`.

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

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `c461fdef660ab80ca8adb449ad01f587fd6e83ff685096b39d6b6940c2ebfa6d`.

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
- **What/why (drift-guards)**: Validate every declared CU file/directory exists, directory-prefix boundaries are explicit, and derive PythonTests setup templates plus the default sbt retry helper from live YAML. Expanded representative behavioral cases across all audited packages and previously omitted explicit inputs. README explicitly requires re-auditing when CU changes direct dependencies. Detect typos, renamed paths and newly introduced setup dependencies without a second independent hard-coded dependency list.
- **Verification**: Focused test_e2e_impact cases passed as part of the 318-test Linux run; the runner layout is independently checked against the branch's build.sbt Scala binary version, and YAML tests bind the actual upload pattern.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.
