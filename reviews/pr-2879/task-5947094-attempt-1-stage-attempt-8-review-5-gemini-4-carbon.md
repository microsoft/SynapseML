---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 5
timestamp: "2026-12-03T20:56:58Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "9ad8f9bddb1d858fc107264e72d0eadfb3cd12d46f334de0c110b5d0b2ecdd4c"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-8-review-5-gemini-4-carbon.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/ci/run_content_understanding_e2e.py` (lines 1-140) and `tools/ci/tests/test_content_understanding_e2e.py` (lines 1-398) across all branches of `preview_failure`, `run_tests`, report replacement, staging cleanup, and `PYTEST_ADDOPTS`/`addopts` isolation.
- [x] Cross-checked live test method and SBT output layout contracts against `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py`, `build.sbt`, `project/CodegenPlugin.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/CodegenConfig.scala`.
- [x] Verified selector, standalone diagnostic, pipeline gating, and documentation alignment across `tools/ci/e2e_impact.py`, `tools/ci/tests/test_e2e_impact.py`, `tools/ci/diagnose_content_understanding.py`, `tools/ci/tests/test_diagnose_content_understanding.py`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `tools/ci/README.md`, and `docs/Explore Algorithms/AI Services/Content Understanding.md` (read-only inspection plus supplied validation summary; no commands executed).

## Issues

### Issue 1: Benign staging-directory cleanup (`ENOTEMPTY`, `EEXIST`, `ENOENT`) is not verified to suppress warnings, and `ENOENT`/`EEXIST` paths are untested
- **Severity**: Medium
- **File**: tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: 322-350, 379-398
- **Description**: In `tools/ci/run_content_understanding_e2e.py` (lines 126-134), `finally` suppresses `OSError` warnings when `error.errno in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOENT)` so retained nonempty staging directories and already-removed directories do not emit `##vso[task.logissue type=warning]`. However:
  1. `test_failed_report_replacement_retains_evidence_and_pytest_failure` (lines 322-350) triggers a real `ENOTEMPTY` `OSError` during `work.rmdir()`, but lines 345-350 never assert `"staging cleanup failed" not in error` or `"type=warning" not in error`.
  2. Neither an already-removed staging directory (`errno.ENOENT`) nor the POSIX `errno.EEXIST` nonempty-directory code is exercised anywhere in `test_content_understanding_e2e.py`.
  3. `test_unexpected_staging_cleanup_failure_warns_without_changing_result` (lines 379-398) mocks `Path.rmdir` with `PermissionError("locked")` (where `error.errno` is `None` rather than a realistic OS `errno` such as `errno.EACCES`), and does not verify that the warning includes the relative staging directory path or avoids `type=error`.
- **Risk**: Deleting the `if error.errno not in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOENT):` guard in `run_content_understanding_e2e.py` leaves every existing test green, because all other tests empty `work` before `finally` and `test_failed_report_replacement_retains_evidence_and_pytest_failure` ignores extra warning lines on `stderr`. A regression in errno filtering would emit spurious Azure pipeline warnings whenever staging evidence is intentionally retained or already absent.
- **Suggested Fix**: Assert `"staging cleanup failed" not in error` and `"##vso[task.logissue type=warning]" not in error` in `test_failed_report_replacement_retains_evidence_and_pytest_failure`; add coverage for benign `errno.ENOENT` (e.g., removing `private_report.parent` during `run_tests` or raising `FileNotFoundError(errno.ENOENT, ...)` / `OSError(errno.EEXIST, ...)`) asserting no warning is logged; and in `test_unexpected_staging_cleanup_failure_warns_without_changing_result`, use an `OSError` with a real unexpected errno (e.g., `PermissionError(errno.EACCES, "locked")`) and assert `"##vso[task.logissue type=error]" not in error` plus the relative `cu-live-` directory path in `error`.

### Issue 2: Replacement-failure test omits `(nonzero_exit, SKIPPED_REPORT)` and does not assert absence of `; preview check:` when no reason applies
- **Severity**: Low
- **File**: tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: 322-350
- **Description**: `run_content_understanding_e2e.py` computes `reason = preview_failure(private_report) if result == 0 else None` (line 95) and appends `+ (f"; preview check: {reason}" if reason else "")` on `replace` `OSError` (line 109). `test_failed_report_replacement_retains_evidence_and_pytest_failure` parametrizes `[(0, PASSING_REPORT), (3, PASSING_REPORT), (0, SKIPPED_REPORT)]` and checks `if payload == SKIPPED_REPORT: assert "preview check: testcase reported skipped" in error` (lines 348-349), without an `else: assert "preview check" not in error` branch and without testing `(3, SKIPPED_REPORT)` (nonzero pytest exit alongside a non-passing report).
- **Risk**: Unconditionally formatting `; preview check: {reason}` (producing `; preview check: None` when `reason` is `None`) or running `preview_failure` on nonzero pytest exits during replacement failures would not be caught by the current assertions.
- **Suggested Fix**: Add `(3, SKIPPED_REPORT)` to the parameter list of `test_failed_report_replacement_retains_evidence_and_pytest_failure`, assert `"preview check: testcase reported skipped" in error` when `exit_code == 0 and payload == SKIPPED_REPORT`, and assert `"preview check" not in error` in the `else` branch.

### Issue 3: Preview pass-notice and canonical report-path assertions miss negative nonzero checks and relative `target/` path verification
- **Severity**: Low
- **File**: tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: 114-116, 201-206, 277-281
- **Description**: In `run_content_understanding_e2e.py` (lines 118-124), `CU preview verification passed: ...; report location: {report.relative_to(ROOT)}` is gated by `if result == 0:`. In `test_runs_generated_suite_once_and_propagates_result` (lines 114-116) and `test_verified_preview_executes_the_body_despite_inherited_options` (lines 277-281), nonzero preview runs where `replace` succeeds (`exit_code == 1` and `outcome == "fail"`) do not assert `"verification passed" not in error`. In addition, lines 116 and 206 assert only `live_report.name in error` instead of `str(live_report.relative_to(runner.ROOT)) in error` (unlike line 350, which checks the full root-relative path for retained staging reports).
- **Risk**: Removing the `if result == 0:` guard on line 118 of `run_content_understanding_e2e.py` would print `"CU preview verification passed"` on a failed pytest run (`exit_code == 1` with `SKIPPED_REPORT`) while all 45 tests continue to pass, and checking only `.name` would not catch logging a bare filename or wrong parent directory instead of the canonical `target/python-test-content-understanding-live.xml` path.
- **Suggested Fix**: Add `else: assert "verification passed" not in error` under `if preview == "1":` in `test_runs_generated_suite_once_and_propagates_result` (and for `outcome != "pass"` in `test_verified_preview_executes_the_body_despite_inherited_options`), and assert `str(live_report.relative_to(runner.ROOT)) in error` at lines 116 and 206.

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
Original generated report SHA-256: `e046aa117cf6b50a54402f278ebe50f441e3d6cc26f4eb2bea8fd8e041c1e010`.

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
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.
