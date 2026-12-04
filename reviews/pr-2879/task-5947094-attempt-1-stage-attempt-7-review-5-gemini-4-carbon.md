---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 5
timestamp: "2026-12-03T20:36:11Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "61eb1bdb0313d9b285eaf1250e4152441018c2a19b83276e9894b5050921ee14"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-7-review-5-gemini-4-carbon.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/ci/run_content_understanding_e2e.py` (lines 1-126) alongside `tools/ci/tests/test_content_understanding_e2e.py` (lines 1-349), `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py` (lines 1-196), and `build.sbt` (lines 1-60) to verify preview XML validation branches, `addopts` override handling, atomic staging/replacement paths, and AST/Scala-version contract checks.
- [x] Inspected `tools/ci/e2e_impact.py` (lines 1-276) alongside `tools/ci/tests/test_e2e_impact.py` (lines 1-740), `templates/conda.yml`, `templates/kv.yml`, `templates/sbt_cache.yml`, `templates/update_cli.yml`, and `tools/ci/sbt_retry.sh` to verify audited CU file/prefix existence checks, merge-commit git diff/rename/deletion tests, fail-open uncertainty coverage, and CLI output assertions.
- [x] Inspected `tools/ci/diagnose_content_understanding.py` (lines 1-232) and `tools/ci/tests/test_diagnose_content_understanding.py` (lines 1-491), confirming `configure_defaults` removal, CLI rejection of `--configure-defaults` without network/handler calls, dispatch isolation for `None`/`[]`/`["--inspect-models"]`, and `--help` mutation warning assertions.
- [x] Inspected `pipeline.yaml` (lines 50-165, 760-885), `tools/ci/tests/test_pipeline_yaml.py` (lines 112-238, 375-385), `tools/ci/README.md` (lines 100-230), and `docs/Explore Algorithms/AI Services/Content Understanding.md` (lines 718-765) to verify removal of diagnostic pipeline parameters/job, `runContentUnderstandingLive` step gating, `PublishTestResults@2` upload glob binding, and coverage upload preservation, plus reviewed the supplied Linux/Windows offline validation summary without claiming local test execution.

## Issues

### Issue 1: `preview_failure()` testcase-name filter is never tested with non-matching `<testcase>` elements
- **Severity**: Medium
- **File**: `tools/ci/tests/test_content_understanding_e2e.py`
- **Line(s)**: 121-159, 265-279
- **Description**: In `tools/ci/run_content_understanding_e2e.py` (lines 34-45), `preview_failure()` filters JUnit `<testcase>` elements using `if case.get("name") == PREVIEW_TEST_NAME` and checks `<skipped>`, `<failure>`, and `<error>` children only on those matching cases. However, every XML fixture in `test_content_understanding_e2e.py` either contains zero `<testcase>` elements inside `<testsuite>` (`"<testsuite/>"`, `"<testsuites><testcase .../></testsuites>"`) or contains exclusively `<testcase>` elements already named `runner.PREVIEW_TEST_NAME` (`PASSING_REPORT`, `SKIPPED_REPORT`, the duplicate-preview error case, and the single-method synthetic `unittest.TestCase` in `test_verified_preview_executes_the_body_despite_inherited_options`). Neither direction of the `name == PREVIEW_TEST_NAME` filter is tested against non-matching testcases: (1) a suite with passing GA `<testcase name="test_pdf_range_through_generated_transformer"/>` elements and no `PREVIEW_TEST_NAME` case, and (2) a suite with an unrelated skipped `<testcase name="test_other"><skipped/></testcase>` alongside a passing `PREVIEW_TEST_NAME` case.
- **Risk**: If the `case.get("name") == PREVIEW_TEST_NAME` predicate were regressed (for example, matching any `<testcase>` with a `name` attribute, or checking `<skipped/>` across all testcases in the suite instead of only `PREVIEW_TEST_NAME`), every existing test in `test_content_understanding_e2e.py` would still pass, allowing a GA-only JUnit report to falsely certify preview execution or an unrelated skipped test to fail the run.
- **Suggested Fix**: Add a negative case to `test_opted_in_preview_requires_a_fresh_passing_report` where `<testsuite>` contains passing `<testcase name='test_other_ga_case'/>` (and/or a nameless `<testcase/>`) without `runner.PREVIEW_TEST_NAME` and assert `"testcase not found"` is reported; and add a positive case where `<testsuites>` / `<testsuite>` includes `<testcase name='test_other_case'><skipped/></testcase>` alongside a passing `<testcase name='{runner.PREVIEW_TEST_NAME}'/>`, asserting `runner.main() == 0`.

### Issue 2: Untested compound error branch when both preview verification and report replacement fail
- **Severity**: Low
- **File**: `tools/ci/tests/test_content_understanding_e2e.py`
- **Line(s)**: 299-323
- **Description**: In `tools/ci/run_content_understanding_e2e.py` (lines 98-112), when `result == 0`, `reason = preview_failure(private_report)` is computed before `private_report.replace(report)` so that an `OSError` during replacement preserves both failure reasons via `f"report replacement failed ({type(error).__name__})" + (f"; {reason}" if reason else "")`. In `test_failed_report_replacement_retains_evidence_and_pytest_failure`, `private_report` is always populated with `PASSING_REPORT` for `exit_code` `0` and `3`, making `reason` `None` in every parametrized case and leaving the truthy `f"; {reason}"` branch untested.
- **Risk**: A regression that drops `reason` when `Path.replace` fails after a zero-exit skipped or invalid preview run would not fail any test, hiding the underlying preview verification failure behind the filesystem error in CI logs.
- **Suggested Fix**: Add a case to `test_failed_report_replacement_retains_evidence_and_pytest_failure` where `exit_code == 0` and `private_report` contains `SKIPPED_REPORT` while `Path.replace` raises `PermissionError`, asserting `runner.main() == 1` and `"report replacement failed (PermissionError); testcase reported skipped" in error`.

### Issue 3: Missing negative location and empty-staging cleanup assertions on the no-report (`FileNotFoundError`) path
- **Severity**: Low
- **File**: `tools/ci/tests/test_content_understanding_e2e.py`
- **Line(s)**: 98-104, 160-190
- **Description**: When pytest produces no `pending.xml`, `private_report.replace(report)` raises `FileNotFoundError` (`tools/ci/run_content_understanding_e2e.py` lines 101-105): on `result == 0`, `preview_error` is called without `location` so it does not cite a pre-existing stale public `python-test-content-understanding-live.xml`, and `finally: work.rmdir()` removes the empty `cu-live-*` directory. In `test_opted_in_preview_requires_a_fresh_passing_report`, `live_report` is pre-populated before `runner.main()`, yet for `payload is None` (lines 186-189) the test asserts only `"no JUnit report was produced" in error` without asserting `"report location:" not in error` or `live_report.name not in error`, and neither that test nor `test_runs_generated_suite_once_and_propagates_result` (`exit_code == 5`, `preview == "1"`) asserts that the empty `cu-live-*` directory was removed.
- **Risk**: Passing `report` to `preview_error` in the `FileNotFoundError` handler would falsely point CI logs at a stale passing public report from a prior run while `test_opted_in_preview_requires_a_fresh_passing_report` still passed; similarly, leaving empty `cu-live-*` directories behind when no report is written would go undetected in both tests.
- **Suggested Fix**: In `test_opted_in_preview_requires_a_fresh_passing_report`, when `payload is None`, assert `"report location:" not in error`, `live_report.name not in error`, and `list(live_report.parent.iterdir()) == [live_report]`; in `test_runs_generated_suite_once_and_propagates_result` when `exit_code == 5`, assert `list(live_report.parent.iterdir()) == []`.

### Issue 4: Preview `addopts`-override stderr notice and non-echoing contract are not asserted
- **Severity**: Low
- **File**: `tools/ci/tests/test_content_understanding_e2e.py`
- **Line(s)**: 65, 104-115
- **Description**: `run_tests()` in `tools/ci/run_content_understanding_e2e.py` (lines 59-65) logs `"CU preview verification: ignoring inherited PYTEST_ADDOPTS and ini addopts."` to `sys.stderr` when `preview_requested` is `True` (a documented behavior in `tools/ci/README.md` lines 188-190) and logs nothing when `preview_requested` is `False`. In `test_runs_generated_suite_once_and_propagates_result`, line 104 reads `capsys.readouterr().err` solely to check `"##vso[task.logissue" not in ...`, never asserting that the notice is emitted on `preview == "1"`, suppressed on `preview != "1"`, and does not echo raw `PYTEST_ADDOPTS` values.
- **Risk**: Removing the explanatory stderr notice, printing it unconditionally on non-preview runs, or echoing untrusted/sensitive `PYTEST_ADDOPTS` contents to CI stderr would not be caught by offline tests.
- **Suggested Fix**: Set a distinct value in `PYTEST_ADDOPTS` (for example, `"--setup-only inherited-addopt-sentinel"`), capture `err = capsys.readouterr().err` once in `test_runs_generated_suite_once_and_propagates_result`, assert `"ignoring inherited PYTEST_ADDOPTS and ini addopts" in err` for `preview == "1"`, assert `err == ""` for `preview != "1"`, and assert `"inherited-addopt-sentinel" not in err`.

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

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `bb553183cedd192a58aeb3d11da8489a7cee9919e9cb98ada6a6f561c5b91159`.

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

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.
