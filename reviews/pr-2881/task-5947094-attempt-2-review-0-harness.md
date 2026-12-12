---
producer: "review-code"
schema_version: 1
tier: "Low"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 2
stage_attempt: null
round: 0
timestamp: "2026-12-03T22:53:56Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "0a23a1141c7817e645e3f8f83e3f3ae26e9e1a9431c4a50b9ea691a75d626d78"
---

## Provenance Summary
- **Tier**: Low
- **Round**: 0 (harness, not a lens)
- **Outcome**: issues_found

## Provenance Checklist
- [x] Input snapshot recorded: SHA-256 `0a23a1141c7817e645e3f8f83e3f3ae26e9e1a9431c4a50b9ea691a75d626d78`.
- [x] Supplied harness response or failure diagnostic preserved below.

## Harness Response

## Review Summary
- **Round**: 0
- **Theme**: Low harness review
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews/pr-2881/task-5947094-attempt-2-review-0-harness.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the preview path in `tools/ci/run_content_understanding_e2e.py` (lines 89-146) and followed every exit. The two `FileNotFoundError` branches are at lines 100-103 (no report was produced) and 104-110 (the report disappeared). Other `OSError` failures are at 112-118, a failed preview check at 119-124, a pass at 125-129, and the new nonzero-exit location message at 131-135. Cleanup in `finally` is at 137-146. A nonzero pytest exit code is kept by `result or 1`, and `finally` never changes the return value.
- [x] Checked the "staging report no longer available" claim on POSIX. `work` is created inside `report.parent` (lines 90-91), so the destination folder exists whenever the staging file exists. A `FileNotFoundError` from `replace` therefore means the source is missing, and `rmdir` then succeeds on the empty folder. Test line 458 is consistent with this.
- [x] Checked `test_report_disappearance_after_verification_is_a_publication_error` (test lines 431-458). `lose_report` deletes the file and then calls the real `Path.replace`. That raises `FileNotFoundError` on POSIX (ENOENT) and on Windows (ERROR_FILE_NOT_FOUND maps to ENOENT), so the test reaches the new branch at lines 104-110.
- [x] Checked compound failures in `test_failed_report_replacement_retains_evidence_and_pytest_failure` (test lines 329-367). `reason` is only computed when `result == 0` (runner line 95), so the new `(3, SKIPPED_REPORT)` case correctly leaves out "preview check:" and returns 3. The real `rmdir` on the retained staging file raises ENOTEMPTY on Linux and Windows (ERROR_DIR_NOT_EMPTY maps to ENOTEMPTY). That error is suppressed, which matches the new "no warning" assertions.
- [x] Checked `test_staging_cleanup_errors_preserve_pytest_result` (test lines 396-428). Under PEP 3151, `OSError(errno.EACCES/ENOENT/EEXIST, msg)` creates `PermissionError`, `FileNotFoundError` or `FileExistsError`. This matches the runner's suppression tuple at line 141 and the expected "(PermissionError)" text.
- [x] Checked the canonical-location assertions (test lines 117 and 121). `str(live_report.relative_to(runner.ROOT))` produces the same text as the runner's f-string `report.relative_to(ROOT)` on both POSIX and Windows paths.
- [x] Checked the sentinel comparison (runner line 100) against where the string is produced (line 26), and found the indirect test guard at test line 200.
- [x] Read the formatting of the new lines by eye. They look black-compliant: no line exceeds 88 characters, and the split calls keep their magic trailing commas.
- [ ] I did not run pytest, black or CI because this is a read-only review. I relied on the supplied evidence (52 runner cases passed on Linux and Windows; 327 tests passed on Linux) without reproducing it.

## Issues

### Issue 1: Tests never check that the canonical report location is left out when no report was published
- **Severity**: Low
- **File**: tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: 118-121, 449-458
- **Description**: The runner only names the canonical report location after a successful `replace`. The new nonzero-exit message is at runner lines 131-135, and the new `FileNotFoundError` branch (lines 104-110) names the staging path instead. The tests only check that the location is present, for exit codes 0 and 1 (lines 117 and 121). They never check that it is absent when nothing was published:
  - In the exit-5 case (lines 118-121), no report is produced and nothing checks that the location is missing from stderr.
  - The report-disappearance test (lines 449-458) has no such check either.
  - The disappearance test is named "publication error" but does not assert that `##vso[task.logissue type=error]` is emitted.

  The zero-exit, no-report case does check for absence (lines 206-209), so the authors treat this as important. The nonzero and disappearance paths have no equivalent check.
- **Risk**: The runner leaves any existing canonical report in place when no fresh report is published (asserted at test lines 203-205). Some regressions would therefore still pass the suite while pointing readers at a missing file or, in a reused workspace, an older run's report. Examples: printing "CU live report location" before or regardless of a successful `replace`, or adding the canonical path to the disappearance message. Changing the disappearance annotation from error to warning would also go unnoticed.
- **Suggested Fix**: In `test_runs_generated_suite_once_and_propagates_result`, add `elif exit_code == 5: assert str(live_report.relative_to(runner.ROOT)) not in error`. In `test_report_disappearance_after_verification_is_a_publication_error`, add `assert str(live_report.relative_to(runner.ROOT)) not in error` and `assert "##vso[task.logissue type=error]" in error`.

### Issue 2: Branch choice depends on matching a copy of a human-readable message
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 26, 100
- **Description**: The new `FileNotFoundError` handler compares `reason` to the literal `"no JUnit report was produced"`. This is how it tells "never produced" apart from "disappeared after verification". The same text is written separately in `preview_failure` (line 26), so which branch runs depends on a log message.
- **Risk**: Someone could reword the message at line 26 and miss line 100. A report that was never produced would then be logged as "report replacement failed (FileNotFoundError); staging report no longer available …; preview check: <new text>" instead of "did not pass". The exit code would still be 1; only the diagnostic would be wrong. The suite would catch this only indirectly, through the `runner.PREVIEW_TEST_NAME in error` assertion at test line 200, because the replacement-failure message does not include the test name.
- **Suggested Fix**: Add a module-level constant such as `NO_REPORT = "no JUnit report was produced"`. Return it from `preview_failure`, compare `reason == NO_REPORT` at line 100, and use the same constant in the tests.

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

{
  "tier": "Low",
  "source": {"tier":"User requested one small review of the remaining fixes only.","reviewer":"Driver selected one complementary model from the previously authorized CI reviewer set."},
  "changeSize":"Two small diagnostic branches and focused runner tests.",
  "cyclomaticComplexity":"Limited to report replacement, messaging and test coverage; no selector changes.",
  "rationale":"One read-only review of the immutable two-file delta; no new six-lens batch, automatic retry or change to the PR.",
  "primaryModel":"gpt-6.2-astra",
  "reviewers":["claude-opus-5.5"],
  "reasoning":{"supportedIntersection":["low","medium","high","xhigh","max"],"selectedMaximum":"max"},
  "modelAccess":{"accountClass":"Microsoft enterprise-managed GitHub Copilot","route":"Authenticated installed Copilot CLI","authorizationSource":"User requested the focused review; previously verified Copilot route","restrictions":"Read-only tools; exact model; no yolo"},
  "overrideSource":"Current user request: small review, do not affect the current CI gate.",
  "reviewedCommit":"76e985681b80cb139d6122451bc7718447bc6190",
  "sourceDiffSha256":"2b19cc3b2bcdcf7b860c2152eb9317a7b0812bf38c502cd38fc3fc531600ac1b"
}

## Publication note

Reviewed on `76e985681b80cb139d6122451bc7718447bc6190`. Both low-severity findings above are resolved by the two-file runner patch: missing-report diagnostics share `NO_REPORT`, and tests reject unpublished report paths and require the Azure error annotation on disappearance. The runner suite passed 52 tests on Windows and Linux; the focused follow-up (attempt 3) returned CLEAN.
