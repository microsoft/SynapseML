---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 4
timestamp: "2026-12-03T20:33:55Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "3ca3f807c2bb8912327620062273f65592e712ca2f2fc239f7f64e27f7896680"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-7-review-4-gpt-6.2-astra.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `tools\ci\e2e_impact.py` from queued-merge verification through `select_outputs`. Rename-outs retain the deleted CU path; an unknown valid path can skip CU without suppressing notebook families.
- [x] Checked `pipeline.yaml:765–879`: only the cognitive JAR snapshot, CU credential fetch, live suite and semantic notebook consume the new gate. Preview opt-in is scoped to the live suite; ordinary Python tests, result publication and coverage retain their conditions.
- [x] Compared `tools\ci\run_content_understanding_e2e.py` with the real preview method and `tools\ci\tests\test_content_understanding_e2e.py`. Verification reads the invocation’s `pending.xml`, not the public report, and rejects a skipped, failed or errored matching case.
- [x] Checked `tools\ci\diagnose_content_understanding.py`: argument parsing precedes handler dispatch, the removed option is rejected, and inspection still uses GET requests.
- [ ] The supplied validation is offline; it does not establish Azure scheduling or live preview execution.

## Issues

### Issue 1: A publication error misreports a verified preview pass
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 71–76, 98–112
- **Description**: When pytest exits zero and the private report proves the case passed, a subsequent `replace()` failure logs that the named testcase “did not pass.” The existing replacement-error test constructs exactly this case with a passing report and a locked destination. On a nonzero pytest exit, the runner does not inspect the testcase outcome at all.
- **Risk**: Azure attributes a report-publication problem to the live test, potentially prompting a billable rerun when the passing evidence is already at the logged staging path.
- **Suggested Fix**: Log replacement failure as a publication error without asserting a testcase outcome. Keep the staged path, any independently established verification reason, and the current exit-code handling.

### Issue 2: Unexpected staging cleanup failures are silent
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 117–121
- **Description**: The `rmdir()` handler suppresses every `OSError`, not just the expected nonempty-directory error. After successful publication the staging directory is empty; if removal is denied, the runner returns success without identifying the directory it left behind.
- **Risk**: Repeated cleanup failures can accumulate empty `cu-live-*` directories without any indication that cleanup failed.
- **Suggested Fix**: Ignore the expected nonempty or already-removed cases. For other cleanup errors, log the relative staging path and exception type without masking the pytest result.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Publication and testcase execution have distinct outcomes.
- **How verified**: Traced the zero-exit, passing-report branch in `test_failed_report_replacement_retains_evidence_and_pytest_failure` to the emitted message.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: Intentional evidence retention should not hide failure to remove an empty directory.
- **How verified**: Traced successful replacement through the `finally` block; unexpected removal errors take the same silent path as a deliberately retained report.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `05c455313f29aa77b5f2b80e0c7619dfb9496ecc074188397cf670ec5c052657`.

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
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.
