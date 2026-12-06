---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 6
round: 3
timestamp: "2026-12-03T20:00:13Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "b6a7ae6b9c926a62ce25ff898053252c78118504cf9ea2337ec9813e60b04378"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-6-review-3-gpt-6.2-astra.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced deletion, rename-out, and missing-history cases through `tools\ci\e2e_impact.py` and `tools\ci\tests\test_e2e_impact.py`. Uncertain detection retains CU; a verified unrelated path skips it independently of notebook selection.
- [x] Checked `pipeline.yaml`: the CU output gates the four requested steps, not ordinary Python tests or coverage. Test-result publication still runs on failure.
- [x] Compared `tools\ci\run_content_understanding_e2e.py` with the preview method in `test_ContentUnderstandingE2E.py` and the offline entry-point tests. Those tests cover inherited setup options, stale public XML, and unsuccessful preview cases, but not failure to inspect or publish the private file.
- [x] Checked `tools\ci\diagnose_content_understanding.py` against the supplied diff: argument parsing rejects the removed option before dispatch, and the surviving HTTP implementations are unchanged.
- [ ] Live Azure scheduling and preview execution were not demonstrated by the supplied offline validation.

## Issues

### Issue 1: A publication failure discards the fresh report and masks pytest’s exit code
- **Severity**: Medium
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 91–97
- **Description**: If the existing public XML is open without delete sharing on Windows, `private_report.replace(report)` raises even though pytest wrote `pending.xml`. The exception in `finally` overrides pytest’s return code, and `TemporaryDirectory` then deletes the fresh report.
- **Risk**: The step fails, but a distinct pytest result such as exit 3 becomes a generic exit 1. The only report left for inspection or upload can be an older passing result.
- **Suggested Fix**: Preserve the pytest status separately from publication. If atomic replacement fails, retain the private report outside the upload glob, log where it can be recovered, and return the original nonzero status or fail an otherwise successful run. Cover both outcomes with a forced replacement error.

### Issue 2: A second filesystem lookup can suppress the unreadable-report diagnostic
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 59–71, 95–97
- **Description**: After `preview_failure` catches a read error, `report.is_file()` performs another lookup before emitting the Azure log issue. On Python 3.10/3.11, if directory traversal is denied, both opening and statting the file raise `PermissionError`. The annotation is never printed, and `finally` repeats the failing lookup.
- **Risk**: An opted-in run fails with a traceback instead of the required safe reason distinguishing an inaccessible report from an absent one.
- **Suggested Fix**: Classify `FileNotFoundError` separately at the original read and emit other read failures without another stat. Handle publication errors separately and add a case where both reading and statting the private path are denied.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Publication failure must not erase the only fresh evidence or mask a nonzero pytest result.
- **How verified**: Traced the return through `finally` and temporary-directory cleanup; fix verification is pending.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: Reporting a read failure should not depend on another successful lookup of the same path.
- **How verified**: Traced the read-error branch to the `is_file()` call preceding `task.logissue`; fix verification is pending.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `95024cc38913cfe48f716c137c35b3f62a8845e0e870a2c27407bfc4f0712e05`.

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

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.
