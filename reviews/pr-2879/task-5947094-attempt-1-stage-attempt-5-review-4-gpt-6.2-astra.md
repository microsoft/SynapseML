---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 4
timestamp: "2026-12-03T19:41:51Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "0edc682aa1af50b71c6c0b195a658f9ba2650c1dc4db6e7c8695382cf59ae314"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-5-review-4-gpt-6.2-astra.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `select_changed_paths` through `select_outputs` in `tools\ci\e2e_impact.py`. Both decisions use the same verified diff; an unmatched valid path can skip CU independently of notebooks, while uncertain detection retains both.
- [x] Checked `pipeline.yaml:763-883`: the JAR snapshot, CU credential fetch, live suite, and semantic notebook share the cognitive-step gate. Ordinary Python tests and coverage publication remain outside it.
- [x] Compared the runner with `test_ContentUnderstandingE2E.py:116-133`: the preview variable, exact testcase name, and `prebuilt-layout` analyzer agree. Inspected the subprocess and overlapping-writer cases in `tools\ci\tests\test_content_understanding_e2e.py`.
- [x] Checked `tools\ci\diagnose_content_understanding.py:171-228` against its dispatch tests: argument parsing rejects the removed option before either handler runs, and inspection retains its two GET requests and existing status behavior.
- [ ] Azure scheduling and live preview execution are not established by the supplied offline validation.

## Issues

### Issue 1: Starting a preview run deletes the last published report
- **Severity**: Medium
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 83-91
- **Description**: `report.unlink()` removes the public XML before pytest starts. Readers therefore see the old report disappear for the entire live run, rather than seeing it atomically replaced after verification. The verifier reads only `private_report`, so deleting the public file is unnecessary for freshness.
- **Risk**: A second invocation that produces no report can erase the first invocation’s completed evidence without publishing a replacement.
- **Suggested Fix**: Leave the public file untouched until `private_report.replace(report)`. Update the stale-report test to verify that a missing private report fails despite the public report remaining present.

### Issue 2: The private report matches Azure’s test-result publication glob
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 85-86
- **Description**: The staging directory is under the checkout, and its XML uses the public basename. It therefore matches `**/python-test-*.xml` at `pipeline.yaml:874` before verification or promotion.
- **Risk**: An interrupted runner can leave an unverified or partial report for the `succeededOrFailed()` publisher. With overlapping runs, the publisher can collect both a finalized report and another invocation’s staging file.
- **Suggested Fix**: Use a staging basename outside the publication glob, keeping the file on the same filesystem for atomic replacement. Keep failure messages pointed at the canonical public filename.

### Issue 3: Unsupported XML encodings escape the safe report-error path
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 14-18
- **Description**: `ElementTree.parse` can raise `LookupError` for an unknown encoding declaration or `ValueError` for an unsupported multibyte encoding. Neither is caught by the `OSError` and `ParseError` handler.
- **Risk**: The run still fails, but emits a traceback that can include report-controlled encoding text instead of the required safe preview-failure reason.
- **Suggested Fix**: Handle encoding lookup and decoding errors within the parse block, returning a fixed reason or exception type. Add an entrypoint case with an unsupported XML encoding declaration.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Publication should preserve the last completed result until a replacement is ready.
- **How verified**: Traced `unlink`, private verification, and conditional `replace`; the test at `tools\ci\tests\test_content_understanding_e2e.py:133` currently asserts the publication gap.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: Staging files should not be eligible for result collection.
- **How verified**: Compared the staging path at runner lines 85-86 with the recursive publisher pattern at `pipeline.yaml:874`.

### Issue 3
- **Status**: Open
- **What changed**: Pending.
- **Why**: Unreadable reports need a controlled diagnostic regardless of which parsing exception occurs.
- **How verified**: Inspected the exception handler and the malformed-XML fixture at `tools\ci\tests\test_content_understanding_e2e.py:110`; that fixture covers `ParseError`, not an encoding lookup failure.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `1901ea899cbebbb4bf0c407a7637fdf6df5412d2dfc4a66f70acd1bc0d61f581`.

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
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.
