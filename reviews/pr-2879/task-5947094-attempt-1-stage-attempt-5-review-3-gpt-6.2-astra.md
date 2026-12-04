---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 3
timestamp: "2026-12-03T19:41:25Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "e3df93202ec468c6b5cbaea97857fe86686099e8b0767d744e501e00bb8a6af6"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-5-review-3-gpt-6.2-astra.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `select_changed_paths` and `select_outputs` in `tools\ci\e2e_impact.py`: notebook and CU decisions share the verified diff, but an unknown valid path enables notebooks without enabling CU. Missing history, invalid paths, and the full override retain CU.
- [x] Checked `pipeline.yaml:762-881`: the CU output gates the snapshot, credential fetch, live suite, and semantic notebook. Ordinary Python tests and coverage retain their conditions. The test-result publisher searches the checkout recursively after success or failure.
- [x] Matched `PREVIEW_TEST_NAME` to the opt-in method in `cognitive\src\test\python\synapsemltest\services\test_ContentUnderstandingE2E.py`. Inspected the setup-only, setup-plan, malformed-report, and overlapping-writer cases in `tools\ci\tests\test_content_understanding_e2e.py`.
- [x] Compared the diagnostic removal with `tools\ci\diagnose_content_understanding.py:171-228`: argument parsing precedes dispatch, and the surviving inspection path constructs only GET requests.
- [ ] The supplied validation is offline; it establishes neither Azure scheduling nor live preview execution.

## Issues

### Issue 1: Starting a run removes another run’s published report
- **Severity**: Medium
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 83-91
- **Description**: `report.unlink()` removes the public result before the new pytest process starts. If run A has published and run B starts before A’s consumer reads it, the consumer sees no report. If B cannot start pytest because its generated test directory is missing, A’s report is lost without a replacement.
- **Risk**: A completed run can lose its evidence even though each invocation verifies its own private XML correctly.
- **Suggested Fix**: Leave the public file in place until `private_report.replace(report)`. If a run produces no report, exclude the old result from that run’s upload using attempt-specific publication state rather than deleting another run’s result. Cover the interleaving where B produces nothing.

### Issue 2: The private staging filename matches Azure’s publication glob
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 85-86
- **Description**: The staging file is named `python-test-content-understanding-live.xml` under `target\cu-live-*`. It therefore matches `**/python-test-*.xml` at `pipeline.yaml:874` before verification or replacement. If the runner process terminates before temporary-directory cleanup, the failure-path publisher can discover that file directly.
- **Risk**: Azure can ingest partial or duplicate results instead of only the report deliberately published by the runner.
- **Suggested Fix**: Use a staging basename outside the publisher glob, such as `pending.xml`, on the same filesystem. Rename it to the standard name only at publication and retain the public filename in diagnostics.

### Issue 3: Unsupported XML encodings bypass the safe failure message
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 14-18
- **Description**: `ElementTree.parse` can raise `LookupError` for an unknown declared encoding or `ValueError` for an unsupported multibyte encoding. Neither is caught by the report-read handler.
- **Risk**: The gate still fails, but prints a traceback that can include report-supplied text instead of the required safe reason and preview testcase name.
- **Suggested Fix**: Handle codec lookup and decoding errors around `ET.parse` using the existing type-only diagnostic. Add a report with an unsupported encoding declaration to the malformed-report cases.

### Issue 4: The CI README overstates what a failed run’s report proves
- **Severity**: Low
- **File**: `tools\ci\README.md`
- **Line(s)**: 181-185
- **Description**: The README says each run validates its private report before publishing. The runner correctly skips `preview_failure` on a nonzero pytest exit and still publishes any report produced.
- **Risk**: A maintainer investigating a failed build could mistake the presence of the public XML for evidence that the runner parsed it and checked the preview case.
- **Suggested Fix**: State that verification is required to accept a zero pytest exit. On a nonzero exit, the pytest failure is preserved and any report is published for diagnosis without that check.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Private verification does not require deleting the public result.
- **How verified**: Source inspection; the existing freshness test explicitly asserts public-file absence before pytest writes.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: Only the published filename should be discoverable by the result collector.
- **How verified**: Compared the staged pathname with the literal Azure publication glob.

### Issue 3
- **Status**: Open
- **What changed**: Pending.
- **Why**: Encoding errors need the same controlled failure path as other unreadable XML.
- **How verified**: Inspected the exception handler and malformed-report fixtures; neither covers unsupported encodings.

### Issue 4
- **Status**: Open
- **What changed**: Pending.
- **Why**: Publishing diagnostic output and verifying a passing preview are distinct outcomes.
- **How verified**: Compared the README with the zero-exit guard at `tools\ci\run_content_understanding_e2e.py:55-56` and publication at lines 89-91.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `d80d2724f7d27ede2d700f3b0cc627e7474d93dd7b8b3c82b5003181ce118ae4`.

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

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
