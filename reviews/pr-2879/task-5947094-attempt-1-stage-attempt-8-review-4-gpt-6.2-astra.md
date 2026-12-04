---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 4
timestamp: "2026-12-03T20:53:04Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "acde40d3161a1e69d6b0030b925832cba2c16872790ccd4aef37ee82c47c2a51"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-8-review-4-gpt-6.2-astra.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `pipeline.yaml:847–875` through `tools\ci\run_content_understanding_e2e.py:87–97`: verification reads the invocation’s private `pending.xml`; only the canonical filename matches the Azure upload glob.
- [x] Matched the runner’s exact opt-in and testcase name to `cognitive\src\test\python\synapsemltest\services\test_ContentUnderstandingE2E.py:116–135`. The parser rejects skipped, failed or errored copies of that case without rejecting unrelated skips.
- [x] Cross-checked the generated working directory against `build.sbt:34` and the Python test working directory in `project\CodegenPlugin.scala:336–349`.
- [x] Inspected the subprocess, replacement, denied-read and cleanup cases in `tools\ci\tests\test_content_understanding_e2e.py:251–398`. The replacement test injects `PermissionError`; its assertions do not cover a report disappearing after verification.

## Issues

### Issue 1: A report lost during publication is logged as a failed preview test
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 95–110
- **Description**: If the runner reads a passing report and the staging file disappears before `replace()`, `reason` is `None`. The `FileNotFoundError` handler then says the preview “did not pass” because “no JUnit report was produced.” The report was produced and verified; publication failed. If verification instead found a skipped case, the same handler reports only the skip and omits the publication failure.
- **Risk**: The exit code correctly indicates failure, but the Azure issue directs maintainers to investigate or rerun the live test rather than investigate the missing artifact.
- **Suggested Fix**: Distinguish absence at verification from disappearance at replacement using the existing read outcome, without another metadata probe. Report the latter as a publication error and append any independent preview failure reason. Cover removal between a successful read and replacement.

### Issue 2: A failing pytest run leaves only a stale report path in the log
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 94–97, 118–127
- **Description**: When pytest returns nonzero and produces XML, `replace()` moves the report successfully, but the runner prints the canonical location only for a zero result. Pytest’s generated-report message therefore points to `pending.xml`, which no longer exists. Before staging was introduced, that message pointed to the public report.
- **Risk**: Someone following the report path while diagnosing a real test failure cannot find the evidence there, even though the canonical report is available.
- **Suggested Fix**: After successful replacement on a nonzero result, log the canonical path as a publication notice. Preserve pytest’s exit code and do not claim preview verification.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: The diagnostic must distinguish a missing input from a failed publication.
- **How verified**: Static trace of the read and replacement handlers; no fix verified.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: The failure log should point to the report that survives staging cleanup.
- **How verified**: Static trace of the nonzero pytest path after successful replacement; no fix verified.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `da874f7ad52444e7498a4fc4f9847bf5532190a38d7bbd8ab3406713b630f9a9`.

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
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.
