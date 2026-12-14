---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 3
timestamp: "2026-12-03T20:32:29Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "853a27a297701d5fdf16a77062989d4b37cd5375dfef5cee3d9043016abdb613"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-7-review-3-gpt-6.2-astra.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `changed_paths` through `select_outputs` in `tools\ci\e2e_impact.py`: both selectors use the same verified merge diff, rename-out exposes the deleted CU path, and uncertain detection retains coverage.
- [x] Checked `pipeline.yaml` against `test_cu_live_validation_reuses_shared_foundry_and_existing_pr_approval`: only the four CU steps consume the new gate; ordinary Python tests, result publication, and coverage retain their conditions.
- [x] Compared the actual preview unittest with `tools\ci\run_content_understanding_e2e.py` and its subprocess tests. The runner checks its own pending report, rejects skipped matching cases, and clears inherited pytest options only for preview opt-in.
- [x] Traced report publication and cleanup against `tools\ci\tests\test_content_understanding_e2e.py`. The tests distinguish read and replacement failures and check normal directory removal; the cleanup error path below is separate.

## Issues

### Issue 1: Unexpected staging-directory cleanup failures are silent
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 117–121
- **Description**: The `finally` block suppresses every `OSError` from `work.rmdir()`. After a successful report replacement the directory is empty, but a `PermissionError` removing it—for example, from a Windows directory lock—is treated exactly like deliberately retaining a failed report.
- **Risk**: The preview verdict remains valid, but repeated runs in a reused checkout can leave empty `target\cu-live-*` directories without any indication that cleanup failed.
- **Suggested Fix**: Suppress the expected nonempty or already-removed directory cases. For other removal errors, log a warning with the relative staging path and exception type without overriding the pytest or verification result.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Retaining unpublished evidence is intentional; silently ignoring failure to remove an empty directory is not necessary for that behavior.
- **How verified**: Identified by source inspection. The existing permission-error test targets `Path.replace`, not `work.rmdir`; no fix has been verified.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `0edbf7372e9575fc32533913ea4895fdc6be25395057f623564ebd68bf91c915`.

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
