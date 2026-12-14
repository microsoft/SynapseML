---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 3
timestamp: "2026-12-03T20:51:39Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "e57e6fde933778cf1e66c86819409938f7490cf5841368bcb66c5d92aaa2ad0b"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-8-review-3-gpt-6.2-astra.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Matched the preview method in `cognitive\src\test\python\synapsemltest\services\test_ContentUnderstandingE2E.py` to the runner’s JUnit check. It rejects skipped, failed, or errored instances of that method without rejecting unrelated skips.
- [x] Traced `pending.xml` from its per-invocation directory through verification and atomic replacement in `tools\ci\run_content_understanding_e2e.py`. Verification never reads the old public report, and `pipeline.yaml`’s upload glob excludes the private file.
- [x] Compared the missing-report and replacement-failure cases in `tools\ci\tests\test_content_understanding_e2e.py:174-207,325-350`. The former starts without a private report; the latter injects `PermissionError`. Neither covers a report disappearing after verification.

## Issues

### Issue 1: A report lost after verification is mislabeled as a preview failure
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 95-104
- **Description**: If verification reads a passing report, `reason` is `None`. If the file then disappears before `replace()`, the `FileNotFoundError` handler says the preview “did not pass” because “no JUnit report was produced.” The runner just read that report. If verification instead found a skip, the same handler reports only the skip and omits the publication failure.
- **Risk**: The step correctly fails, but its Azure diagnostic directs maintainers to the preview test rather than explaining why the verified report was not published.
- **Suggested Fix**: Use the initial read outcome to distinguish a report missing at verification from one lost at publication, without another filesystem probe. For the latter, log the replacement error and staging path, appending any independent preview failure reason. Cover this by removing the staged file between verification and replacement.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: A failed publication must not overwrite the diagnostic for a known preview outcome.
- **How verified**: Read-only trace of a successful parse followed by `FileNotFoundError` from `replace()`; no fix verified.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `f62568b9f4f4a3cc7b9cc8d2bd47f5ea2d55d38bbd61eee21c55fffb6ff6ec13`.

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
