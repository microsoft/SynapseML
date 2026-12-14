---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 6
timestamp: "2026-12-03T20:39:05Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "db2c549e4f213339b1c56ea40a5fe1e31c89a5025d1329d6e7071c5bc7fb8bc9"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-7-review-6-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Preview runner** (`tools/ci/run_content_understanding_e2e.py`, lines 1-126), read in full:
  - The private report `target/cu-live-*/pending.xml` is outside the `**/python-test-*.xml` glob.
  - `Path.replace` moves the file within one directory, so the swap is atomic.
  - The `FileNotFoundError` branch logs no location. The `OSError` branch logs the staging path and returns `result or 1`.
  - Verification reasons name the public path only after a successful replacement.
  - `finally` removes only an empty staging directory.
  - Preview runs set `PYTEST_ADDOPTS=""` and pass `--override-ini=addopts=`. Other runs pass `env=None`.
- [x] **Pipeline wiring** (`pipeline.yaml`):
  - `runContentUnderstandingLive` reads `dependencies.BuildAndCacheSbt.outputs['detectTestImpact.runContentUnderstandingLive']` (line 765).
  - The snapshot, Key Vault, live and notebook steps use `ne(..., 'false')` (lines 808, 840, 850, 860), so a missing output still runs CU.
  - The live step env sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` (line 854).
  - PythonTests has one `variables:` key alongside `strategy.matrix` (lines 764, 771).
  - CIHelpers and BuildAndCacheSbt no longer carry the diagnostic-only condition.
- [x] **Stale references**: none remain for the removed parameters, the diagnostic job or `--configure-defaults` in docs, tools, templates or `.github`. `.github`, `CONTRIBUTING.md` and `README.md` have no CU or selector references that need updating.
- [x] **Detector logging** (`tools/ci/e2e_impact.py`, lines 128-154 and 212-275):
  - Every CU decision path logs a reason to stderr: triggering path, unproven path, no match, non-PR, full override, isolation warning.
  - `select_outputs` calls `select_changed_paths` once, so Git work isn't repeated.
  - Output variables print after all diagnostics.
- [x] **Documentation claims**, checked against code:
  - The `#content-understanding-live-test-selection` anchor matches the README heading.
  - `SynapseML OSS Build`, `mmlspark-build-keys` and `openai-api-key-3` match the pipeline.
  - GA `prebuilt-read` and preview `prebuilt-layout` on `2026-06-01-preview` match `test_ContentUnderstandingE2E.py`.
  - The diagnostics README's GET-only and exit-code claims match `diagnose_content_understanding.py` (lines 173-222). The new module docstring is the argparse help.
- [x] **Constants and compatibility**:
  - `GENERATED_TESTS` (`scala-2.12`) matches `build.sbt` `scalaVersion := "2.12.17"`.
  - `X | None` annotations are safe on `environment.yml` Python 3.11.8 and on CIHelpers' ubuntu-22.04 system Python 3.10.
  - `CodegenPlugin.scala` `testPython` passes `--junitxml` on the command line and there are no repository ini `addopts`, so the preview override drops nothing CI depends on.
- [x] **Tests reviewed**:
  - `tools/ci/tests/test_content_understanding_e2e.py`, including replacement failure (lines 298-321) and unreadable report (lines 324-347).
  - `test_e2e_impact.py` and `test_pipeline_yaml.py` (lines 112-210).
  - `test_diagnose_content_understanding.py`: every import is still used after the `--configure-defaults` removal.
- [ ] **Not run**: tests, Black and live Azure requests. This was a read-only review with no command execution. The supplied validation results (Linux 318 passed; Windows 98 passed, 14 skipped; Black 22.3.0; `git diff --check`) come from the author and were not reproduced. Azure skip-path scheduling and live preview execution remain unobserved.

## Issues

### Issue 1: A failed report replacement is logged as a preview test failure
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 71-77, 106-112 (scenario exercised by tools/ci/tests/test_content_understanding_e2e.py lines 298-321)
- **Description**: `preview_error` always emits `##vso[task.logissue type=error]CU preview test_preview_docx_layout_preserves_metadata did not pass: …`. The `OSError` branch around `private_report.replace(report)` uses it for every replacement failure, which gives two inaccurate messages:
  - **Exit 0, preview passed** (`reason is None`): Azure still reports "…did not pass: report replacement failed (PermissionError)".
  - **Nonzero exit**: `reason` is never computed, so the same text blames the preview case even when a GA case failed.

  The parametrized test at lines 298-321 writes `PASSING_REPORT` for exit codes 0 and 3, which is exactly this situation. The suffix also calls the retained staging file (`target/cu-live-*/pending.xml`) a "report location", the same label used for the published report.
- **Risk**: In this branch the logissue is the only explanation Azure shows. CI's `target/` starts empty, so there is no public report, and the staging file is outside the upload glob. The wording points maintainers at the CU preview service, or at a billable rerun, instead of the agent's filesystem. It also misstates preview status, which is the thing that still needs direct observation. It is Low because a rename within one directory rarely fails.
- **Suggested Fix**: Keep the reason separate from the message prefix, for example with a general `log_issue(message, location)`:
  - In the `OSError` branch, emit `CU live JUnit report could not be published: report replacement failed (<Type>)`.
  - Append `; preview check: <reason>` only when `reason` is set.
  - Label the path `staging report retained at <path>`.
  - Keep "did not pass" for real verification failures.

  The existing substring assertions still hold. Add one assertion to the 0/3 test that the message does not say the preview "did not pass".

### Issue 2: Helper and fake names don't separate the query from the side effect
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py; tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: runner 21, 71, 95-96, 99-114; tests 72, 165, 270, 285, 306, 335
- **Description**: The runner has two helpers with near-synonym names:
  - `preview_failure(report)` is a pure query that returns an optional reason string.
  - `preview_error(reason, location)` emits an Azure logissue.

  In `main`, `reason = preview_failure(...)` and `preview_error(reason, ...)` sit next to each other with no verb to tell them apart. The staging directory variable `work` also doesn't match the "staging" wording in the README and in the comment on line 121.

  In the tests, six fake `subprocess.run` side effects are named `run_tests`, the same name as the runner function that `main()` actually calls. The call chain reads as `runner.run_tests` → mocked `subprocess.run` → local `run_tests`.
- **Risk**: This is readability only. Someone editing the failure paths could mix up computing the reason with logging it, for example logging twice or treating `preview_failure` as a boolean. Test readers may assume the runner's `run_tests` is replaced when it is really being exercised.
- **Suggested Fix**: Rename:
  - `preview_failure` → `preview_failure_reason`
  - `preview_error` → `log_preview_issue`, or the general `log_issue` from Issue 1
  - `work` → `staging`
  - the test fakes → `fake_pytest`

  Both helpers are used only inside the runner (lines 99, 104, 107, 114), so the production renames need no test changes. Behavior doesn't change.

### Issue 3: Diagnostics README says "both HTTP statuses" without naming them
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 211-212, 222-226
- **Description**: The README says some HTTP errors are recorded in `models.json` with exit code 0, and tells readers to "Inspect both HTTP statuses". It never says which two. `inspect_models` (`diagnose_content_understanding.py`, lines 173-210) sends exactly two GETs:
  - `/contentunderstanding/defaults`, recorded as `defaults.httpStatus`
  - `/contentunderstanding/analyzers/prebuilt-document`, recorded as `baseAnalyzer.httpStatus`

  It returns 0 unconditionally once the report is written.
- **Risk**: With the pipeline diagnostic job removed, this section is now the operator's only guide. A reader who doesn't know which keys matter can take a 401/403/404 inspection as success and misjudge whether the shared resource is ready.
- **Suggested Fix**: Name the fields and the success rule, for example: "Check `defaults.httpStatus` and `baseAnalyzer.httpStatus` in `models.json`; any non-2xx value is a failed inspection even though the command exits 0."

### Issue 4: A passed preview check logs nothing, and the only report path in the log is the temporary file
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 98-116 (success return at 113-116)
- **Description**: Every failed check emits a logissue, but the success path returns 0 silently. Pytest runs without `-v`/`-rA`, so the console shows only progress characters and counts. Pytest's junitxml summary line, `generated xml file: …/target/cu-live-<random>/pending.xml`, is the only report path printed. That names the staging file, which the runner then moves to `target/python-test-content-understanding-live.xml`. The step log never says that `test_preview_docx_layout_preserves_metadata` was checked and passed, and it points to a file that no longer exists.
- **Risk**: The stated validation limit is that Azure preview execution must be observed directly after publication. Without a positive log line, maintainers have to infer the result from pass/skip counts or the Tests tab, and the leftover `pending.xml` path is misleading during triage.
- **Suggested Fix**: After a successful replacement with no `reason`, print one stderr line such as `CU preview verification passed: test_preview_docx_layout_preserves_metadata in target/python-test-content-understanding-live.xml`. The exit code stays the same. Asserting the line in the existing passing-case test is optional.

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

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `529ff5f07f3a10a958c332186572eff95b82469ead001076a7ff0dc225072f82`.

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
- **Disposition**: Partly addressed; remaining rename suggestions optional.
- **Rationale**: The logger is now explicitly named log_issue and handles neutral publication errors. Further renaming the pure query, local staging variable and test fakes is readability-only, not a current correctness problem; unnecessary churn is excluded.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.
