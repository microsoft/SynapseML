---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 6
timestamp: "2026-12-03T20:54:08Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "450737ceb4006ae095bcf179a83681d63580ef41dd5432faf31cbd0a447e4793"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-8-review-6-claude-opus-5.5.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the live source of `tools/ci/run_content_understanding_e2e.py` (lines 22-136). It matches the diff. I checked these paths:
  - `preview_failure` returns "no JUnit report was produced" for `FileNotFoundError`.
  - `OSError`, `ParseError`, `LookupError` and `ValueError` (which includes `UnicodeDecodeError`) all become the safe reason "report could not be read (<type>)".
  - A report root other than `testsuite` or `testsuites` is rejected.
  - Any duplicate case entry with `skipped`, `failure` or `error` is rejected.
  - `run_tests` sets `PYTEST_ADDOPTS=""` and adds `--override-ini=addopts=` only when preview is requested. The notice does not echo the inherited value.
  - Replacement runs after verification. Both replacement-error branches return `result or 1`.
  - The `finally` cleanup ignores only `ENOTEMPTY`, `EEXIST` and `ENOENT`.
- [x] Checked `PREVIEW_TEST_NAME` against `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py`:
  - Lines 116-120: the method is a unittest method gated by `skipUnless(... == "1")`, so pytest's JUnit `name` is the bare method name.
  - Lines 32-44: if `setUpClass` raises `SkipTest`, each case is reported as `<skipped>`, and the runner rejects that.
- [x] Checked `pipeline.yaml` lines 761-878:
  - The live step sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'`.
  - All four CU steps use the same condition: `ne(variables['runContentUnderstandingLive'], 'false')`, which still runs them if the output is missing.
  - `PublishTestResults@2` uses `**/python-test-*.xml` and runs on `succeededOrFailed()`, so it can't pick up `target/cu-live-*/pending.xml`.
  - `templates/publish_coverage_ado.yml` only reads `**/coverage-report/cobertura.xml`, and `templates/codecov.yml` only uploads coverage, so neither picks up a kept staging file.
- [x] Checked `project/CodegenPlugin.scala` lines 317-335. `testPython` writes `target/python-test-results-<module>.xml` and runs from `codegenDir/test/python`, which matches `GENERATED_TESTS`. Line 34 of `build.sbt` (`ThisBuild / scalaVersion := "2.12.17"`) matches the layout test's regex.
- [x] Looked for inherited pytest settings:
  - The only Python config file at the repo root is `pyproject.toml`, and it has only `[tool.black]`.
  - There is no `pytest.ini`, `setup.cfg`, `tox.ini` or cognitive `conftest.py`.
  - `PYTEST_ADDOPTS` is set only in another job (`pipeline.yaml` about line 1793), not in PythonTests.
  - So the `addopts` override only guards against these inputs in CI.
- [x] Counted the runner test cases: 3+12+13+1+1+6+2+1+3+1+2 = 45, which matches the stated validation count. CIHelpers uses `ubuntu-22.04` `python3` (3.10), which supports the PEP 604 annotations and `str.removeprefix`.
- [x] Checked documentation accuracy:
  - The README "Preview verification" paragraph and CU page lines 719-756 match the code: private report outside the upload glob, skip is not a pass, nonzero exit codes kept, replacement failures fail a zero result, GA-only runs unchanged.
  - `SynapseML OSS Build` matches the pipeline.
  - The link anchor `#content-understanding-live-test-selection` matches the README heading.
- [x] Searched `docs/`, `tools/`, `templates/`, `.github/` and `cognitive/src` for references to the removed parameters, the `ContentUnderstandingDiagnostic` job, `--configure-defaults` and `defaults.json`. The only matches are the new negative tests.
- [x] Considered but did not report:
  - A `FileNotFoundError` from `replace` after a verified pass is logged as "did not pass". This needs something outside the run to delete the private `mkdtemp` (mode 0700) file between parsing and renaming, so it is hypothetical.
  - Renaming `work`/`preview_failure` and the hyphen versus em-dash heading style are optional polish.
- [ ] I did not run any tests or commands; this was a read-only review. I relied on the supplied validation evidence for runtime results.

## Issues

### Issue 1: Failed preview runs leave only pytest's outdated staging-report path in the log
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 89-122 (location is logged only at 110-115 and 116-121); related test assertions in tools/ci/tests/test_content_understanding_e2e.py at 108-116
- **Description**: In preview mode, pytest gets `--junitxml=<ROOT>/target/cu-live-XXXX/pending.xml`. Its end-of-run summary therefore prints `generated xml file: …/target/cu-live-XXXX/pending.xml`. The runner then moves that file to `target/python-test-content-understanding-live.xml` and deletes the `cu-live-XXXX` directory.
  - The runner logs the final report location only on a verified pass (lines 116-121) or a failed preview check (lines 110-115).
  - When pytest exits nonzero, `reason` is `None` and neither branch runs. That is the case where a GA or preview test actually failed, which is when people most need the report.
  - The only report path left in the log then points to a file and directory that no longer exist.
  - Before this change, pytest wrote straight to the final path, so its summary line was correct. The current test only checks that the location is logged when `exit_code == 0`.
- **Risk**: Someone debugging a failed live run is sent to a path that doesn't exist. This matters most locally, where there is no Azure Tests tab. The exit status and Azure publication are not affected.
- **Suggested Fix**: After a successful replacement, log the final location even when `result != 0`. For example, print `CU live report location: target/python-test-content-understanding-live.xml (pytest's generated xml path was a staging file)` to stderr, as plain text rather than a logissue. Then extend the `preview == "1", exit_code == 1` case of `test_runs_generated_suite_once_and_propagates_result` to assert `live_report.name in error`.

### Issue 2: No test checks that a kept staging directory produces no cleanup warning
- **Severity**: Low
- **File**: tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: 322-350 (the runner's filter is at tools/ci/run_content_understanding_e2e.py 123-133)
- **Description**: The runner skips the cleanup warning for `ENOTEMPTY`, `EEXIST` and `ENOENT`. That way, when replacement fails and `pending.xml` is deliberately kept, the log doesn't also show "staging cleanup failed". No test checks that this warning stays silent:
  - `test_failed_report_replacement_retains_evidence_and_pytest_failure` is the only test that hits a real `rmdir` on a non-empty directory (`Path.replace` is patched, `Path.rmdir` is real). It never asserts that no warning was logged.
  - `test_unexpected_staging_cleanup_failure_warns_without_changing_result` only checks that a warning *is* emitted, using a synthetic `PermissionError` with no errno.
  - The propagate test's "no logissue" assertion only covers a successful `rmdir` of an empty directory.

  If the errno filter regressed, the log would show a contradictory `type=warning` "cleanup failed" line right after "staging report retained", and no test would fail. The same is true on a platform whose non-empty `rmdir` errno falls outside the set. The Windows run is cited as validation and depends on Windows error 145 mapping to `ENOTEMPTY`.
- **Risk**: The replacement-failure path could produce noisy, contradictory Azure warnings. The stated rule that kept, non-empty directories don't warn is not actually checked on either platform.
- **Suggested Fix**: Add `assert "##vso[task.logissue type=warning]" not in error` (or `assert "staging cleanup failed" not in error`) to `test_failed_report_replacement_retains_evidence_and_pytest_failure`. This tests the real OS errno on both Linux and Windows without adding a new test.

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

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `ec6a7a8ba0da8039f7c827bc712fdf847ff47421224614688fa8979b5772048e`.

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
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.
