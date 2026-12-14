---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 6
timestamp: "2026-12-03T19:46:30Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "0c11ec080ab4ca1c45d7a52df0d38551f15e6a6ef15796a4fce983c21fe59a47"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-5-review-6-claude-opus-5.5.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Diagnostic job and parameters removed (`pipeline.yaml`).**
  - The `ContentUnderstandingDiagnostic` job is gone, along with the `diagnoseContentUnderstanding`, `inspectContentUnderstandingDeployments` and `configureContentUnderstandingDefaults` parameters. Parameters now start with `fullTests`.
  - `CIHelpers` and `BuildAndCacheSbt` no longer have the diagnostic-only bypass condition.
  - `detectTestImpact` (around line 146) is now named "Select PR notebook E2E jobs and CU live tests".
  - A grep that excludes `reviews/` finds the removed names, including `configure_defaults` and `--configure-defaults`, only in tests that check they are absent.
- [x] **CU step gating (`pipeline.yaml`, `PythonTests` job at line 762).**
  - `runContentUnderstandingLive` is mapped from `BuildAndCacheSbt` at line 765.
  - The JAR snapshot, key fetch, live E2E and semantic-notebook steps (lines 808, 840, 850, 860) use `ne(variables['runContentUnderstandingLive'], 'false')`. If the output is missing, CU still runs.
  - `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` is set only on the live E2E step (line 854).
  - The ordinary test and coverage steps are not gated. `PublishTestResults` (lines 872-876) uses `**/python-test-*.xml`, `failTaskOnFailedTests: true` and `succeededOrFailed()`.
- [x] **CU selection logic (`tools/ci/e2e_impact.py`).**
  - `CU_FILES`, `CU_PREFIXES`, `CU_PATH_TOKENS` and `CU_TOKEN_PREFIXES` are defined at lines 36-85.
  - `requires_content_understanding` (128-154) logs why CU was triggered or skipped, on stderr.
  - `select_changed_paths` (212-244) returns `None` for non-PR, `fullTests` and uncertain builds, so those run CU.
  - `select_outputs` (260) runs git detection once for both policies. `main` (270-274) emits the variables with `isOutput=true`.
  - The setup templates and `tools/ci/sbt_retry.sh` that run before the last CU step are in `CU_FILES`.
- [x] **Live runner (`tools/ci/run_content_understanding_e2e.py`, all 96 lines read).**
  - Lines 14-37 check the JUnit report.
  - Lines 50-53 set `PYTEST_ADDOPTS=""` and `--override-ini=addopts=` only when preview is requested.
  - Lines 82-91 remove the public report, run pytest against a private report in a temporary folder inside `target/`, and then move it over the public file. Because both are on the same filesystem, `Path.replace` is atomic.
  - Without preview, line 92 keeps the previous behavior.
- [x] **Preview test name matches the real suite.** `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py` lines 116-133 contain exactly one preview-gated case, `test_preview_docx_layout_preserves_metadata`, which equals `PREVIEW_TEST_NAME`. `setUpClass` raises `SkipTest` when credentials are missing, and the runner's `skipped` check now catches that.
- [x] **Clearing inherited pytest options is safe.**
  - The repository has no pytest ini file and no `addopts` setting.
  - The only `PYTEST_ADDOPTS` export is in a different job (`pipeline.yaml` around lines 1792-1793), so clearing it drops no project options.
  - `project/CodegenPlugin.scala` `testPython` writes `target/python-test-results-<name>.xml`, which does not clash with the CU report name.
- [x] **Docs match the code.**
  - The CU page (lines 719-751) names `SynapseML OSS Build`, `prebuilt-layout` and `2026-06-01-preview`. The GA defaults match the code: `prebuilt-read` (`ContentUnderstandingParams.scala` line 135) and `2025-11-01` (`Protocol.scala` line 48).
  - The `#content-understanding-live-test-selection` link matches the README heading at line 157.
  - The README diagnostics section (191-216) separates the GET-only command from the create/delete command and describes the unchanged error handling correctly.
- [x] **Performance.** Unrelated PRs no longer run the JAR snapshot, Key Vault fetch or billable CU calls in the cognitive lane. Preview adds one billable analyze call per selected run, which the requirements ask for. The new `CIHelpers` tests run offline.
- [x] **Tests reviewed.** I read `tools/ci/tests/test_content_understanding_e2e.py`, `test_e2e_impact.py`, `test_pipeline_yaml.py` (lines 112-196) and `test_diagnose_content_understanding.py` (lines 435-473). No test checks the printed failure message or the diagnose `--help` text, so the fixes below would not break them.
- [ ] **Not done: running anything.** This was a read-only review; I ran no tests, builds or commands. I did not re-run the supplied results (302 passed on Linux/WSL, 27 passed on Windows, Black 22.3.0, `git diff --check`), and I did not observe how Azure schedules the gated steps.

## Issues

### Issue 1: A failed preview check shows up only in the raw step log, and the published report shows no failure
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 55-63 (message and return), 82-91 (report handling)
- **Description**: The new check exists for one case: pytest exits 0, but the preview test was skipped, is missing, or the report can't be read. In that case the runner prints a plain stderr line and returns 1. Three things follow:
  - The `finally` block at lines 89-91 moves the private report to `target/python-test-content-understanding-live.xml`. That report shows the preview test as skipped (or absent) and has zero failures. So the ADO Tests tab and `PublishTestResults` (`failTaskOnFailedTests: true`, line 875) show nothing failing.
  - Bash steps don't turn plain stderr into a build error, so the build summary only says "Bash exited with code '1'".
  - If no report was produced, the message still points to `target/python-test-content-understanding-live.xml`. Line 84 deleted that file and nothing replaces it, so the path doesn't exist.
- **Risk**: Someone triaging sees green or skipped test results next to an unexplained step failure, and has to open the raw log to find out why. The most likely trigger is the shared resource dropping support for the preview analyzer. If the failure looks like a flake, people may rerun by hand a billable step that deliberately has no automatic retry.
- **Suggested Fix**:
  - Print the reason as `##vso[task.logissue type=error]CU preview ... did not pass: <reason>`, the same pattern as the warning at `tools/ci/e2e_impact.py` line 239.
  - Optionally, add a synthetic failing `<testcase>` (for example `preview_verification`) to the public report, as `tools/ci/run_content_understanding_notebook.py` lines 522-530 already does for the notebook. The Tests tab would then show the failure.
  - When `private_report` was never created, say "no JUnit report was produced" instead of naming the public path.
  - Add one offline test that checks for the emitted `logissue` line.

### Issue 2: "Verified" is undefined on the user page and means two different things in the CI README
- **Severity**: Low
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md; tools/ci/README.md
- **Line(s)**: CU page line 736 (context: lines 731 and 742-745); README lines 161, 177, 183-185
- **Description**:
  - **CU page:** "Verified PRs run the live suite…" (line 736) never says what "verified" means. It sits between "An authorized resource administrator must verify…" (line 731) and the fork "comment-approval" policy (line 744), so it reads like "maintainer-approved PRs". It actually means PR builds whose queued merge the detector could check (README line 128).
  - **README:** lines 161 and 177 use that merge-check meaning. Line 183, "Verified preview runs ignore inherited pytest `addopts`", means something else: any run with `CONTENT_UNDERSTANDING_TEST_PREVIEW=1`, including scheduled, non-PR and manual builds (code line 50).
  - **README:** lines 184-185 say "Each run validates its own private report before atomically publishing the standard report filename". The report is only checked when pytest exits 0 (code line 55). "Publishing" is also easy to confuse with the separate ADO `PublishTestResults` step; the code only renames a file.
- **Risk**: Maintainers may misjudge when live CU runs or when `addopts` are stripped. For example, they might assume fork PRs that aren't yet comment-approved skip the step, or look for a publish action that doesn't exist.
- **Suggested Fix**:
  - CU page: "For PR builds whose queued merge the detector can verify, the live suite and semantic notebook run only when…".
  - README line 183: "When preview is requested (`CONTENT_UNDERSTANDING_TEST_PREVIEW=1`), the runner ignores inherited pytest `addopts`…".
  - README line 185: "Each run writes a private report, checks it when pytest exits 0, and then atomically replaces the standard report file with any report produced."

### Issue 3: The diagnose script's `--help` doesn't warn that the default mode creates and deletes an analyzer
- **Severity**: Low
- **File**: tools/ci/diagnose_content_understanding.py
- **Line(s)**: 1 (module docstring, used as the `argparse` description at line 212), 213-217
- **Description**:
  - This PR turns the script into a documented standalone local tool and changes its docstring to "Diagnose analyzer creation, or inspect models read-only with --inspect-models."
  - "Diagnose" sounds read-only. Run with no flags, the script creates a `ci-<uuid>` analyzer with a PUT request (lines 82-101), waits for provisioning, and then deletes it (lines 156-158).
  - The README (lines 204-206) says to use this mode only where you are allowed to create and delete analyzers. `--help`, which a local user sees first, says nothing about it; only `--inspect-models` has help text.
- **Risk**: A user trying the tool against a shared or production resource may run the default mode thinking it only reads. It creates a billable analyzer, and if cleanup fails, the analyzer is left behind. The impact is small but easy to avoid.
- **Suggested Fix**: Make the docstring explicit, for example: "By default, create, poll and delete a temporary analyzer (requires create/delete permission on the resource); with --inspect-models, send GET requests only." Optionally, list the output files (`evidence.json` and `models.json`) in an argparse `epilog`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `8c4f20cd8b680051c90c771ff7b154bb2fbd31c336c64834d0189c4b4726ebd8`.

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
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.
