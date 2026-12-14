---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 6
timestamp: "2026-12-03T19:17:14Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "9939d545bf5d1d997c678d9ee211c3df92b421ae5d8f97391bd1071e39c6003c"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-4-review-6-claude-opus-5.5.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] The live sources match the diff. I read `tools/ci/e2e_impact.py`, `tools/ci/run_content_understanding_e2e.py` (lines 1-62), `tools/ci/diagnose_content_understanding.py` (`inspect_models` at 171-208, `main` at 211-225) and `tools/ci/README.md` (CU section at 156-183, diagnostics section at 185-210).
- [x] No performance regression. `select_outputs` in `e2e_impact.py` calls `select_changed_paths` once and reuses the result for both notebook and CU decisions, so Git detection does not run twice. Path matching is linear and tiny. The gate removes the billable CU steps and the secret fetch from unrelated PRs.
- [x] Pipeline wiring is correct. In `pipeline.yaml`, the job-level variable is at line 765. The four gated steps use `ne(variables['runContentUnderstandingLive'], 'false')` (lines 808, 840, 850, 860), so a missing output fails open. Preview env is set at line 854. The PythonTests job condition (line 768) does not use the CU gate, so coverage uploads are unchanged. The evidence publish step (line 867) depends on `cuNotebookEvidenceReady`, which only the gated notebook runner sets (`run_content_understanding_notebook.py` line 433).
- [x] The runner's XPath name `test_preview_docx_layout_preserves_metadata` and its `skipUnless(CONTENT_UNDERSTANDING_TEST_PREVIEW == "1")` gate match `test_ContentUnderstandingE2E.py` lines 116-120. The CU page's claims are accurate: GA default `prebuilt-read` (`ContentUnderstandingParams.scala` line 135), preview `prebuilt-layout` on `2026-06-01-preview` (E2E test lines 28 and 120-127), and the `SynapseML OSS Build` connection (`pipeline.yaml` around line 842).
- [x] No stale references to the removed items remain. I searched `docs/`, `tools/`, `.github/`, `templates/`, `cognitive/src`, `CONTRIBUTING.md`, `README.md` and `AGENTS.md` for `diagnoseContentUnderstanding`, `inspectContentUnderstandingDeployments`, `configureContentUnderstandingDefaults`, `ContentUnderstandingDiagnostic`, `configure-defaults`, `deployments.json` and `defaults.json`. Only negative assertions in `tools/ci/tests` match.
- [x] The README's "Cognitive authentication" claim is accurate. The CU stage imports `ServiceAuthHeaders`, `HasAPIVersion`, `HasCognitiveServiceInput` and `CognitiveServicesBaseNoHandler`, all defined in the audited `CognitiveServiceBase.scala` (lines 306, 337, 458 and 715). The only script any template calls is `tools/ci/sbt_retry.sh` (`templates/sbt_cache.yml` line 34), which is in `CU_FILES`.
- [x] The README's diagnostics claims match `inspect_models`. It sends only two GETs, writes `models.json` and always returns 0. An empty endpoint raises in `Request`, and a non-JSON body raises in `json.loads`, before any report is written. The CU page's link anchor `#content-understanding-live-test-selection` matches the README heading at line 156.
- [x] Searching `tools/ci` for the preview test name finds it only as literals: runner line 44, test strings at lines 13 and 102, and README line 179. No offline test reads the real E2E source.
- [ ] Tests were not executed. This was a read-only review; the supplied validation evidence (278 passed, Black, `git diff --check`) is noted but was not reproduced.

## Issues

### Issue 1: Preview check failures all print the same message, which doesn't say what went wrong
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 41-57
- **Description**: When pytest exits 0 with preview requested, six different outcomes print the same line: "Requested CU preview case did not pass; inspect the live JUnit report." The outcomes are: report missing, report unreadable, malformed XML, test case absent, `<skipped>`, and `<failure>`/`<error>`.
  - The `OSError`/`ET.ParseError` is caught and discarded at lines 46-47, so its type and message are lost.
  - The report path and the `<skipped message=...>` text are never printed.
  - pytest runs without `-rs`, so the console doesn't show the skip reason either.
  - The runner writes nothing into the JUnit report. The published Tests tab therefore shows no failed test while the step is red. By contrast, `run_content_understanding_notebook.py` (lines 522-533) records its own `<failure>`.
- **Risk**: For missing or malformed reports, the message sends the operator to a file that doesn't exist or can't be parsed. For a missing test case (for example, after a rename), the published report shows every test passing. The step makes billable requests and has no automatic rerun, so an unclear cause tends to lead to paid reruns just to diagnose it.
- **Suggested Fix**: Build a specific reason in each branch and print it with the report path. For example: `missing report <path>`, `unreadable report <path>: ParseError: <msg>`, `testcase not found`, `testcase skipped: <message>`, `testcase failure/error: <message>`. Keep the exit code 1. Optionally add `-rs` to the pytest arguments; the existing runner test only checks the first four arguments and `--junitxml`. Extend `test_opted_in_preview_requires_a_fresh_passing_report` to check the reason for each payload.

### Issue 2: The hard-coded preview test name has no offline check against the real test
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py; tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: runner line 44; tests lines 12-15 and 102. The real test is at `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py` lines 116-120, and the name is also in `tools/ci/README.md` line 179.
- **Description**: `test_preview_docx_layout_preserves_metadata` is a literal inside the XPath, repeated in the offline tests' synthetic reports and in the README. No offline test confirms that the E2E module still defines this method behind the `CONTENT_UNDERSTANDING_TEST_PREVIEW` gate. If someone renames or splits the preview test, every CIHelpers test still passes.
- **Risk**: The mismatch only shows up in the billable live step, which an edit to the CU test file triggers. It then appears as the generic failure from Issue 1, while the published report shows the renamed test passing. That is misleading and costly to diagnose.
- **Suggested Fix**: Add a `PREVIEW_TEST_NAME` constant to the runner and use it in the XPath and the offline fixtures. Add an offline test that AST-parses `test_ContentUnderstandingE2E.py` without importing Spark. It should assert that `TestContentUnderstandingE2E` defines that method with a `skipUnless` decorator referencing `CONTENT_UNDERSTANDING_TEST_PREVIEW`.

### Issue 3: The CU page implies a local opted-in run gets the JUnit preview check
- **Severity**: Low
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md
- **Line(s)**: 751-755 (compare 706-709)
- **Description**: The page says "Preview remains opt-in through that environment variable when running locally. An opted-in run fails if its fresh JUnit report does not show the preview case passing, including when that case was skipped." Only `tools/ci/run_content_understanding_e2e.py` performs that check. The page gives no local runner command and describes the suite as opt-in pytest (lines 706-709), so local users will run pytest directly. If `CONTENT_UNDERSTANDING_TEST_PREVIEW=1` is set but credentials are missing, `setUpClass` raises `SkipTest`. Every case, including preview, is skipped, and pytest exits 0.
- **Risk**: Readers may take a local exit code of 0 as proof the preview path passed. The page attributes the CI runner's behavior to the environment variable.
- **Suggested Fix**: Name the runner explicitly. For example: "When run through `tools/ci/run_content_understanding_e2e.py`, as CI does, an opted-in run fails if …; running pytest directly does not perform this check." Alternatively, move the sentence before the note about local runs.

### Issue 4: The CI README still says Python tests are never filtered
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 112 (compare 156-183, especially 172)
- **Description**: The notebook-selection section still says "Unit, Python, R, and website-sample tests remain unfiltered." This change makes the CU live E2E suite and the semantic notebook selectable per PR. Both are Python tests in the PythonTests cognitive leg and are published as `python-test-*.xml`. The diff narrowed two nearby blanket statements to notebook jobs (lines 103 and 132) but missed this one.
- **Risk**: Maintainers reading the policy summary will conclude that no Python validation can be skipped on PRs. That contradicts the new subsection and the CU page ("Unrelated PRs retain ordinary Python tests but skip live CU").
- **Suggested Fix**: Reword to something like "Unit, ordinary Python, R, and website-sample tests remain unfiltered; the CU live steps inside the Python job follow the separate policy below and do not affect coverage uploads."

### Issue 5: The `configured_runner` fixture returns the report path, not a runner
- **Severity**: Low
- **File**: tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: 18-27 (used at 59, 73, 108, 111 and 115)
- **Description**: The fixture sets credentials and patches `runner.ROOT`, but it returns the JUnit report `Path`. Call sites therefore read `configured_runner.write_text(PASSING_REPORT, ...)`, as if writing to the runner.
- **Risk**: It hides what the stale-report and fresh-report tests actually seed and check, which makes future edits to the preview check easier to get wrong.
- **Suggested Fix**: Rename the fixture to `live_report` (or `configured_report`). Optionally add a one-line docstring such as "Configure the runner under tmp_path and return its live JUnit report path."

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

### Issue 5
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
Original generated report SHA-256: `b35e1ec58251817133036c1df9008aa7cd0be78235abbc744b5769e6795b06d0`.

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
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (pipeline-contract)**: Asserted the complete and(...) condition, exactly four gated PythonTests steps, no job/matrix override, consumer-variable binding and unchanged coverage gates. Removed flag identifiers are checked throughout the raw pipeline. Protect ordinary Python tests, publishing and all coverage uploads from being gated through the CU alias.
- **Verification**: Pipeline YAML tests and selector consumer/coverage integration tests.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.
