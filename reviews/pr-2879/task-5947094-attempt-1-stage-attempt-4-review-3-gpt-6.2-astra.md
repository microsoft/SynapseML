---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 3
timestamp: "2026-12-03T19:17:39Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "43bffdf8b02bdd6b415c0ffcd0e8d3bf87f42bfe54abb9333debf1faf7e7379c"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-4-review-3-gpt-6.2-astra.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `select_changed_paths` into both selectors in `tools\ci\e2e_impact.py`. Missing merge evidence retains both families; a valid unrelated path can skip CU without changing the notebook decision.
- [x] Checked `pipeline.yaml:762–885`: only the cognitive JAR snapshot, CU credential fetch, live suite and semantic notebook consume the new gate. Ordinary Python tests and coverage publication retain their own conditions.
- [x] Compared `tools\ci\run_content_understanding_e2e.py:25–58` with the preview test body and the mocked reports in `tools\ci\tests\test_content_understanding_e2e.py`. The tests cover sequential stale reports and explicit failure markers, but not a pytest setup-only run or overlapping writers.
- [x] Checked `tools\ci\diagnose_content_understanding.py:171–228`: argument parsing precedes dispatch, and the surviving inspection handler issues two GET requests. The removed option cannot fall through to analyzer creation.
- [ ] The supplied validation is offline; it does not establish Azure scheduling or execution of the live preview request.

## Issues

### Issue 1: Setup-only pytest can satisfy the preview gate without running the test body
- **Severity**: Medium
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 29–51
- **Description**: The child inherits pytest options. With `--setup-only` in `PYTEST_ADDOPTS`, pytest can complete setup and teardown, exit zero, and emit a named `<testcase>` with no skipped, failure or error child. The verifier accepts that element even though the preview transform and metadata assertions never ran.
- **Risk**: An opted-in run can report successful preview validation without making a preview request.
- **Suggested Fix**: Reject setup-only and setup-plan modes in the effective pytest configuration for verified runs, or require a success marker emitted after the preview assertions. Cover the case with a small offline pytest suite rather than a mocked return code.

### Issue 2: Concurrent invocations can validate each other’s reports
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 25–35, 41–48
- **Description**: Unlinking the fixed report path removes an old file but does not bind its replacement to this child. In a shared checkout, another invocation can delete a passing report between pytest exit and parsing, or replace a skipped report with its own passing one.
- **Risk**: Overlapping local runs can return the wrong verdict. The hosted pipeline’s isolated worker limits the CI exposure.
- **Suggested Fix**: Give each invocation a private JUnit path, validate that file, then atomically publish it under the expected filename. Preserve reports and the original exit code when pytest fails.

### Issue 3: Structurally invalid JUnit can be accepted as passing evidence
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 42–51
- **Description**: `.//testcase` accepts a matching element anywhere in well-formed XML. For example, a testcase directly under `<testsuites>` with no `<testsuite>` is accepted even though it is not a JUnit suite result.
- **Risk**: A malformed report can satisfy the gate instead of failing as documented.
- **Suggested Fix**: Require the testcase to be a direct child of a `testsuite` in a supported JUnit hierarchy. Add a well-formed but structurally invalid report to the negative cases.

### Issue 4: The local instructions overstate skip enforcement
- **Severity**: Low
- **File**: `docs\Explore Algorithms\AI Services\Content Understanding.md`
- **Line(s)**: 751–755
- **Description**: Immediately after describing local opt-in, the page says an opted-in run fails on a skipped preview case. Only the CI entry point enforces that rule. A direct pytest invocation still reaches `unittest.SkipTest` when credentials are absent and can exit zero.
- **Risk**: A contributor can mistake a successful local pytest exit for evidence that preview ran.
- **Suggested Fix**: Qualify the guarantee with `tools\ci\run_content_understanding_e2e.py` and distinguish it from direct pytest invocation.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Setup and teardown evidence does not establish execution of the preview assertions.
- **How verified**: Static inspection of the subprocess options and JUnit acceptance rule; no fix verified.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: Freshness must be attributable to the invocation being judged.
- **How verified**: Traced unlink, child write and parse against the same fixed path; no fix verified.

### Issue 3
- **Status**: Open
- **What changed**: Pending.
- **Why**: Well-formed XML is not necessarily a JUnit report.
- **How verified**: Checked the descendant selector against the missing-suite case; no fix verified.

### Issue 4
- **Status**: Open
- **What changed**: Pending.
- **Why**: Direct pytest and the CI entry point have different skip semantics.
- **How verified**: Compared the documentation with `test_ContentUnderstandingE2E.py:33–40` and the runner’s postprocessing; no fix verified.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `a4aa7e578f203aacbec4adaa7f9fb22199fe5b54b3c8fbe46f853ce61f1fcbac`.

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
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
