---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 4
timestamp: "2026-12-03T19:17:07Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "20a49fd8ea9e474dc5a283c309d4ef4165e90898c37a09f9bb54411ce7176d98"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-4-review-4-gpt-6.2-astra.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `tools\ci\e2e_impact.py:128-154,167-267`: both decisions use the same verified first-parent diff. Unknown valid paths can skip CU independently of notebooks; invalid paths, detection errors, non-PR builds and the full override retain CU.
- [x] Traced the detector output through `pipeline.yaml:762-884`. Only the cognitive JAR snapshot, CU credential fetch, live E2E and semantic notebook consume the gate. Ordinary Python tests, result publication and coverage do not.
- [x] Compared `tools\ci\run_content_understanding_e2e.py:25-58` with the live test’s opt-in decorator and the offline runner fixtures. The runner removes stale evidence before its single pytest call and preserves nonzero results; the fixtures do not cover well-formed XML with the testcase outside a JUnit suite.
- [x] Inspected `tools\ci\diagnose_content_understanding.py:171-230` and its dispatch tests: inspection issues two GET requests, and argument parsing rejects `--configure-defaults` before either diagnostic runs.

## Issues

### Issue 1: Non-JUnit XML can satisfy the preview gate
- **Severity**: Low
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 41-53
- **Description**: The `.//testcase` lookup accepts a matching element under any parent. A fresh `<log><testcase name="test_preview_docx_layout_preserves_metadata"/></log>` therefore satisfies the check after a zero pytest exit, even though it contains no JUnit suite.
- **Risk**: A structurally malformed report can certify the preview run without a JUnit test result.
- **Suggested Fix**: Match direct `testcase` children in the supported `testsuite` and `testsuites/testsuite` report shapes. Add the non-JUnit example as a negative fixture and retain a positive fixture for pytest’s `testsuites` wrapper.

### Issue 2: The local preview flag does not itself enforce the report check
- **Severity**: Low
- **File**: `docs\Explore Algorithms\AI Services\Content Understanding.md`
- **Line(s)**: 751-755
- **Description**: Immediately after describing local opt-in, the page says an opted-in run fails on skipped preview evidence. Only `run_content_understanding_e2e.py` enforces that check. With the flag set but credentials absent, direct pytest invocation still reaches `unittest.SkipTest` in `test_ContentUnderstandingE2E.py:33-40` and can exit zero.
- **Risk**: A local user can mistake a successful pytest exit for verified preview execution.
- **Suggested Fix**: Attribute the fresh-report guarantee explicitly to `tools/ci/run_content_understanding_e2e.py`. Distinguish that runner from invoking pytest directly, where the flag only enables the preview case.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: The current lookup does not require a suite parent.
- **How verified**: Static trace of the example XML through the lookup and status checks.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: The documented guarantee depends on the entry point, not just the environment variable.
- **How verified**: Compared the runner’s report check with the live unittest’s credential and preview guards.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `2d410274fadf679009571892093f241f91c0c476a97fb49f6d7979f362f1d614`.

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
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
