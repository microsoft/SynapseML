---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 6
round: 4
timestamp: "2026-12-03T20:01:50Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "2e4d5ebee9204fd6f611f215bbe483cb0e4827513fa7429bde6b3b88888ca7c1"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-6-review-4-gpt-6.2-astra.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `select_changed_paths` through `select_outputs` in `tools\ci\e2e_impact.py`. An unverified diff enables both policies; a verified diff feeds the notebook and CU decisions independently. The real-Git fixtures in `tools\ci\tests\test_e2e_impact.py` include CU deletion and rename-out.
- [x] Checked the dependency output in `pipeline.yaml:765` against its four consumers at lines 808, 840, 850, and 860. Ordinary Python tests and coverage publication remain outside the CU gate; only the live pytest step sets the preview flag.
- [x] Matched `PREVIEW_TEST_NAME` to the actual unittest method in `cognitive\src\test\python\synapsemltest\services\test_ContentUnderstandingE2E.py:120`. Traced both supported JUnit roots, all matching cases, inherited-option suppression, and report publication in `tools\ci\run_content_understanding_e2e.py`.
- [x] Checked diagnostic CLI dispatch against `test_model_inspection_only_reads_selected_resource_metadata` and `test_removed_defaults_configuration_option_is_rejected`. The former checks both requests are GETs; the latter checks rejection before dispatch or network access.
- [ ] Live Azure scheduling and preview execution are not established by the supplied offline validation.

## Issues

### Issue 1: Report publication can mask pytest’s exit code and discard the fresh XML
- **Severity**: Medium
- **File**: `tools\ci\run_content_understanding_e2e.py`
- **Line(s)**: 60–71, 91–97
- **Description**: The atomic replacement runs in a `finally` after the return value has been selected. If pytest produces XML and exits `2`, but the previous public report is open without delete sharing on Windows, `replace()` raises instead of returning `2`. `TemporaryDirectory` then removes the fresh XML. On the verification-failure path, the message also names the public report before replacement succeeds. Separately, if reading the private path fails and its metadata is inaccessible too, the subsequent `is_file()` can raise before the required Azure log issue is printed.
- **Risk**: CI can publish the previous invocation’s report while losing the current failure evidence and returning a different exit code. An unreadable report can produce a traceback instead of the promised diagnostic.
- **Suggested Fix**: Distinguish absence from other read errors without an unguarded second probe. Handle publication errors explicitly: preserve an existing nonzero pytest result, fail an otherwise successful run, and identify where the fresh report was actually retained rather than naming the public path prematurely. Add focused permission-error cases for metadata access and replacement.

### Issue 2: The selector test names a nonexistent `ServiceParam` source file
- **Severity**: Low
- **File**: `tools\ci\tests\test_e2e_impact.py`
- **Line(s)**: 194, 220–226
- **Description**: The positive case uses `param/ServiceParam.scala`, but `ServiceParam` is defined in `core\src\main\scala\com\microsoft\azure\synapse\ml\param\JsonEncodableParam.scala:84`. The existence check validates the configured package directory, not this example.
- **Risk**: The package prefix covers the real implementation today, but the test would stay green if the selector stopped matching `JsonEncodableParam.scala` specifically. It does not guard the concrete CU dependency its filename suggests.
- **Suggested Fix**: Use `JsonEncodableParam.scala` in the positive case. No production selector change is needed.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Report-publication errors must not erase the pytest result or misidentify stale evidence.
- **How verified**: Source inspection of the pending return, `finally`, and temporary-directory cleanup. The supplied tests cover successful replacement and absent output, not failed replacement.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: The positive fixture should identify the implementation CU actually uses.
- **How verified**: Located the `ServiceParam` definition in `JsonEncodableParam.scala` and compared it with the path at test line 194.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `a3202e6d6dfafee3052a6e749e10e6b15316f29b46b1d51b8fa6ac0677734f69`.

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
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (shared-inputs)**: Added named CU_FILES and CU_PREFIXES for shared Cognitive authentication, core HTTP/params/schema/contracts, Python bootstrap, wrapper/test generation, handler UDF packing, JAR discovery, packaging and PythonTests setup dependencies, plus the Quick Examples import page. Changes directly affecting CU must not skip its live coverage merely because their names lack a CU token.
- **Verification**: Positive dependency-path tests and independent CLI output cases.
- **What/why (drift-guards)**: Validate every declared CU file/directory exists, directory-prefix boundaries are explicit, and derive PythonTests setup templates plus the default sbt retry helper from live YAML. Expanded representative behavioral cases across all audited packages and previously omitted explicit inputs. README explicitly requires re-auditing when CU changes direct dependencies. Detect typos, renamed paths and newly introduced setup dependencies without a second independent hard-coded dependency list.
- **Verification**: Focused test_e2e_impact cases passed as part of the 318-test Linux run; the runner layout is independently checked against the branch's build.sbt Scala binary version, and YAML tests bind the actual upload pattern.
