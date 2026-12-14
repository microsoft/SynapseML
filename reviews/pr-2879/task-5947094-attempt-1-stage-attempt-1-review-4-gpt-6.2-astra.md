---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 4
timestamp: "2026-12-03T17:39:53Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "e1e303657a2edcc6438b52896cfd6cce8b630ccd54ac0efcc3db739a00436eaf"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-1-review-4-gpt-6.2-astra.md
- **Issues Found**: 6
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced the queued-merge comparison through `tools\ci\e2e_impact.py:118-215`. Non-PR builds, full-test overrides, and rejected diffs retain CU coverage; the three existing notebook outputs are still calculated separately.
- [x] Followed the output into `PythonTests` at `pipeline.yaml:765`. The JAR snapshot, credential fetch, live E2E, and semantic notebook have the same condition at lines 808, 840, 850, and 860. The ordinary Python step currently has no CU condition.
- [x] Verified that `pipeline.yaml:854` supplies the string `"1"`, `tools\ci\run_content_understanding_e2e.py:24-35` preserves the environment for pytest, and `test_ContentUnderstandingE2E.py:116-126` checks that exact value before exercising `prebuilt-layout`.
- [x] Inspected the pipeline parameter and job removals and `tools\ci\diagnose_content_understanding.py:171-222`. The remaining dispatcher selects analyzer diagnostics or model inspection; inspection constructs two GET requests.
- [ ] Live Azure task-condition evaluation is not established by the supplied offline validation.

## Issues

### Issue 1: The selector skips shared files that directly affect CU
- **Severity**: Medium
- **File**: `tools\ci\e2e_impact.py`
- **Line(s)**: 86-104
- **Description**: A verified PR changing only `CognitiveServiceBase.scala` produces `false`, even if it changes the authentication headers CU sends. That file defines `ServiceAuthHeaders.resolve`; `ContentUnderstanding.scala:344,488` uses the inherited header builder for analysis and analyzer creation. The same false negative applies to `core\src\main\python\synapse\ml\core\init_spark.py`, which selects the JAR coordinates used by both live checks. On the docs side, `docs\Quick Examples\transformers\transformers_cognitive.md:28-30` directly imports and renders the CU example but also falls through.
- **Risk**: A PR can change CU authentication, the artifact exercised by the notebook, or the published CU example without enabling either live check.
- **Suggested Fix**: Add the verified shared inputs to the CU path rule and cover them with positive cases. Keep unrelated core and cognitive paths as negative cases rather than enabling entire modules.

### Issue 2: The removed-option test inherits live credentials on its failure path
- **Severity**: Medium
- **File**: `tools\ci\tests\test_diagnose_content_understanding.py`
- **Line(s)**: 437-450
- **Description**: The subprocess receives the caller's CU endpoint and key and uses the normal checkout's diagnostic directory. Today's parser rejects the flag before dispatch. If the removed handler is restored, however, the test invokes it before checking the exit code. The removed handler reads live metadata and, given compatible saved deployment metadata and missing mappings, can PATCH defaults.
- **Risk**: An ostensibly offline regression test run from a configured developer shell can change the shared resource before reporting the regression.
- **Suggested Fix**: Test argument rejection without dispatching a service handler, or isolate the subprocess from live credentials and existing diagnostic artifacts. Preserve the exit-code and rejected-option assertions.

### Issue 3: OpenAI-only defaults tests trigger billable CU validation
- **Severity**: Low
- **File**: `tools\ci\e2e_impact.py`
- **Line(s)**: 94-103
- **Description**: The substring `aidefaults` also matches `test_OpenAIDefaults.py`. That existing test exercises the legacy OpenAI API, not the `content_understanding` defaults scope. Editing only that test therefore enables both CU steps.
- **Risk**: Unrelated OpenAI test PRs incur CU analysis requests and can be blocked by a CU service failure.
- **Suggested Fix**: Match the unified `AIDefaults` implementation and its tests by path or bounded basename. Add a negative case for `test_OpenAIDefaults.py` alongside the positive `AIDefaults` case.

### Issue 4: The CU guide still describes GA-only CI coverage
- **Severity**: Low
- **File**: `docs\Explore Algorithms\AI Services\Content Understanding.md`
- **Line(s)**: 721-729, 740-743
- **Description**: The guide says the preview case remains opt-in and “normal CI validates GA.” The changed live step opts in on every selected run, and the preview test uses `prebuilt-layout`, not the `prebuilt-read` analyzer listed for the live suite.
- **Risk**: A maintainer diagnosing a preview-only failure or preparing the shared resource gets the wrong CI coverage and prerequisites from the service guide.
- **Suggested Fix**: Distinguish local opt-in from CI behavior: selected cognitive runs exercise GA and preview, require preview `prebuilt-layout` support, and unrelated verified PRs skip both live steps.

### Issue 5: The CLI contract test cannot detect coupling between the outputs
- **Severity**: Low
- **File**: `tools\ci\tests\test_e2e_impact.py`
- **Line(s)**: 416-445
- **Description**: The only PR fixture in the CLI test makes all four outputs false; the non-PR fixtures make all four true. Emitting the CU decision from `bool(selected)` instead of `requires_content_understanding(paths)` would satisfy every CLI assertion. Reading the expected name from the producer's `CU_OUTPUT` also leaves a producer-only rename undetected.
- **Risk**: The helper suite can stay green while the pipeline loses the independent CU decision or looks up an output that is no longer emitted.
- **Suggested Fix**: Assert the literal output consumed by YAML for two queued PRs with opposite decisions: `_ContentUnderstanding.md` should enable only CU, and the existing unrelated `RUNTIME_PATH` should enable only the three notebook families.

### Issue 6: The YAML checks do not protect ordinary Python tests from the CU gate
- **Severity**: Low
- **File**: `tools\ci\tests\test_pipeline_yaml.py`
- **Line(s)**: 146-148, 174-189, 215
- **Description**: The test finds `Test Python Code` but checks only its ordering and credential environment. Copying the CU condition onto that step would still satisfy the assertions. The separate job-level checks in `test_e2e_impact.py` look for `detectTestImpact`, not the new `runContentUnderstandingLive` alias.
- **Risk**: A subsequent wiring change could skip ordinary Python tests on unrelated PRs, or across non-cognitive matrix legs, without failing the contract tests.
- **Suggested Fix**: Assert that neither the `PythonTests` job condition nor the ordinary Python step condition references the CU alias, and that exactly the four intended step conditions do.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Direct CU inputs fall outside the filename rule.
- **How verified**: Compared the selector branches with the authentication call sites, Spark launcher, and CU documentation import.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: The negative test must remain offline even when argument rejection regresses.
- **How verified**: Traced subprocess environment inheritance and the removed handler's request sequence in the supplied diff.

### Issue 3
- **Status**: Open
- **What changed**: Pending.
- **Why**: The legacy OpenAI test is not a CU test input.
- **How verified**: Compared its basename and imports with the substring predicate.

### Issue 4
- **Status**: Open
- **What changed**: Pending.
- **Why**: The service guide and selected CI step now describe different preview behavior.
- **How verified**: Compared the guide with the YAML environment and the preview test's analyzer selection.

### Issue 5
- **Status**: Open
- **What changed**: Pending.
- **Why**: Independent outputs need a fixture in which their values differ.
- **How verified**: Traced the expected stdout for each CLI fixture.

### Issue 6
- **Status**: Open
- **What changed**: Pending.
- **Why**: The CU gate belongs on four steps, not on ordinary Python execution.
- **How verified**: Inspected the step assertions and the separate job-condition checks for both variable names.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `7d01a2d6460e3c794e4b4801d96a4c79321a2f2bcae293ed1e2b2b4d7dbdb0b1`.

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
- **What/why (shared-inputs)**: Added named CU_FILES and CU_PREFIXES for shared Cognitive authentication, core HTTP/params/schema/contracts, Python bootstrap, wrapper/test generation, handler UDF packing, JAR discovery, packaging and PythonTests setup dependencies, plus the Quick Examples import page. Changes directly affecting CU must not skip its live coverage merely because their names lack a CU token.
- **Verification**: Positive dependency-path tests and independent CLI output cases.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (output-contract)**: Added select_outputs as the shared CLI decision function, opposite-direction CLI cases, literal Azure output assertions, and exact FULL_OUTPUTS mapping assertions across metadata, shallow history, type-change, override and detection-error cases. Catch accidental coupling of CU and notebook decisions and preserve conservative behavior when detection is uncertain.
- **Verification**: CLI tests assert all four emitted stdout/Azure variable pairs, including CU-only, notebook-only, full override and malformed merge metadata. Real-Git cases exercise CU input deletion and exact-content rename out to an unrelated path through select_outputs.

### Finding 6
- **Disposition**: Addressed in the final source candidate.
- **What/why (pipeline-contract)**: Asserted the complete and(...) condition, exactly four gated PythonTests steps, no job/matrix override, consumer-variable binding and unchanged coverage gates. Removed flag identifiers are checked throughout the raw pipeline. Protect ordinary Python tests, publishing and all coverage uploads from being gated through the CU alias.
- **Verification**: Pipeline YAML tests and selector consumer/coverage integration tests.
