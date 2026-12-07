---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 3
timestamp: "2026-12-03T17:39:00Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "9ef68c58518fa953dbbf6a8d822d8f000133ca2cdd35e3dce9a9be275e6092f2"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-1-review-3-gpt-6.2-astra.md
- **Issues Found**: 6
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `changed_paths` and `select_changed_paths` in `tools\ci\e2e_impact.py`: renames expose both paths, and an unverifiable merge, non-PR build, or full-test override retains CU coverage.
- [x] Checked `pipeline.yaml:765–860`: the snapshot, credential fetch, E2E, and semantic notebook steps use the same fail-open condition. The ordinary Python step currently has no CU condition.
- [x] Matched `pipeline.yaml:854` to the exact preview opt-in and `prebuilt-layout` request in `test_ContentUnderstandingE2E.py:116–132`.
- [x] Inspected `diagnose_content_understanding.py:172–222`: model inspection constructs GET requests, and argument parsing precedes diagnostic dispatch.
- [ ] The supplied Linux and Windows results cover offline helpers, not Azure’s evaluation of the matrix task conditions.

## Issues

### Issue 1: Changes to code used directly by CU can skip both live checks
- **Severity**: Medium
- **File**: `tools\ci\e2e_impact.py`
- **Line(s)**: 86–104
- **Description**: A PR changing only `CognitiveServiceBase.scala` returns `false`, even though that file implements `ServiceAuthHeaders.resolve`, called by `ContentUnderstanding.scala:129`. A change only to `core\src\main\python\synapse\ml\core\init_spark.py` also returns `false`, although both live runners use it and it selects the JVM artifacts.
- **Risk**: A change to CU request authentication or JAR selection can skip the live authentication and packaged-JAR checks on the PR that needs them.
- **Suggested Fix**: Include these directly consumed shared files in the CU impact rules and add single-path cases for them. This need not enable CU for unrelated core or cognitive changes.

### Issue 2: The removed-option test inherits live credentials
- **Severity**: Medium
- **File**: `tools\ci\tests\test_diagnose_content_understanding.py`
- **Line(s)**: 437–450
- **Description**: The test launches the real CLI with the caller’s environment and repository output directory. Today parsing rejects the option. If the old handler returns, it can contact the configured endpoint before the test checks the exit code.
- **Risk**: On a developer machine with CU credentials and an existing deployment snapshot, the regression test could modify shared defaults before reporting the regression.
- **Suggested Fix**: Test argument rejection with diagnostic dispatch stubbed out, or isolate the subprocess from live endpoints, credentials, and existing diagnostic artifacts.

### Issue 3: OpenAI-only defaults tests trigger billable CU runs
- **Severity**: Low
- **File**: `tools\ci\e2e_impact.py`
- **Line(s)**: 94–103
- **Description**: The `aidefaults` substring matches `cognitive\src\test\python\synapsemltest\services\openai\test_OpenAIDefaults.py`. Editing only that OpenAI compatibility test enables both CU steps.
- **Risk**: An unrelated test edit incurs live requests and can be blocked by a CU outage.
- **Suggested Fix**: Match the CU-relevant `AIDefaults` source and test names without matching `OpenAIDefaults`. Add the existing OpenAI-only test path as a negative case.

### Issue 4: The CLI contract test never observes independent decisions
- **Severity**: Low
- **File**: `tools\ci\tests\test_e2e_impact.py`
- **Line(s)**: 417–445
- **Description**: The only verified PR passed through the CLI changes an unrelated Python test, so all four outputs are false. The other CLI cases expect all four true. Computing the CU output from the notebook-family result instead of the CU predicate would pass these assertions.
- **Risk**: The helper-level tests could remain green while the emitted Azure variable skips CU on a CU-only Python test change.
- **Suggested Fix**: Assert the emitted lines for a CU Python test change: CU true, all three notebook families false. Add the inverse case using an unrelated module runtime change.

### Issue 5: The YAML checks do not protect ordinary Python execution from the new gate
- **Severity**: Low
- **File**: `tools\ci\tests\test_pipeline_yaml.py`
- **Line(s)**: 127–148, 181–215
- **Description**: The test checks the four CU step conditions but not that `PythonTests.condition` and `Test Python Code.condition` exclude `runContentUnderstandingLive`. The separate job-level assertion in `test_e2e_impact.py` checks for `detectTestImpact`, which would not catch use of the mapped variable.
- **Risk**: Moving the gate to the whole matrix or the ordinary Python step could silently remove unrelated PR coverage without failing the contract tests.
- **Suggested Fix**: Assert that neither the job condition nor the ordinary Python step condition uses the CU variable.

### Issue 6: The CU runbook still describes normal CI as GA-only
- **Severity**: Low
- **File**: `pipeline.yaml`
- **Line(s)**: 850–854
- **Description**: The selected CI step now always enables preview, but `docs\Explore Algorithms\AI Services\Content Understanding.md:728–743` still says “normal CI validates GA.” Its live-suite prerequisites mention `prebuilt-read`, not the preview case’s `prebuilt-layout`.
- **Risk**: An operator troubleshooting a preview-only failure could verify the documented GA prerequisites and miss the failing dependency.
- **Suggested Fix**: Distinguish local opt-in from impact-selected CI, and document that selected runs require the preview API and `prebuilt-layout`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Direct CU dependencies are not represented in the selector.
- **How verified**: Compared the path predicate with the Scala and Python call sites.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: The negative test is not isolated from ambient CU configuration.
- **How verified**: Inspected the subprocess arguments and the removed handler’s request order.

### Issue 3
- **Status**: Open
- **What changed**: Pending.
- **Why**: The substring rule includes an unrelated test family.
- **How verified**: Compared the predicate with the existing OpenAI test path and imports.

### Issue 4
- **Status**: Open
- **What changed**: Pending.
- **Why**: No CLI fixture requires the outputs to differ.
- **How verified**: Inspected the CLI fixture and expected output lines.

### Issue 5
- **Status**: Open
- **What changed**: Pending.
- **Why**: The consumer assertions do not exclude the alias from ordinary execution.
- **How verified**: Compared both YAML test modules with the current job and step conditions.

### Issue 6
- **Status**: Open
- **What changed**: Pending.
- **Why**: The service guide and CI configuration disagree.
- **How verified**: Compared the guide with the pipeline environment and preview test request.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `73630636f1f0246a2b971fc23b9fde230f2dc18a685a9452621c860326e96176`.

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
- **What/why (output-contract)**: Added select_outputs as the shared CLI decision function, opposite-direction CLI cases, literal Azure output assertions, and exact FULL_OUTPUTS mapping assertions across metadata, shallow history, type-change, override and detection-error cases. Catch accidental coupling of CU and notebook decisions and preserve conservative behavior when detection is uncertain.
- **Verification**: CLI tests assert all four emitted stdout/Azure variable pairs, including CU-only, notebook-only, full override and malformed merge metadata. Real-Git cases exercise CU input deletion and exact-content rename out to an unrelated path through select_outputs.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (pipeline-contract)**: Asserted the complete and(...) condition, exactly four gated PythonTests steps, no job/matrix override, consumer-variable binding and unchanged coverage gates. Removed flag identifiers are checked throughout the raw pipeline. Protect ordinary Python tests, publishing and all coverage uploads from being gated through the CU alias.
- **Verification**: Pipeline YAML tests and selector consumer/coverage integration tests.

### Finding 6
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
