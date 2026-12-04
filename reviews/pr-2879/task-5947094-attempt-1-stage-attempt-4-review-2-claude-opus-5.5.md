---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 2
timestamp: "2026-12-03T19:21:32Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "1e6571a1ecf7fb169171f36178da75d43fcebc7a1f714ecc054223a00842a0a8"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-4-review-2-claude-opus-5.5.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Detector (`tools/ci/e2e_impact.py`, read in full).**
  - `CU_OUTPUT` (line 20) is kept outside `OUTPUTS`, so the notebook-family loops are unaffected.
  - `CU_FILES`/`CU_PREFIXES` (36–80) follow the existing `GOVERNANCE_FILES`/`GOVERNANCE_PREFIXES` constant pattern.
  - `select_outputs` calls `select_changed_paths` once and feeds both policies.
  - In `requires_content_understanding`, a `None`, empty or invalid path list keeps CU enabled.
  - Reasons go to stderr and decisions go to stdout.
- [x] **Pipeline wiring (`pipeline.yaml` 762–870).**
  - The job-level `runContentUnderstandingLive: $[ dependencies.BuildAndCacheSbt.outputs[...] ]` mapping is the correct ADO pattern, because step conditions can't read `dependencies`.
  - The snapshot, key-fetch, live and notebook steps use the same fail-open `ne(variables['runContentUnderstandingLive'], 'false')` condition. This matches the semantics of the notebook-family `ne(dependencies..., 'false')` job gates.
  - The job condition, matrix, `Test Python Code`, `PublishTestResults` and coverage steps are unchanged.
  - `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` is set only on the live E2E step.
  - Evidence publishing is still gated by `cuNotebookEvidenceReady`.
- [x] **Removal is complete.** The `ContentUnderstandingDiagnostic` job, its three parameters, `--configure-defaults` and the `CIHelpers`/`BuildAndCacheSbt` bypass conditions are all gone. Reintroduction is guarded by `tools/ci/tests/test_pipeline_yaml.py` 112–125 and `tools/ci/tests/test_diagnose_content_understanding.py` 435–473 (rejection without network access, plus dispatch).
- [x] **Diagnostic CLI.**
  - `diagnose_content_understanding.py` `main(argv)` (211–225) matches the existing `main(argv=None)` style in `patch_internal_typing_support.py`.
  - `tools/ci/README.md` 185–210 accurately describes `inspect_models`: it sends only GETs, always returns 0, records HTTP errors, and `json.loads` can raise on a non-JSON response. It also accurately describes the mutating default mode.
- [x] **CU import coverage.** I checked every direct repo import in `cognitive/.../services/contentunderstanding/*.scala` against the audited set.
  - `HasServiceParams`, `HasAPIVersion`, `ServiceAuthHeaders`, `HasCognitiveServiceInput`, `HasInternalJsonOutputParser` and `CognitiveServicesBaseNoHandler` are all in `CognitiveServiceBase.scala` (lines 34, 306, 337, 458, 630, 715).
  - `codegen`, `core/schema`, `io/http`, `logging`, `param`, `stages/DropColumns`, `stages/Lambda` and the repo `org/apache/spark/ml/` helpers are covered.
  - The `openai`/`aifoundry` imports in `AIDefaults.scala` fall outside the boundary on purpose, matching the stated OpenAI/Foundry separation.
- [x] **Setup-template coverage.** `test_python_setup_templates_and_bootstrap_helper_keep_cu_enabled` (`test_e2e_impact.py` 208–229) derives the templates from the live pipeline, not from a copied list, and resolves the `sbt_cache.yml` `retryScriptPath` default (`tools/ci/sbt_retry.sh`, which is in `CU_FILES`).
- [x] **Preview check matches pytest's JUnit output.** I compared `run_content_understanding_e2e.py` 26–58 with the real suite: `setUpClass` SkipTest at `test_ContentUnderstandingE2E.py` 31–44 and the preview `skipUnless` at 116–120.
  - The `.//testcase[@name=...]` lookup plus rejection of `skipped`/`failure`/`error` children matches pytest's JUnit shape, including a whole-class skip.
  - A nonzero pytest result is returned unchanged.
  - Without preview opt-in, the report is neither deleted nor parsed, as before.
- [x] **Test duplication follows existing practice.** The CU variable mapping is asserted in both `test_e2e_impact.py` 648–656 and `test_pipeline_yaml.py` 131–137. The notebook-family wiring is already duplicated the same way (`test_pipeline_yaml.py` 388–427 and `test_e2e_impact.py` 599–645), so I didn't flag it as a new deviation.
- [x] **Documentation.**
  - The service connection in `Content Understanding.md` 719–756 now matches `pipeline.yaml` (`SynapseML OSS Build`).
  - The link anchor `#content-understanding-live-test-selection` matches the `###` heading at `tools/ci/README.md` line 156.
  - Absolute `blob/master` links are an established docs pattern.
- [x] **Read-only review.** I ran no commands, builds or tests. I did not reproduce the validation results quoted in the request. I did not read `reviews/pr-2879` or any sibling reviewer output.
- [ ] **Azure scheduling of the new step-level skip path was not observed.** A read-only review can't check this. `tools/ci/README.md` 180–181 already records it as pending observation in Azure.

## Issues

### Issue 1: The preview test name is a hardcoded string with no offline check, and the failure message doesn't say what went wrong
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py (also tools/ci/tests/test_content_understanding_e2e.py)
- **Line(s)**: run_content_understanding_e2e.py 41–57 (XPath literal at 44, message at 54); test_content_understanding_e2e.py 12–15 and the `test_opted_in_preview_requires_a_fresh_passing_report` payloads
- **Description**:
  - The runner's new pass/fail gate depends on a method name defined in another module (`cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py:120`). That name exists only as a string inside an XPath expression.
  - The offline tests copy the same string into synthetic reports and never read the real suite. They would still pass if the method were renamed or its preview guard changed.
  - The sibling CU runner takes a different approach:
    - It names its source contract in module constants (`NOTEBOOK`, `PROTOCOL_SOURCE`, `CELL_IDS` in `run_content_understanding_notebook.py` 25–53).
    - It checks that contract at runtime (335–336).
    - Its offline fixture copies the real notebook and protocol source (`test_content_understanding_notebook.py` 18–27), so contract drift fails in `CIHelpers`.
  - The single stderr message covers six different causes: missing report, unparsable XML, missing case, skipped, failure and error. It doesn't name the case.
- **Risk**:
  - A rename or refactor of the preview test passes the cheap offline gate. It fails only in the billable live step, which has no automatic rerun.
  - The generic message makes the maintainer open the JUnit artifact to find out why.
  - The most likely real cause, a skip because the variable didn't reach the process, is not distinguished from a malformed report.
- **Suggested Fix**:
  - Add a `PREVIEW_CASE = "test_preview_docx_layout_preserves_metadata"` module constant, and optionally the suite path. Use it in the XPath and build `PASSING_REPORT` from `runner.PREVIEW_CASE`.
  - Add one offline test asserting that `def {runner.PREVIEW_CASE}(` exists in the real `test_ContentUnderstandingE2E.py` under a `CONTENT_UNDERSTANDING_TEST_PREVIEW` guard.
  - Put the case name and the specific reason (report missing or unparsable, case absent, skipped, failure, error) in the stderr message.

### Issue 2: The user page repeats CI selection rules and makes the JUnit preview check sound like it applies to local runs
- **Severity**: Low
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md
- **Line(s)**: 741–742, 753–755
- **Description**:
  - The requirement is for the published page to point to the repository-hosted CI instructions, and line 740 does.
  - Lines 741–742 then restate how the detector verifies a merge ("exact queued two-parent merge commit with validated source metadata; source-branch checkouts do not qualify"). That rule already lives in `tools/ci/README.md` 127–133 and in `e2e_impact.changed_paths`. The result is two separately worded copies of one policy, one of them on a versioned user page.
  - Lines 753–755 say: "An opted-in run fails if its fresh JUnit report does not show the preview case passing, including when that case was skipped." This comes right after "Preview remains opt-in ... when running locally".
  - Only `tools/ci/run_content_understanding_e2e.py` performs that check. Running `test_ContentUnderstandingE2E.py` directly with the variable set has no report check. A run without credentials is skipped and exits 0, as this page's own lines 706–709 say.
- **Risk**:
  - The user-facing text can drift from the CI README and the code.
  - A reader may conclude that a local pytest run with preview opted in proves the preview case passed, when a skip still exits successfully.
- **Suggested Fix**:
  - Replace lines 741–742 with a phrase that defers to the link (for example, "PR builds that qualify under the [CI selection rules](...)"). Keep the merge-verification definition only in `tools/ci/README.md`.
  - Name the component that enforces the check in lines 754–755. For example: "In CI, `tools/ci/run_content_understanding_e2e.py` fails the step unless its fresh JUnit report shows the preview case passed; a skipped preview case counts as a failure."

### Issue 3: Nothing detects when CU gains a new direct dependency outside the audited list
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py (also tools/ci/tests/test_e2e_impact.py)
- **Line(s)**: e2e_impact.py 36–80; test_e2e_impact.py 203–205
- **Description**:
  - `CU_FILES` and `CU_PREFIXES` are a hand-written copy of CU's direct dependencies. `tools/ci/README.md` 160–167 states that this boundary covers "CU's own inputs, its shared base/HTTP contracts and handler adapter".
  - The only structural check, `test_audited_cu_inputs_exist_in_the_current_checkout`, catches listed entries that are deleted or renamed. It does not catch dependencies CU adds later.
  - Today every direct repo import in `services/contentunderstanding/*.scala` is covered (see the checklist), but nothing keeps it that way.
  - Example: a future PR adds a new import (say `core/utils/...` or another `services` package) to `ContentUnderstanding.scala`. That PR triggers CU because it edits a CU file. Later PRs that touch only the newly used file count as unrelated and skip live CU.
  - This is not a request for a full transitive dependency graph, which the requirements rule out. It is about keeping the README's documented direct-dependency claim true.
- **Risk**: The gate slowly drifts toward the default "unknown path skips CU" behavior. A CU regression introduced through a newly shared file would only show up on master or scheduled builds, after merge. Preventing that for direct contracts is the point of the audited list.
- **Suggested Fix**:
  - Add a small offline test that does the following:
    - Collect the `com.microsoft.azure.synapse.ml.*` and repo-owned `org.apache.spark.(ml|injections)` imports from `cognitive/src/main/scala/.../services/contentunderstanding/*.scala`.
    - Resolve each import to its package directory or defining file.
    - Assert `requires_content_understanding([path])` for each.
  - Scope the test to CU's own package so the intended OpenAI/Foundry exclusions for `AIDefaults.scala` stay as they are.
  - A lighter alternative is a test that records the audited import set and fails when it changes, which forces someone to re-audit `CU_FILES`/`CU_PREFIXES`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `85cc9d1659206f52a210ffd15c817c6afd65be85fe2ed5193074de08792fb77e`.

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

### Finding 3
- **Disposition**: Documented maintenance boundary; automatic import auditing not required.
- **Rationale**: The reviewer verified all current direct imports are covered. This concerns hypothetical future dependencies, not an introduced missing input. The agreed selector is manually audited, not an automatic dependency graph. README now explicitly requires re-auditing on dependency changes.
