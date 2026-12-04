---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 2
timestamp: "2026-12-03T17:43:19Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "711c4daedf43b889d0ffcc53cc4b5037e505b0decfb08850dedb805881c17f13"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-1-review-2-claude-opus-5.5.md
- **Issues Found**: 7
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read all of `tools/ci/e2e_impact.py`. I compared `requires_content_understanding` (77-104) and `main()` (206-216) with the module docstring (4) and the allowlist principle stated in `suites_for_path` (50). The `valid_path` extraction and the `select_changed_paths`/`suites_for_changes` split still give the same `select_suites` results for the three notebook outputs.
- [x] Read `pipeline.yaml` lines 1-440 and 740-900:
  - The three parameters and the `ContentUnderstandingDiagnostic` job are gone, and CIHelpers and BuildAndCacheSbt no longer have conditions.
  - PythonTests maps `detectTestImpact.runContentUnderstandingLive` into a job variable (765).
  - The snapshot, credential, live and notebook steps are gated with `ne(..., 'false')` (808, 840, 850, 860), so a missing output still means run.
  - Preview is enabled by the env setting at 854.
- [x] Searched docs, tools, .github, cognitive/src and templates for leftover `diagnoseContentUnderstanding`, `configure-defaults`, `ContentUnderstandingDiagnostic` and `diagnose_content_understanding` references. Only the new negative test assertions remain. No PATCH to `/defaults` remains in tools/ci.
- [x] Traced CU runtime dependencies:
  - `ContentUnderstanding.scala:6-15,129` uses `ServiceAuthHeaders` and `CognitiveServicesBaseNoHandler`, both in `CognitiveServiceBase.scala` (337 and 715).
  - It also uses core `io/http/Clients.scala:76` (`AsyncClient`), `SimpleHTTPTransformer.scala:71` and `param.ServiceParam`.
  - `AIDefaults.scala:6-11` imports OpenAI keys and `aifoundry.AIFoundryModel`.
- [x] Read `run_content_understanding_e2e.py` and `run_content_understanding_notebook.py`. The live suite runs the generated tests through `init_spark()`. The notebook runner checks the core and cognitive wheels and the JAR hashes recorded before coverage. Gating the snapshot together with the notebook is therefore consistent, and coverage uploads are unaffected, so I did not raise either point.
- [x] Read `docs/Explore Algorithms/AI Services/Content Understanding.md:700-775` and `tools/ci/README.md:99-163`. I compared the CI behavior each file describes with the changed pipeline.
- [x] Read the changed tests: `test_e2e_impact.py` (1-560), `test_pipeline_yaml.py` (1-260, 358-400, 960-1040) and `test_diagnose_content_understanding.py` (1-160, 400-451). The `io`, `Mock` and `HTTPError` imports are still used, and the GET-only inspection test (120-154) is still there.
- [x] Checked the diff against the AGENTS.md rules: the `pipeline.yaml` edit was approved by the engineer, and the diff has no `target/` edits, RDD code, JVM signature changes or credential exposure.
- [ ] I did not run any tests, builds or Azure tasks (read-only tools). Pass status comes from the supplied validation evidence, which does not prove that the live Azure conditions evaluate as intended.
- [x] I did not read `reviews/pr-2879` or any other reviewer's artifacts.

## Issues

### Issue 1: The CU live gate decides by file name, against the detector's allowlist principle, and skips changes to CU's direct dependencies
- **Severity**: Medium
- **File**: tools/ci/e2e_impact.py, tools/ci/README.md, tools/ci/tests/test_e2e_impact.py
- **Line(s)**: e2e_impact.py 4, 50, 77-104; README.md 99, 120-123, 131-132, 152-155; test_e2e_impact.py 178-189
- **Description**: The module's existing rule is "Use a positive allowlist; do not infer isolation from a module name" (line 50). The README section that now contains the CU paragraph says that production changes, build/dependency files, pipeline/templates and *unknown paths* run everything (120-123, 131-132).
  - `requires_content_understanding` works the other way round. It runs the CU live steps only when a path is one of five exact files or contains a CU/AIDefaults token. Every other valid path counts as "skip", including unknown paths.
  - `test_unrelated_changes_do_not_enable_cu_live_tests` locks this in for `core/src/main/...` and `cognitive/src/main/scala/example/OtherService.scala`.
  - But live CU behavior depends directly on files without CU names. The transformer extends `CognitiveServicesBaseNoHandler` and builds credentials with `ServiceAuthHeaders.resolve`, both in `cognitive/.../services/CognitiveServiceBase.scala`. It also uses core `io.http` (`SimpleHTTPTransformer`, `AsyncClient`) and `param.ServiceParam`.
  - The gated steps run through `templates/conda.yml`, `templates/kv.yml`, `templates/sbt_cache.yml` and `environment.yml`, and none of these are in the gate.
  - README 154-155 says "The same merge validation, full-test override, and fail-open behavior apply". That is not true for unknown paths.
- **Risk**: The CU doc says the offline tests "do not establish ... a live service connection" (`Content Understanding.md:711-714`). A PR that changes shared auth-header resolution, the HTTP client, `ServiceParam`, or the job's conda/template wiring would skip the only tests that call the real service and could merge green. The regression would first appear on post-merge master or the daily build, and could be blamed on a later PR. Having two opposite policies under one docstring and one README section will also mislead whoever extends either of them.
- **Suggested Fix**: Choose one explicit model and document it.
  - **Option A (consistent with the module):** define a named CU-input set covering CU's direct dependencies: CU paths, `services/CognitiveServiceBase.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/`, `.../param/`, the PythonTests templates, `environment.yml`, `build.sbt` and `project/`.
  - **Option B (same safety):** invert it into an audited list of paths that cannot affect CU, for example `lightgbm/`, `vw/`, `opencv/`, `deep-learning/`, `website/`, `GOVERNANCE_FILES`, non-CU docs and other modules' test trees. Unknown paths then run.
  - **If the narrow name-based gate is an accepted trade-off:** put it in its own README subsection and state it plainly. Say that unlisted paths, including shared core/cognitive infrastructure, skip live CU on PRs, and that master, daily and `fullTests=true` builds provide that coverage. Also fix the module docstring and add test cases that record the decision for `CognitiveServiceBase.scala` and `core/.../io/http/`.

### Issue 2: The CU user doc now contradicts the CI contract (preview is enabled and the live steps are gated)
- **Severity**: Medium
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md
- **Line(s)**: 719-743 (especially 721, 735, 742-743); pipeline.yaml 808, 840, 850, 854, 860
- **Description**: The "Shared Foundry resource in CI" section says the cognitive lane "runs the live GA suite". It also says: "The preview case remains opt-in via `CONTENT_UNDERSTANDING_TEST_PREVIEW=1`; normal CI validates GA."
  - The diff sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` on the live step (854).
  - It also makes the snapshot, credential, live and notebook steps depend on `runContentUnderstandingLive`.
  - Only `tools/ci/README.md` was updated, so two repository docs now describe opposite CI behavior.
  - The CU doc says nothing about PR impact gating or the `fullTests=true` override.
- **Risk**: This page is published on the website. Readers will think CI does not exercise preview, so they may discount preview failures or add a redundant job. Contributors trying to find out why live CU did not run on their PR will read that it always runs.
- **Suggested Fix**: Rewrite the section to say:
  - Both the GA and preview cases run.
  - The four CU steps run on non-PR builds, on `fullTests=true`, when detection is uncertain, and on PRs that match the CU selector. Link to `tools/ci/README.md` and `e2e_impact.py` for the exact rule.

  This doc matches the selector itself, so editing it will run the live steps.

### Issue 3: The CU path rule is hard-coded inside the function and uses substring matching, unlike the module's named policy constants
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py, tools/ci/README.md
- **Line(s)**: e2e_impact.py 86-103 (compare 23-35); README.md 110, 152-153
- **Description**: The notebook selector keeps its policy data in module-level constants (`GOVERNANCE_FILES`, `GOVERNANCE_PREFIXES`, `MODULES`). Tests parametrize over them, and the README points to them ("The exact list is in `GOVERNANCE_FILES`").
  - The CU rule instead hard-codes a 5-path tuple and a 4-token tuple inside the loop. It matches the tokens case-insensitively anywhere under `cognitive/`, `docs/` or `tools/ci/`. That is not a dependency model.
  - `"aidefaults"` also matches `OpenAIDefaults.scala`, `OpenAIDefaults.py`, `OpenAIDefaultsSuite.scala` and `test_OpenAIDefaults.py`. The AI Defaults doc (line 161) says CU "never inherits OpenAI defaults".
  - Meanwhile `services/aifoundry/`, which `AIDefaults.scala:10` imports, is not included.
  - The README describes the set only in prose.
- **Risk**: PRs that only touch OpenAI defaults trigger billable live CU runs. Changes to the token list are harder to review and test as data, and the README and code can drift because neither is the single source of truth.
- **Suggested Fix**:
  - Move the rule into named constants (for example `CU_FILES` and `CU_PREFIXES`) using explicit directory prefixes and exact `AIDefaults` file paths, and match by prefix or exact path.
  - Parametrize the tests over those constants.
  - Point the README at them, as line 110 does for governance files.
  - Decide explicitly whether `OpenAIDefaults*` belongs in the set.

### Issue 4: The CU decision is added beside the suite selector instead of being a first-class output
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py, pipeline.yaml, tools/ci/README.md
- **Line(s)**: e2e_impact.py 4, 164, 193-216; pipeline.yaml 147; README.md 101-103
- **Description**: Several descriptions still treat the module as a notebook-only selector:
  - the module docstring ("Skip notebook E2E jobs only…");
  - the detector step's display name, 'Select PR notebook E2E jobs';
  - the non-PR log message ("all notebook E2E jobs remain enabled");
  - the README intro ("can skip the five Databricks CPU jobs…").

  There are also structural gaps:
  - The per-path log lines (196-198) explain only the notebook suites. A PR that skips live CU logs just `runContentUnderstandingLive=false` with no reason.
  - `main()` duplicates the print/`##vso` output lines.
  - `main()` composes `select_changed_paths` and `suites_for_changes` itself, separately from the `select_suites` wrapper that tests use. The failure-mode tests (shallow history, symlinks, metadata mismatch, git errors, detection exceptions) check only `select_suites`, so the CU output on those paths is covered only indirectly through `None`.
- **Risk**: Triage is harder when CU live tests don't run, and the docs and code can drift apart. If `main()` later diverges from `select_suites`, the failure-mode tests would not catch it.
- **Suggested Fix**:
  - Add a single `select_outputs(repo, env) -> dict[str, bool]` used by both `main()` and the tests, with a shared `emit(variable, enabled)` helper.
  - Include the CU decision in the per-path log lines.
  - Update the docstring, the step's display name, the non-PR message and the README intro.
  - Assert the CU output in the parametrized failure-mode tests.

### Issue 5: The tests that guard who consumes the detector miss the new job-variable route and repeat the same checks
- **Severity**: Low
- **File**: tools/ci/tests/test_e2e_impact.py, tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: test_e2e_impact.py 489-490, 497, 551; test_pipeline_yaml.py 123-124, 181-187, 367
- **Description**: The guard that lists allowed consumers of `detectTestImpact` (test_e2e_impact.py 489-490) looks only at job-level `condition`. The coverage-job guard (551) does the same.
  - The new consumer passes the output through PythonTests `variables` into step conditions, so neither guard sees it. PythonTests now uses the detector without being an allowed consumer.
  - The CU test checks that the four CU steps include the gate. Nothing checks that no other PythonTests step references it, such as 'Test Python Code', 'Publish Test Results', 'Generate Codecov report' or the codecov template. That is the stated invariant that ordinary Python tests are unchanged.
  - The "CIHelpers/BuildAndCacheSbt have no condition" check now appears in three places: test_pipeline_yaml.py 123-124 and 367, and test_e2e_impact.py 497.
- **Risk**: A future step-level gate on ordinary tests or coverage that uses the same variable pattern would pass both guards and quietly drop PR coverage.
- **Suggested Fix**:
  - Have the consumer guard scan the whole serialized job (for example `yaml.safe_dump(job)`), and allow PythonTests only for the `runContentUnderstandingLive` mapping.
  - Assert that the set of PythonTests steps whose condition references `runContentUnderstandingLive` is exactly the four CU steps.
  - Keep the no-condition check in one place.

### Issue 6: The removed-flag test checks argparse in a subprocess that inherits the developer's credentials
- **Severity**: Low
- **File**: tools/ci/tests/test_diagnose_content_understanding.py
- **Line(s)**: 437-450
- **Description**: The new test runs `python -m tools.ci.diagnose_content_understanding --configure-defaults` and asserts argparse's exit code 2 and its error message.
  - That checks argparse and one flag spelling, not the actual contract that the diagnostic never writes CU defaults. The contract is already covered by the GET-only inspection test (120-154) and the pipeline test.
  - Every other test in the file runs in-process with a patched `build_opener` or a local loopback server. This one runs the real `__main__` with the caller's environment and no timeout.
  - The script's default mode (`diagnose`) sends live PUT, poll and DELETE requests using `CONTENT_UNDERSTANDING_ENDPOINT` and `CONTENT_UNDERSTANDING_API_KEY` from the environment.
- **Risk**: If a later refactor started ignoring unknown arguments (for example `parse_known_args`), this test would make a billable live analyzer request on any machine with CU credentials exported, as the E2E suite tells developers to do. It could also hang for up to the 600-second provisioning deadline. Re-adding the feature under a different flag name would pass silently.
- **Suggested Fix**: Either drop the test, since the contract is already covered, or make it in-process:
  - add `main(argv)` or `build_parser()`;
  - `monkeypatch.delenv` the CU variables;
  - patch `build_opener` to fail on any call;
  - assert `SystemExit` with code 2.

  If you keep a subprocess, pass a scrubbed `env` and a `timeout`.

### Issue 7: The retained standalone diagnostic has no documented way to run it now that its only caller is gone
- **Severity**: Low
- **File**: tools/ci/README.md, tools/ci/diagnose_content_understanding.py
- **Line(s)**: README.md 157-159; diagnose_content_understanding.py 1, 211-223
- **Description**: The removed pipeline job was the only thing that ran `diagnose_content_understanding.py`. No pipeline, workflow or doc refers to it now; only tests do. The README says the standalone diagnostic "still supports analyzer diagnostics and read-only model inspection" but does not give:
  - the command (`python -m tools.ci.diagnose_content_understanding [--inspect-models]` from the repo root);
  - the required environment variables (`CONTENT_UNDERSTANDING_ENDPOINT` and `CONTENT_UNDERSTANDING_API_KEY`);
  - where the output goes (`target/cu-analyzer-diagnostic/evidence.json` or `models.json`);
  - that the default mode creates and then deletes a temporary `synapseml_purchase_order_ci_*` analyzer on the target resource.
- **Risk**: The roughly 220-line module and its extensive tests may rot unused. Someone running it against the shared resource may not realize the default mode modifies that resource.
- **Suggested Fix**: Add a short usage block to the README or the module docstring with the command, environment variables, outputs, and which mode modifies the resource.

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

### Issue 6
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 7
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
Original generated report SHA-256: `c43179eb9a4edb314cf9f214fac27b0b9911cfd373205c509f2b7e74d1656751`.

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
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (shared-inputs)**: Added named CU_FILES and CU_PREFIXES for shared Cognitive authentication, core HTTP/params/schema/contracts, Python bootstrap, wrapper/test generation, handler UDF packing, JAR discovery, packaging and PythonTests setup dependencies, plus the Quick Examples import page. Changes directly affecting CU must not skip its live coverage merely because their names lack a CU token.
- **Verification**: Positive dependency-path tests and independent CLI output cases.
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.
- **What/why (output-contract)**: Added select_outputs as the shared CLI decision function, opposite-direction CLI cases, literal Azure output assertions, and exact FULL_OUTPUTS mapping assertions across metadata, shallow history, type-change, override and detection-error cases. Catch accidental coupling of CU and notebook decisions and preserve conservative behavior when detection is uncertain.
- **Verification**: CLI tests assert all four emitted stdout/Azure variable pairs, including CU-only, notebook-only, full override and malformed merge metadata. Real-Git cases exercise CU input deletion and exact-content rename out to an unrelated path through select_outputs.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (pipeline-contract)**: Asserted the complete and(...) condition, exactly four gated PythonTests steps, no job/matrix override, consumer-variable binding and unchanged coverage gates. Removed flag identifiers are checked throughout the raw pipeline. Protect ordinary Python tests, publishing and all coverage uploads from being gated through the CU alias.
- **Verification**: Pipeline YAML tests and selector consumer/coverage integration tests.

### Finding 6
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.

### Finding 7
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.
