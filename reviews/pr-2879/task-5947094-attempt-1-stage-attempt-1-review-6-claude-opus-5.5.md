---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 6
timestamp: "2026-12-03T17:40:21Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "59653dd0f7a31d83c26bf591969bee4328cf8fbc4bb4ad490964a1421daaf3b4"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-1-review-6-claude-opus-5.5.md
- **Issues Found**: 7
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read all of `tools/ci/e2e_impact.py` (lines 1-221). `select_changed_paths` returns `None` for non-PR builds, a full-test override that is enabled or unknown, and detection errors (lines 162-189). `requires_content_understanding(None)` and `requires_content_understanding([])` both return True (lines 77-82). `main()` runs the git diff once and prints the CU line after the three family outputs (lines 206-215).
- [x] Read `pipeline.yaml` lines 141-153, where the detector step is `name: detectTestImpact` with displayName `'Select PR notebook E2E jobs'` at line 147. Read lines 762-873 for `PythonTests`. The job variable at line 765 maps `detectTestImpact.runContentUnderstandingLive`. Only the snapshot, key-fetch, live E2E, and notebook steps (lines 808, 840, 850, 860) use `ne(variables['runContentUnderstandingLive'], 'false')`. `Test Python Code`, `Publish Test Results`, and the coverage steps are not gated. A missing output gives an empty string, so the steps still run. `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` is at line 854.
- [x] Searched `tools/`, `docs/`, `cognitive/`, `.github/`, `templates/`, `pipeline.yaml`, `README.md`, `CONTRIBUTING.md`, and `AGENTS.md` for the removed parameters, the job, `configure[-_]defaults`, and `cu-analyzer-diagnostic`. The only remaining hits are the new negative test assertions and the diagnostic's own output path (`diagnose_content_understanding.py:219`).
- [x] Checked `tools/ci/diagnose_content_understanding.py` after the removal. Every remaining import is used, no PATCH or defaults-write path remains, and the CLI is now the default diagnose mode or `--inspect-models`. `io`, `Mock`, and `HTTPError` are still used in `test_diagnose_content_understanding.py` (lines 135-428), so no imports were left unused.
- [x] Confirmed that `run_content_understanding_e2e.py` calls `subprocess.run` without `env=`, so the preview flag reaches `test_ContentUnderstandingE2E.py:115-133` (`prebuilt-layout`, `2026-06-01-preview`). `cuNotebookEvidenceReady` is set only at `run_content_understanding_notebook.py:433`, so the evidence publish step is skipped naturally when the gate is false.
- [x] Checked the documentation. `docs/Explore Algorithms/AI Services/Content Understanding.md:719-743` is stale (Issue 1). `AI Defaults.md:159-161` says CU "never inherits OpenAI defaults". `OpenAIDefaults.scala:11` and `OpenAIDefaults.py:20` share state only with the `openai` scope. `AIDefaults` is not referenced by the live suite, the notebook runner, or the quickstart notebook.
- [x] Traced CU's runtime dependencies to paths with no CU keyword. `ContentUnderstanding.scala:50-51` extends `CognitiveServicesBaseNoHandler` (`CognitiveServiceBase.scala:715`) and mixes in `HasCognitiveServiceInput` (line 458) and `HasInternalJsonOutputParser` (line 630). It also uses `core/.../io/http/Clients.scala` (`AsyncClient`, line 50).
- [x] Checked the test guards at `test_e2e_impact.py:489-490` and `550-551`, which look only at the job `condition`. Checked `test_pipeline_yaml.py:130-134`, which hard-codes the output name as a literal. A grep showed that no test asserts the detector displayName.
- [ ] I did not run tests, builds, or any Azure or Spark requests; this was a read-only lens. I relied on the supplied validation evidence (215 passed on Linux, 201 passed plus 14 Bash-only skips on Windows, Black unchanged, `git diff --check` clean) without re-running it. None of that proves how Azure evaluates the conditions live.

## Issues

### Issue 1: The published CU doc still says CI validates only GA and runs the live steps on every build
- **Severity**: Medium
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md
- **Line(s)**: 719-752 (especially 721, 728-729, 735-743)
- **Description**: The "Shared Foundry resource in CI" section says the cognitive `PythonTests` lane "runs the live GA suite" (line 721). It also says "The preview case remains opt-in via `CONTENT_UNDERSTANDING_TEST_PREVIEW=1`; normal CI validates GA." (lines 742-743). This diff sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` on the live step (`pipeline.yaml:854`), so normal CI now runs `test_preview_docx_layout_preserves_metadata` (`prebuilt-layout` on `2026-06-01-preview`). The section still describes the live E2E and semantic-notebook steps as unconditional in the cognitive lane (lines 735-752). It never mentions that PR builds now run them only when `runContentUnderstandingLive` is true. The shared-account prerequisites (lines 728-729) list only `prebuilt-read`, not the preview API and analyzer that CI now needs. The diff updated only `tools/ci/README.md`.
- **Risk**: This page is published on the website and is how contributors learn about CU CI. They will expect live CU coverage on every PR and may wrongly assume a green PR exercised it. Administrators checking the shared account against the listed prerequisites will miss the preview-API requirement, which could leave an unexplained red cognitive lane. The page also contradicts the new README paragraph.
- **Suggested Fix**: Change line 721 and lines 742-743 to say that CI runs the GA cases plus the preview `prebuilt-layout` case: CI sets `CONTENT_UNDERSTANDING_TEST_PREVIEW=1`, and it stays opt-in locally. Add a sentence that PR builds run the live E2E and notebook steps only when `tools/ci/e2e_impact.py` detects CU impact. Non-PR builds, `fullTests=true`, and uncertain detection always run them. Link to `tools/ci/README.md`. Add `2026-06-01-preview`/`prebuilt-layout` to the prerequisites at line 728. Optionally, while editing this paragraph, fix a pre-existing mismatch: line 725 names the `SynapseML Build` connection, but `pipeline.yaml` uses `SynapseML OSS Build`. Editing this file turns the CU gate on, so the live steps will check the fix.

### Issue 2: The detector logs don't explain the CU live-test decision
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py
- **Line(s)**: 77-104, 164, 193-199, 213-215
- **Description**: For notebook E2E, `suites_for_changes` logs each path's requirements. For CU, only the final `runContentUnderstandingLive=true|false` line is printed. `requires_content_understanding` does not log which path or rule (exact file or keyword) matched, or that nothing matched. A CU-only change such as `cognitive/src/test/python/.../test_ContentUnderstandingE2E.py` logs "requires: no notebook E2E" while CU live is turned on. The non-PR message at line 164 says only "all notebook E2E jobs remain enabled" and leaves out the CU live tests.
- **Risk**: When the cognitive lane unexpectedly runs (which is billable) or skips live CU, maintainers have to work out the keyword rule from the source. A gate that controls billable calls and secret fetches deserves the same traceability as the notebook families.
- **Suggested Fix**: Leave stdout unchanged, since it is the asserted output contract, and add stderr diagnostics. For example, log the first matching path and rule (`CU live tests required by "docs/.../Content Understanding.md" (keyword "content understanding")`) or `No changed path requires CU live tests`. Change line 164 to "...notebook E2E jobs and CU live tests remain enabled." `test_cli_emits_exact_complete_output_contract` checks only stdout, so this is safe; add a `capsys` assertion for the reason line.

### Issue 3: The detector's names and docstrings still describe only notebook E2E selection
- **Severity**: Low
- **File**: pipeline.yaml; tools/ci/e2e_impact.py
- **Line(s)**: pipeline.yaml:147; e2e_impact.py:4, 77, 162
- **Description**: The detector step is still displayed as `'Select PR notebook E2E jobs'`, and the module docstring says "Skip notebook E2E jobs only for audited, isolated PR inputs." The step now also decides the CU step gates in `PythonTests`. `select_changed_paths` returns `None` to mean "unproven, run everything", and `requires_content_understanding` treats both `None` and `[]` as "run", but neither function documents this. The name `select_changed_paths` suggests it picks a subset, but it actually returns either verified paths or a "do not narrow" marker.
- **Risk**: Someone in the ADO timeline won't connect skipped CU steps to "Select PR notebook E2E jobs". A later cleanup such as `paths or []` could reverse the fail-open behaviour, because the `None` contract is only implied by the callers.
- **Suggested Fix**: Rename the displayName to something like `'Select PR notebook E2E jobs and CU live tests'` and keep `name: detectTestImpact`, so the output references don't change. Update the module docstring to cover both outputs. Add one-line docstrings stating that `None` or an empty list means the change is unproven and every test stays enabled. Optionally rename the function to `verified_pr_changed_paths`.

### Issue 4: The `aidefaults` substring also matches unrelated `OpenAIDefaults` files
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py
- **Line(s)**: 94-103
- **Description**: The check `name in path.lower()` runs over the whole path, and `openaidefaults` contains `aidefaults`. So `cognitive/.../openai/OpenAIDefaults.scala`, `OpenAIDefaults.py`, `test_OpenAIDefaults.py`, and `OpenAIDefaultsSuite.scala` all turn on CU live tests. `AI Defaults.md:159-161` says CU "never inherits OpenAI defaults", and `OpenAIDefaults` shares state only with the `openai` scope (`OpenAIDefaults.scala:11`). The README trigger list (`README.md:152`) doesn't mention OpenAI defaults, and no test fixes the behaviour either way. Even the explicit `AIDefaults` trigger only anticipates future use for now: the live suite, the notebook runner, and the quickstart notebook never reference `AIDefaults`, and `ContentUnderstanding.scala:81` turns `transferGlobalParamsToParamMap` into a no-op.
- **Risk**: PRs that only touch OpenAI defaults would fetch the CU key and run billable CU analyses (GA and preview) plus the notebook, which creates and deletes an analyzer. That adds cost and time and exposes those PRs to CU service flakiness, which is exactly what the gate was added to avoid.
- **Suggested Fix**: Match the file name instead of a raw substring, for example `re.fullmatch(r"(test_)?AIDefaults(Suite)?\.(py|scala)", PurePosixPath(path).name)`, and keep the explicit `AI Defaults.md` entry. If the broad match is intended, document it instead. Either way, add an `.../openai/OpenAIDefaults.scala` case to the parametrized CU tests so the decision is pinned.

### Issue 5: The README implies CU selection runs on unknown paths, like the notebook selector
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 103, 150-156
- **Description**: The section says "any unrecognized path enables all seven jobs" (line 103), and the new paragraph says "The same merge validation, full-test override, and fail-open behavior apply" (lines 154-155). CU selection works the other way: it is a keyword allowlist, so any valid path it doesn't recognize skips the live CU tests. CU's runtime depends on files without CU keywords: `CognitiveServiceBase.scala` (the base class and traits) and `core/.../io/http/Clients.scala`, as well as `build.sbt`, `environment.yml`, and `templates/*.yml`. PRs that touch only those files skip live CU. In the other direction, "the CU pipeline/selection wiring" (line 153) understates the rule: any edit to `pipeline.yaml` turns it on. The paragraph also sits between the `CIHelpers` and selector-test paragraphs instead of in its own subsection.
- **Risk**: Reviewers may assume a PR that changes the shared base class, the HTTP transport, or dependencies got live CU coverage. Regressions would then appear only in post-merge master or nightly builds.
- **Suggested Fix**: Move the paragraph into its own `###` subsection and state the exact rule. The exact-file list is `pipeline.yaml`, `e2e_impact.py`, the two selector/pipeline tests, and `AI Defaults.md`. Keyword matching is case-insensitive and applies only under `cognitive/`, `docs/` and `tools/ci/`. Fail-open applies only to non-PR builds, `fullTests`, and detection errors; unrecognized valid paths skip. Note that changes to the shared base class, `core` HTTP, build files, dependencies, and templates rely on master/nightly coverage unless the build is queued with `fullTests=true` on `refs/pull/<n>/merge`.

### Issue 6: The pipeline tests don't tie the new gate to the detector constant or limit it to the CU steps
- **Severity**: Low
- **File**: tools/ci/tests/test_pipeline_yaml.py; tools/ci/tests/test_e2e_impact.py
- **Line(s)**: test_pipeline_yaml.py:130-134, 180-189; test_e2e_impact.py:489-490, 550-551
- **Description**: There are two gaps:
  1. The `PythonTests` mapping is checked against a hard-coded string, while the family conditions are checked against `OUTPUTS[...]`. If `CU_OUTPUT` is renamed, both the CLI test and the pipeline test still pass. The pipeline would then read a missing output, get an empty string, and leave the gate permanently on.
  2. The "only audited consumers" guard (lines 489-490) and the coverage-preservation guard (lines 550-551) look only at the job `condition`. `PythonTests` now reads `detectTestImpact` through job `variables`, which neither guard sees. Nothing checks that `Test Python Code`, `Publish Test Results`, `Generate Codecov report`, or the codecov template steps stay free of `runContentUnderstandingLive`.
- **Risk**: A rename could silently disable the cost-saving gate. A future edit that gates a coverage step on this variable would drop the cognitive coverage upload on non-CU PRs. That would stall Codecov's `after_n_builds`, and every current test would still pass.
- **Suggested Fix**: Import `CU_OUTPUT` and build the expected mapping from it. Scan each job's serialized YAML for `detectTestImpact` and allow it only in the three families, `FabricTestCertificate`, and the one `PythonTests.variables` mapping. Assert that `runContentUnderstandingLive` appears in exactly the four CU step conditions.

### Issue 7: The standalone diagnostic lost its only documented invocation
- **Severity**: Low
- **File**: tools/ci/diagnose_content_understanding.py; tools/ci/README.md
- **Line(s)**: diagnose_content_understanding.py:1, 211-223; README.md:157-159
- **Description**: The removed job was the only place that showed how to run the script: `python3 -m tools.ci.diagnose_content_understanding [--inspect-models]` with `CONTENT_UNDERSTANDING_ENDPOINT` and `CONTENT_UNDERSTANDING_API_KEY`. The README doesn't name the file, command, environment variables, or outputs (`target/cu-analyzer-diagnostic/evidence.json` and `models.json`). It also doesn't say that the default mode creates and then deletes a `ci-<uuid>` analyzer. The argparse description covers only analyzer creation, and `--inspect-models` has no `help=`. The script imports `tools.ci.*`, so running it with `python tools/ci/diagnose_content_understanding.py` fails with `ModuleNotFoundError`.
- **Risk**: Engineers may run the billable mode that creates resources when they wanted read-only inspection, or hit the import error and conclude the tool is broken. A pre-existing gap also matters more now: `inspect_models` doesn't check for a missing endpoint or key the way `diagnose` does, so with unset variables it fails with an opaque `unknown url type` error.
- **Suggested Fix**: Add a short README subsection with the `-m` command (run from the repo root), the environment variables, the output paths, and the side-effect difference: the default mode PUTs and then DELETEs an analyzer, while `--inspect-models` only sends GETs. Add `help=` text to the flag and mention both modes in the module docstring. Optionally reuse the endpoint and key check in `inspect_models`.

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
Original generated report SHA-256: `4b2505a51a21116a8e0a1f4d60862c1f29a0a59ee538d4245304fca1cb72e7fb`.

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
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.
- **What/why (shared-inputs)**: Added named CU_FILES and CU_PREFIXES for shared Cognitive authentication, core HTTP/params/schema/contracts, Python bootstrap, wrapper/test generation, handler UDF packing, JAR discovery, packaging and PythonTests setup dependencies, plus the Quick Examples import page. Changes directly affecting CU must not skip its live coverage merely because their names lack a CU token.
- **Verification**: Positive dependency-path tests and independent CLI output cases.

### Finding 6
- **Disposition**: Addressed in the final source candidate.
- **What/why (pipeline-contract)**: Asserted the complete and(...) condition, exactly four gated PythonTests steps, no job/matrix override, consumer-variable binding and unchanged coverage gates. Removed flag identifiers are checked throughout the raw pipeline. Protect ordinary Python tests, publishing and all coverage uploads from being gated through the CU alias.
- **Verification**: Pipeline YAML tests and selector consumer/coverage integration tests.

### Finding 7
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.
