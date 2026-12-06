---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 2
timestamp: "2026-12-03T18:18:13Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "0db60e49fc0a074e02c81a4f9340e085393e50b18105bb1a693e01a6396b3669"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-2-review-2-claude-opus-5.5.md
- **Issues Found**: 6
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the live candidate source for every changed file:
  - `pipeline.yaml` lines 40-240 and 756-880.
  - `tools/ci/e2e_impact.py` lines 1-269.
  - `tools/ci/diagnose_content_understanding.py` lines 1-40 and 150-229.
  - `tools/ci/README.md` lines 96-190.
  - `docs/Explore Algorithms/AI Services/Content Understanding.md` lines 716-760.
  - The four affected test files under `tools/ci/tests/`.
- [x] Checked how the pipeline consumes the new output:
  - `pipeline.yaml:765` maps `dependencies.BuildAndCacheSbt.outputs['detectTestImpact.runContentUnderstandingLive']` into a job variable.
  - The four CU steps use `ne(variables['runContentUnderstandingLive'], 'false')`: the JAR snapshot (808), the Key Vault fetch (840), the live E2E suite (850) and the semantic notebook (860). A missing output gives `''`, so the steps run.
  - `Test Python Code` (809-837) and the coverage steps are not gated.
  - The notebook evidence publish step (867) is still gated by `cuNotebookEvidenceReady`.
- [x] Checked how the outputs are emitted:
  - `select_outputs` (`e2e_impact.py:251-257`) runs detection once and feeds both policies.
  - `main` (260-265) emits the three notebook outputs, then `runContentUnderstandingLive`.
  - Explanations go to stderr at lines 126, 131, 142, 144, 206-233 and 243.
  - I inspected the CLI-contract and wiring tests in `test_e2e_impact.py`, plus `test_pipeline_yaml.py:112` and `:128`.
- [x] Checked that the removals are complete. I searched `pipeline.yaml`, `templates/`, `.pipelines/`, `.github/`, `tools/`, `docs/` and the root guides for these names:
  - `diagnoseContentUnderstanding`, `inspectContentUnderstandingDeployments`, `configureContentUnderstandingDefaults`, `ContentUnderstandingDiagnostic`.
  - `--configure-defaults`, `deployments.json`, `defaults.json`.
  - They now appear only in negative assertions (`test_pipeline_yaml.py:117-119` and `test_diagnose_content_understanding.py:448-450`).
- [x] Checked the offline diagnostic dispatch:
  - `diagnose_content_understanding.py:211-225` accepts only `--inspect-models`.
  - `inspect_models` (171-208) sends two GET requests and writes `models.json`.
  - Tests: `test_diagnose_content_understanding.py:118` (GET-only), 435-453 (the removed option is rejected with network access mocked to fail) and 456-473 (dispatch).
- [x] Traced the preview flag end to end:
  - `pipeline.yaml:854` sets it, and `test_pipeline_yaml.py:196` asserts it.
  - `run_content_understanding_e2e.py:24-36` passes the inherited environment to pytest.
  - `test_ContentUnderstandingE2E.py:28` and `:116-119` run `prebuilt-layout` on `2026-06-01-preview` only when the flag is `"1"`.
  - This matches docs lines 728-729 and 749-751.
- [x] Compared the CU trigger rules against the code they protect:
  - Rules: `CU_FILES`, `CU_PREFIXES` and the token rules at `e2e_impact.py:36-80`.
  - Direct `com.microsoft.azure.synapse.ml.*` imports of `contentunderstanding/*.scala`, `CognitiveServiceBase.scala:6-14` and `AIDefaults.scala:6-13`.
  - The test-generation chain: `project/CodegenPlugin.scala:147` and `:317-319`, and `run_content_understanding_e2e.py:20-29`.
  - CU's opt-outs at `ContentUnderstanding.scala:80-83`.
  - The positive (156-191), negative (194-222), uncertain (225-230) and logging (233-246) tests.
- [x] Checked how the docs are published:
  - The page is listed in `website/sidebars.js:40`.
  - `tools/docgen/docgen/manifest.yaml:2-4` copies `docs/` into `website/docs/`.
  - `.github/workflows/website-deploy.yml` lines 7, 13 and 60-61 rebuild the site when docs change.
  - `website/docusaurus.config.js` has no `onBrokenLinks` override.
  - Link convention in `docs/`: absolute `github.com/microsoft/SynapseML/(blob|tree)/` links appear 133 times in 40 files, and the only other link to `tools/` is absolute.
- [x] Used the README's notebook-selection section (99-154) and AGENTS.md as the in-repo conventions. AGENTS.md asks reviewers to inspect skipped tests; the plan records that the engineer approved the `pipeline.yaml` edits.
- [ ] Nothing was executed. This is a read-only review. The test results (Linux 252 passed; Windows 238 passed with 14 Bash-only skips; Black; `git diff --check`) are the submitter's report, not reproduced here. I observed no live Azure run, Docusaurus build or Azure Pipelines expression evaluation.

## Issues

### Issue 1: Published CU page links outside the docs tree, so the link breaks on the website
- **Severity**: Medium
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md
- **Line(s)**: 740
- **Description**: `[CI selection rules](../../../tools/ci/README.md#content-understanding-live-test-selection)` is the only relative Markdown link in `docs/` that points outside the docs root. The page's other relative links (lines 37, 42 and 681) stay inside `docs/`.
  - The page is published: `website/sidebars.js:40` lists it, and `tools/docgen/docgen/manifest.yaml:2-4` copies `docs/` into `website/docs/`.
  - `.github/workflows/website-deploy.yml` runs `npm test` and `npm run build` whenever `docs/**` changes.
  - The website contains no `tools/ci/README.md`, so the link breaks there and in any versioned docs taken from this page.
  - `website/docusaurus.config.js` keeps the default broken-link settings. The build will at least warn about a broken Markdown link, and may fail under the default `onBrokenLinks: 'throw'`. I could not confirm which, because `node_modules` is not installed locally.
  - The repo convention is an absolute GitHub URL. For example, the only other `docs/` link to `tools/` is `https://github.com/microsoft/SynapseML/tree/master/tools/init_scripts`.
- **Risk**: The CI explanation the task asked to publish has a dead link on the public site, and the next docs change could fail the website deploy.
- **Suggested Fix**: Use `https://github.com/microsoft/SynapseML/blob/master/tools/ci/README.md#content-understanding-live-test-selection`.

### Issue 2: The CU trigger list has no drift guard and misses inputs the README says it covers
- **Severity**: Medium
- **File**: tools/ci/e2e_impact.py
- **Line(s)**: 36-80, 122-145 (also tools/ci/README.md 160-168 and tools/ci/tests/test_e2e_impact.py 156-191)
- **Description**: The notebook policy runs everything for an unknown path. The approved CU policy does the opposite: any valid path not in the lists skips live CU (README 166-168). So the lists must be complete, but only a hand-picked list of example tests protects them. Nothing ties the rules to CU's actual imports or build chain, and two direct inputs already fall through:
  - **`core/contracts/`**: `core/src/main/scala/com/microsoft/azure/synapse/ml/core/contracts/Params.scala` defines `HasOutputCol`. `CognitiveServiceBase.scala:7` imports it and mixes it into `CognitiveServicesBaseNoHandler` (line 715). README line 162 promises "core HTTP/params/schema", but the rules list only `ml/param/` and `ml/core/schema/` (lines 72-74).
  - **Test-side code generation**: `project/CodegenPlugin.scala:147` and `:317-319` run `Test / runMain ...codegen.PyTestGen`. That code lives in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/` (`PyTestGen.scala`, `TestGen.scala`) and builds `cognitive/target/scala-2.12/generated/test/python`, the exact tree `run_content_understanding_e2e.py:20-29` executes. Only the main-side `codegen/` prefix is listed (line 73), although README line 162 promises "code generation". The notebook policy's own test treats `TestGen.scala` as a shared input (`test_e2e_impact.py:89`).
  - **`fabric/FabricClient`** (`CognitiveServiceBase.scala:9`) is also missing. That exclusion is defensible, because `ContentUnderstanding.scala:83` returns `None` from `getFabricFallbackAuthHeader` and CI does not run on Fabric, but the exclusion is not written down anywhere.
- **Risk**: PRs that change real CU inputs silently skip live CU, and breakage shows up only in non-PR builds after merge. A future import added to the CU sources or `CognitiveServiceBase.scala` widens the gap without any test failing.
- **Suggested Fix**:
  - Add a structural test that collects the `com.microsoft.azure.synapse.ml.*` imports of `services/contentunderstanding/*.scala` and `CognitiveServiceBase.scala`.
  - Map each imported package to its `core/` or `cognitive/` source directory and assert `requires_content_understanding([<file in that dir>])`.
  - Allow only an explicit, commented exclusion set, e.g. `fabric` because CU disables the Fabric fallback.
  - Add `core/src/main/scala/com/microsoft/azure/synapse/ml/core/contracts/` plus `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyTestGen.scala` and `TestGen.scala`, each with a positive test case.
  - Name the deliberate exclusions in the README's CU section.

### Issue 3: The trigger rule is applied inconsistently: `aifoundry/` triggers live CU but `openai/` does not, for the same AIDefaults dependency
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py
- **Line(s)**: 52, 66-74 (especially 70), 75-80 (also tools/ci/README.md 160-165)
- **Description**: `services/aifoundry/` (line 70), whose only file is `AIFoundryChatCompletion.scala`, triggers live CU for one reason. `AIDefaults.LegacyKeys` (`AIDefaults.scala:23-29`) maps `"model" -> AIFoundryModel`.
  - The same map uses `OpenAIDeploymentNameKey`, `OpenAIApiTypeKey` and other keys from `services/openai/`, which do not trigger live CU.
  - The CU scope (`AIDefaults.scala:42-43`) uses neither set.
  - `ContentUnderstanding.scala:80-81` makes `transferGlobalParamsToParamMap()` a no-op, so neither key set can affect a CU run.
  - No README category or positive test explains the `aifoundry/` rule.
  - Secondary: `tools/ci/README.md` (line 52) and the `tools/ci/` token rule (75-80) make billable live runs start for edits to unrelated README sections and to `diagnose_content_understanding.py`. CI no longer invokes that offline-only tool.
- **Risk**: Every AI Foundry chat change pays for live CU runs that cannot observe it, while the equivalent OpenAI key change does not. Contributors also cannot tell which rule applies to a new dependency, which makes Issue 2 worse.
- **Suggested Fix**:
  - Either remove `aifoundry/`, or also add `services/openai/OpenAI.scala` and state why.
  - Write the inclusion rule into the README, for example "direct imports of the CU sources and `CognitiveServiceBase`, plus the CU scope of `AIDefaults`".
  - Optionally, stop the diagnostic tool, its test and `tools/ci/README.md` from triggering live runs, or record why they should.

### Issue 4: One `None` value covers three different reasons, so the CU log gives the wrong reason
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py
- **Line(s)**: 122-127, 203-235, 238-240, 251-257 (also tools/ci/tests/test_e2e_impact.py 225-230)
- **Description**: `select_changed_paths` returns `None` in three cases: a non-PR build (206-210), the full-test override (212-216) and a detection failure (229-234). Each case already logs its own reason.
  - `select_outputs` then passes `None` to `requires_content_understanding`, which logs "Unproven changes: CU live tests remain enabled." That is wrong for scheduled or master builds and for `fullTests=true`, where nothing is unproven.
  - `suites_for_changes(None)` logs nothing, so the two policies explain the same decision differently.
  - The `[]` case that shares this message cannot come from `changed_paths`, which raises on an empty diff (183-184).
- **Risk**: Every non-PR build prints a misleading stderr line, which works against the requirement for clear selection explanations and confuses anyone debugging CU selection.
- **Suggested Fix**:
  - For `None`, return `True` without logging, since the caller already logged the reason.
  - Keep the "Unproven" wording for `[]` and for invalid paths.
  - Alternatively, have `select_changed_paths` return the paths together with a reason so both policies log the same way.
  - Add a capsys assertion for the `None` case.

### Issue 5: The preview test enabled in CI can silently turn into a skip
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 24-36 (also tools/ci/tests/test_content_understanding_e2e.py 40 and 63-65, and cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py 116-119)
- **Description**: The preview requirement is only checked where the YAML declares it (`pipeline.yaml:854`, `test_pipeline_yaml.py:196`).
  - The live test is skipped unless the variable equals `"1"`, and the runner returns pytest's exit code without looking for skips.
  - If the variable stops reaching pytest, or its name or value drifts, the step stays green while the preview case quietly stops running.
  - The new runner-test assertion `kwargs.get("env") is None or kwargs["env"][...] == "1"` is always true for the current code, which passes no `env=`, so it checks nothing.
  - This breaks the pattern the same runner uses for credentials. Missing credentials fail fast (`run_content_understanding_e2e.py:10-17`), and the docs (745-746) say they fail "instead of silently skipping the suite".
  - It also conflicts with AGENTS.md's instruction to inspect skipped tests.
- **Risk**: Requirement 3 (enable the preview case) could regress unnoticed, and the published docs (749-751) would then overstate CI coverage.
- **Suggested Fix**:
  - When `CONTENT_UNDERSTANDING_TEST_PREVIEW == "1"`, have the runner read the JUnit report and fail if any test was skipped, or require that `test_preview_docx_layout_preserves_metadata` passed.
  - Replace the always-true assertion with `assert "env" not in kwargs`, documenting that the environment is inherited. Alternatively, pass an explicit environment and assert its preview value.

### Issue 6: The README's CU section lacks the "not yet observed in Azure" caveat the notebook section carries
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 156-173 (compare 150-154; also docs/Explore Algorithms/AI Services/Content Understanding.md 736-740)
- **Description**: The notebook section says a separate representative PR must observe Azure's selective scheduling before the skip path counts as proven (152-154). The CU section states without qualification that "Other valid PR paths skip live CU" (166).
  - The CU wiring is new to this pipeline. Every other `detectTestImpact` consumer reads `dependencies.BuildAndCacheSbt.outputs[...]` in a job condition (`pipeline.yaml` 245, 278, 314, 409, 419).
  - CU instead maps the output into a job variable (765) that step conditions read (808, 840, 850, 860).
  - The candidate's validation is offline only.
- **Risk**: Readers of the README and the published page treat the cost-saving skip as proven. A wiring mistake fails open (the steps run), so the impact is unexpected cost and wrong expectations, not lost coverage.
- **Suggested Fix**: Add one sentence to the CU section, and optionally to the published page, saying the step-level skip is unproven in Azure until an unrelated PR shows the four steps skipped and a CU PR shows them run.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: awaiting driving agent
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: awaiting driving agent
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: awaiting driving agent
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: awaiting driving agent
- **How verified**: pending

### Issue 5
- **Status**: Open
- **What changed**: pending
- **Why**: awaiting driving agent
- **How verified**: pending

### Issue 6
- **Status**: Open
- **What changed**: pending
- **Why**: awaiting driving agent
- **How verified**: pending

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `3326a864e3f95bbd56b6c476ecfa1f97ef6058a4b9f9f43859d29fbfbc77a391`.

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
- **What/why (shared-inputs)**: Added named CU_FILES and CU_PREFIXES for shared Cognitive authentication, core HTTP/params/schema/contracts, Python bootstrap, wrapper/test generation, handler UDF packing, JAR discovery, packaging and PythonTests setup dependencies, plus the Quick Examples import page. Changes directly affecting CU must not skip its live coverage merely because their names lack a CU token.
- **Verification**: Positive dependency-path tests and independent CLI output cases.
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 6
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
