---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 6
timestamp: "2026-12-03T18:17:13Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "225b4f011bd01a68f445c8407fd5fb85810c8949a258962990edf98d6b2c51f8"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-2-review-6-claude-opus-5.5.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Detector source.** Read all of `tools/ci/e2e_impact.py`: the CU rules (lines 36-80), `requires_content_understanding` (122-145), `select_changed_paths` (203-235), and `select_outputs`/`main` (251-266).
  - Changed paths are collected once per run.
  - stdout carries only the `name=value` and `##vso` output lines; explanations go to stderr.
  - `None`, invalid or empty input keeps CU enabled.
- [x] **Pipeline consumer (`pipeline.yaml`).**
  - The three parameters and the `ContentUnderstandingDiagnostic` job are gone. No references remain in `pipeline.yaml` or `templates/`; the only mentions are negative assertions in `test_pipeline_yaml.py` lines 117-121.
  - `CIHelpers` and `BuildAndCacheSbt` have no condition.
  - `PythonTests` maps `runContentUnderstandingLive` (line 765). The snapshot, Key Vault, live and notebook steps (lines 808, 840, 850, 860) use `ne(variables['runContentUnderstandingLive'], 'false')`, so a missing output still runs them.
  - `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` is set at line 854.
  - The `**/python-test-*.xml` publish glob and the `cuNotebookEvidenceReady` gate both tolerate skipped live runs.
- [x] **Preview contract.** `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py` lines 8, 28, 116-118 and 126 use `2026-06-01-preview` and `prebuilt-layout`, gated by `skipUnless(... == "1")`. The GA default `prebuilt-read` is set in `ContentUnderstandingParams.scala` line 135. Both match `Content Understanding.md` lines 728-730.
- [x] **Offline diagnostic dispatch.**
  - In `tools/ci/diagnose_content_understanding.py` lines 70-226, `--configure-defaults` is gone.
  - `main(argv)` handles only `--inspect-models`. That mode sends only GET requests and writes `models.json`; the default mode writes `evidence.json` and deletes its analyzer.
  - Its imports from `run_content_understanding_notebook.py` are standard library only.
  - Tests: `test_diagnose_content_understanding.py` lines 435-470.
- [x] **Runner test.** `run_content_understanding_e2e.py` lines 24-35 never pass `env`. The conditional `env` assertion in `test_content_understanding_e2e.py` lines 63-65 is still a valid guard against a future runner that passes a filtered environment, so I am not reporting it.
- [x] **Selection tests.** `tools/ci/tests/test_e2e_impact.py` lines 156-246 cover the positive list, the `OpenAIDefaults` negatives, uncertain inputs and log assertions. Lines 316-341 cover the CU gate on real merge commits.
- [x] **Docs and website publishing path.**
  - Cross-checked every claim in `tools/ci/README.md` lines 100-190 against the code. The anchor `#content-understanding-live-test-selection` matches the heading.
  - `website/docusaurus.config.js` sets `baseUrl` (line 10) and `trailingSlash: true` (line 17) and has no `onBrokenLinks` override.
  - `website/package.json` line 18 pins Docusaurus 3.10.2.
  - `tools/docgen/docgen/manifest.yaml` lines 2-4 and `channels.py` lines 49-54 copy `docs/` into `website/docs/` unchanged.
  - `.github/workflows/website-deploy.yml` lines 3-16 and 56-61 build the site for PRs and master pushes that touch `docs/**`.
  - A grep of `docs/**/*.md` shows line 740 is the only link that leaves the docs tree.
- [x] **CU dependency audit.**
  - `ContentUnderstanding.scala`: imports at lines 6-25 and the `.setHandler(...)` call at line 428.
  - `HTTPTransformer.scala` lines 12, 29, 32 and `SimpleHTTPTransformer.scala` line 12.
  - `CognitiveServiceBase.scala` lines 7, 9, 14, 545, 716, 728.
  - `AIDefaults.scala` lines 10-12 and 22-44.
  - `AIFoundryChatCompletion.scala` line 16 and `openai/OpenAI.scala` lines 82 and 206.
  - The semantic notebook imports only `ContentUnderstanding`.
- [ ] **Not executed:** no commands, tests, website build or live Azure calls; this is a read-only lens. Issue 1's build impact is inferred from the configuration and Docusaurus defaults. No review or run directories were read.

## Issues

### Issue 1: CU CI docs link points outside the published Docusaurus docs tree
- **Severity**: Medium
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md
- **Line(s)**: 740
- **Description**:
  - The new link `../../../tools/ci/README.md#content-understanding-live-test-selection` works on GitHub but not on the website.
  - Docgen copies `docs/` unchanged into `website/docs/` (`manifest.yaml` lines 2-4; `channels.py` lines 49-54). The link therefore points to `website/tools/ci/README.md`, which doesn't exist and is outside the docs plugin.
  - With `baseUrl: '/SynapseML/'` and `trailingSlash: true`, the rendered link resolves to `/SynapseML/docs/tools/ci/README.md`, which has no route.
  - `website/docusaurus.config.js` keeps Docusaurus 3.10.2's default `onBrokenLinks` (`throw`). `website-deploy.yml` runs `npm run build` for `docs/**` changes on PRs and master pushes.
  - Other docs link to repository files with absolute GitHub URLs, for example `docs/Explore Algorithms/OpenAI/Durable AI results.md` line 16 and `docs/Reference/Docker Setup.md` line 27.
- **Risk**: The website build is expected to fail on the PR and on the master Pages deploy. That would block all docs publishing until fixed. At best, the published page has a 404 link. The candidate's validation evidence includes no website build.
- **Suggested Fix**: Use `https://github.com/microsoft/SynapseML/blob/master/tools/ci/README.md#content-understanding-live-test-selection`. Then validate with docgen plus `npm ci && npm run build` under `website/`.

### Issue 2: `aifoundry/` prefix triggers billable live CU runs without a CU dependency
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py; tools/ci/README.md
- **Line(s)**: e2e_impact.py 70; README.md 160-163
- **Description**:
  - `CU_PREFIXES` includes the whole `services/aifoundry/` package. Its only link to CU is that `AIDefaults.scala` uses `AIFoundryModel` (defined in `AIFoundryChatCompletion.scala` line 16) in `LegacyKeys` (lines 22-28).
  - `LegacyKeys` serves only the `openai` scope. The `content_understanding` scope uses `ScopedKey` (lines 34-44).
  - The same map also uses `OpenAIDeploymentNameKey` and `OpenAIApiTypeKey` from `openai/OpenAI.scala` (lines 82, 206), which does not trigger CU.
  - Neither the CU connector nor the semantic notebook references AI Foundry.
  - The README's list of shared-input categories doesn't mention Foundry.
- **Risk**: Every AI Foundry chat-completion PR runs the JAR snapshot, credential fetch, GA and preview live suite, and semantic notebook. That adds billable requests and job time with no gain in CU coverage, and the inconsistent rule invites drift.
- **Suggested Fix**: Remove the `aifoundry/` prefix and keep the `AIDefaults.*` entries in `CU_FILES`. Add `.../aifoundry/AIFoundryChatCompletion.scala` to `test_unrelated_changes_do_not_enable_cu_live_tests`. If the prefix is intentional, document why in the README and treat `openai/OpenAI.scala` the same way.

### Issue 3: The audit rule for shared inputs is unstated, and some transport inputs at the same depth are excluded
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py; tools/ci/README.md
- **Line(s)**: e2e_impact.py 36-74; README.md 160-163
- **Description**:
  - The README lists categories ("Cognitive authentication, core HTTP/params/schema…") but not the rule that decides inclusion.
  - The code covers CU's direct imports by package, plus `stages/DropColumns.scala` and `stages/Lambda.scala`, which `CognitiveServiceBase.scala` also imports (line 14).
  - It excludes other imports at the same depth:
    - `CognitiveServiceBase.scala` line 7 imports `core.contracts.HasOutputCol`, which is mixed into `CognitiveServicesBaseNoHandler` at line 716.
    - CU installs its row handler with `.setHandler(...)` (`ContentUnderstanding.scala` line 428). That handler is stored and unpacked through `org/apache/spark/injections/UDFUtils.scala` (`HTTPTransformer.scala` lines 12, 29, 32). Only `org/apache/spark/ml/` is covered.
- **Risk**: PRs that change handler UDF packing or the shared column contracts skip live CU before merge. Regressions against the real service then show up only in master or scheduled builds, and maintainers can't predict coverage from the docs.
- **Suggested Fix**: State the boundary in the README, for example: "direct imports of CU and `CognitiveServiceBase`, matched by package; transitive dependencies are validated by non-PR builds". Alternatively, add `core/src/main/scala/org/apache/spark/injections/` and `core/src/main/scala/com/microsoft/azure/synapse/ml/core/contracts/` to `CU_PREFIXES`, with positive test cases.

### Issue 4: CU decision logs mislabel builds that always run and omit the path that forced the run
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py
- **Line(s)**: 124-133 (context: 184, 205-216)
- **Description**:
  - When `paths is None`, the detector logs "Unproven changes: CU live tests remain enabled." This also happens for non-PR builds and `fullTests=true`, right after `select_changed_paths` has logged the real reason ("Non-PR build…" or "Full-test override…"). In two of the three `None` cases the line therefore reads like a detection failure.
  - The `[]` branch can't be reached from `select_changed_paths`, because an empty diff raises "PR diff is empty".
  - The invalid-path message doesn't include `json.dumps(path)`, unlike the match message.
  - No test asserts either message.
- **Risk**: The log points triage the wrong way. An operator asking why CU ran on master or with `fullTests` may chase a detection fault that doesn't exist. In a PR with many paths, the log doesn't name the path that forced the run.
- **Suggested Fix**:
  - For `None`, log "PR path narrowing not in effect: CU live tests remain enabled", or log nothing because the reason is already printed.
  - Include `json.dumps(path)` in the invalid-path message.
  - Add an invalid-path case to `test_cu_decision_logs_its_reason_without_changing_stdout`.

### Issue 5: Newly documented standalone diagnostic gives weak failure signals
- **Severity**: Low
- **File**: tools/ci/diagnose_content_understanding.py; tools/ci/README.md
- **Line(s)**: diagnose 79-80, 153, 178, 190, 208, 211-226; README.md 175-189
- **Description**: The README now presents this script as the local replacement for the removed pipeline diagnostics, but its failure handling is weak:
  - **No input checks in `--inspect-models`:** an unset endpoint makes `Request` (line 178) raise a bare `ValueError: unknown url type: '/contentunderstanding/…'` traceback. A non-JSON error body raises `JSONDecodeError` (line 190). In both cases no `models.json` is written.
  - **Always exits 0:** `inspect_models` returns 0 even when both GET requests return 401 or 404 (line 208). Only the removed `configure_defaults` relied on that, and it checked `httpStatus` itself.
  - **Default mode hides the reason:** it records only `type(error).__name__` (line 153). A missing endpoint or key therefore shows up as just `"diagnosticError": "ValueError"`, even though the messages are fixed strings and the report is already redacted.
  - The `inspect_models` body is unchanged; this diff's `main()` and README make it the documented entry point.
- **Risk**: People running it locally from the README get confusing tracebacks, or a success exit code for failed reads. Scripts can't rely on the exit status.
- **Suggested Fix**:
  - In `main()`, check the endpoint and key once for both modes; print a clear stderr message and exit 2 if either is missing.
  - Make `inspect_models` return 1 when any recorded `httpStatus` is not 200, and record non-JSON bodies instead of raising.
  - Optionally record `f"{type(error).__name__}: {error}"`; the report is already passed through `redact`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending (suggested: docgen, then `npm run build` in `website/`)

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending (suggested: `test_e2e_impact.py` with a new negative case)

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending (suggested: extend the log assertion test)

### Issue 5
- **Status**: Open
- **What changed**: pending
- **Why**: pending driver triage
- **How verified**: pending (suggested: `test_diagnose_content_understanding.py` cases for missing configuration and non-200 inspection)

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `ca0736ae007866c134371a7cf938332e859dd54ff60f9761c95aa9f40ebd87dd`.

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
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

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

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.
