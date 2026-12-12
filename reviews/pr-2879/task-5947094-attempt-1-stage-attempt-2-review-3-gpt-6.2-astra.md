---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-03T18:12:03Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "d47daf24de48a7b66399e009903b8ddb8ce240eea3e356ccfc6d7ec8fe7dbfb2"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-2-review-3-gpt-6.2-astra.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `select_changed_paths`, `select_outputs`, and `main` in `tools\ci\e2e_impact.py`. Missing merge evidence and full-test overrides retain all four outputs. The CLI contract test covers both CU-on/notebooks-off and CU-off/notebooks-on decisions.
- [x] Inspected the producer and matrix consumer in `pipeline.yaml`. Only the cognitive JAR snapshot, CU credential fetch, live suite, and semantic notebook check the CU output. Ordinary Python tests and coverage do not. The live runner inherits the literal preview value `"1"` checked by `test_preview_docx_layout_preserves_metadata`.
- [x] Confirmed that `tools\ci\diagnose_content_understanding.py` parses arguments before dispatch, and that the pipeline no longer contains the diagnostic job, parameters, or bypass. The removed-option test clears credentials, redirects output to a temporary root, and stubs both handlers and the network opener.
- [ ] Live Azure expression evaluation and Spark/service behavior are not established by the supplied offline evidence.

## Issues

### Issue 1: Changes to the generated live suite or its request handler can skip CU
- **Severity**: Medium
- **File**: `tools\ci\e2e_impact.py`
- **Line(s)**: 36-74, 135-145
- **Description**: Three actual inputs fall outside the named rules. `project\CodegenPlugin.scala:147,319` invokes `PyTestGen.scala`, whose lines 57-65 populate the generated directory from which the CU runner selects its test file. `PyCodegen.scala:110` uses `JarLoadingUtils.scala` to discover the wrapper classes. At runtime, `ContentUnderstanding.scala:428` installs its row handler through `HTTPTransformer.scala:29-32`, which uses `org\apache\spark\injections\UDFUtils.scala`. A verified PR changing only any one of these files emits `runContentUnderstandingLive=false`.
- **Risk**: A generator change can omit the CU test file while ordinary pytest still discovers other tests. The one invocation that explicitly requires that file is then skipped. Likewise, a change to the shared handler adapter skips both live consumers.
- **Suggested Fix**: Add exact-file rules for `PyTestGen.scala`, `JarLoadingUtils.scala`, and `UDFUtils.scala`. Cover each as a single-path verified PR in the emitted-output test rather than enabling all of `core`.

### Issue 2: Inputs used only outside the CU job trigger billable tests
- **Severity**: Medium
- **File**: `tools\ci\e2e_impact.py`
- **Line(s)**: 41, 50-51
- **Description**: `get_python_version.sh` is called by `BuildDocker`; `get_sbt_version.sh` is called by `Publish`, `BuildDocker`, and `Release` (`pipeline.yaml:191,570-571,658`). None feeds the CU job, which depends only on `BuildAndCacheSbt` and packages its artifacts locally. The selector also includes `environment.dev.yml`, whereas both `templates\conda.yml:34` and `project\CondaPlugin.scala:34` create the environment from `environment.yml`.
- **Risk**: A Docker version-parser fix or dev-environment-only edit fetches the shared credential and runs GA, preview, and semantic analysis despite leaving their inputs unchanged. It can also fail an unrelated PR on service availability.
- **Suggested Fix**: Remove these three entries from `CU_FILES` and add negative selection cases. Keep `build.sbt`, `environment.yml`, and the bootstrap scripts actually used by the job selected.

### Issue 3: The CI selection link has no published-site target
- **Severity**: Low
- **File**: `docs\Explore Algorithms\AI Services\Content Understanding.md`
- **Line(s)**: 740
- **Description**: The relative link to `tools\ci\README.md` works in the repository. The website channel copies only `docs` into `website\docs` (`tools\docgen\docgen\manifest.yaml:2-4`) and copies Markdown without rewriting this link. The CI README is not published at the relative destination.
- **Risk**: Readers of the published CU guide cannot follow the link to determine why a live test ran or skipped.
- **Suggested Fix**: Link to the GitHub blob URL for the CI README and its `#content-understanding-live-test-selection` anchor.

### Issue 4: The CI guide names the wrong service connection
- **Severity**: Low
- **File**: `docs\Explore Algorithms\AI Services\Content Understanding.md`
- **Line(s)**: 725
- **Description**: The updated CI section retains a pre-existing mismatch: it names `SynapseML Build`, but the CU credential task specifies `SynapseML OSS Build` at `pipeline.yaml:842`.
- **Risk**: An administrator troubleshooting a vault denial can check or grant access to the wrong identity without restoring the live job.
- **Suggested Fix**: Use the exact service connection name from the task. No permission change is needed.

### Issue 5: Copying the read-only inspection example also requests analyzer creation
- **Severity**: Low
- **File**: `tools\ci\README.md`
- **Line(s)**: 177-188
- **Description**: A single “then run” block contains both `--inspect-models` and the no-argument invocation. Copying that block runs both commands; only the text after it explains that the second creates and deletes an analyzer.
- **Risk**: An operator intending only to inspect a shared resource can issue unintended writes. Interruption before cleanup can leave the temporary analyzer behind.
- **Suggested Fix**: Present the GET-only command in its own block. Introduce the separate create/delete command with its side effects and authorization requirement before the command.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Exact-file rules would cover the demonstrated dependencies without widening the entire core module.
- **How verified**: Traced the generator and handler call sites against the current selector; no fix verified.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: The listed files do not supply the live job’s artifacts or environment.
- **How verified**: Compared pipeline callers and Conda setup with `CU_FILES`; no fix verified.

### Issue 3
- **Status**: Open
- **What changed**: Pending.
- **Why**: The destination needs to resolve from the published guide as well as the checkout.
- **How verified**: Compared the relative link with the website channel’s input and output roots.

### Issue 4
- **Status**: Open
- **What changed**: Pending.
- **Why**: Operational guidance should identify the principal used by the credential task.
- **How verified**: Compared the guide with the task’s `azureSubscription` setting.

### Issue 5
- **Status**: Open
- **What changed**: Pending.
- **Why**: Read-only inspection should be independently copyable.
- **How verified**: Compared both documented invocations with `main` dispatch and the default handler’s PUT and cleanup paths.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `c390b79ed3e9fb7ed26d170a0479572313596ba8d814d2de9341cdd56aa6b052`.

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
- **What/why (scope-policy)**: Replaced the broad aidefaults substring with exact unified AIDefaults paths. Removed unrelated AI Foundry, Docker-version helper and dev-environment triggers. Kept CU tokens scoped to cognitive/docs/tools CI and documented file/package granularity, the audited boundary and transitive/master coverage. Avoid unrelated OpenAI compatibility runs while preserving the explicit CU-impact-only requirement. Notebook-family unknown-path fail-open policy is intentionally distinct.
- **Verification**: Four OpenAIDefaults negative cases, unrelated CI/review-path cases and mixed malformed-path coverage.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.
