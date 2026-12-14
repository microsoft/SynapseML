---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-03T18:09:11Z"
outcome: "issues_found"
reviewer_model: "gpt-6.2-astra"
input_sha256: "b4c934f56c1bc09fd73cb5f0f07bf46bec052baf62812bf569a102b8427d820a"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gpt-6.2-astra
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-2-review-4-gpt-6.2-astra.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `select_changed_paths` through `select_outputs` and `main` in `tools\ci\e2e_impact.py`. Non-PR builds, uncertain detection, and the full-test override retain all four outputs. The three notebook decisions remain independent of the CU decision.
- [x] Checked `pipeline.yaml:763-860`: only the cognitive JAR snapshot, dedicated credential fetch, live suite, and semantic notebook consume the CU output. A missing output is not an explicit `'false'`. The ordinary Python task and coverage publication remain ungated by CU. This is a source trace, not live Azure expression validation.
- [x] Matched `pipeline.yaml:854` to the exact `"1"` guard in `test_ContentUnderstandingE2E.py:116-124`. The runner currently inherits the flag, and the preview case selects `prebuilt-layout`.
- [x] Verified that `diagnose_content_understanding.py:211-229` parses arguments before dispatching either diagnostic. The removed-option test clears credentials, redirects the output root, and checks that neither handler nor the network opener was called. The supplied pipeline diff removes the diagnostic job, its three parameters, and the build bypass.

## Issues

### Issue 1: Changes to the generated live suite or its runtime dependencies can skip CU validation
- **Severity**: Medium
- **File**: `tools\ci\e2e_impact.py`
- **Line(s)**: 36-74, 134-145
- **Description**: A verified PR changing only `core\src\test\scala\com\microsoft\azure\synapse\ml\codegen\PyTestGen.scala` emits `runContentUnderstandingLive=false`. Yet `CodegenPlugin.scala:319` invokes that generator, and `PyTestGen.scala:62` copies the suite and fixtures into the exact tree consumed by `run_content_understanding_e2e.py:20-29`. The rules also miss `JarLoadingUtils.scala`, which discovers the wrappers in `PyCodegen.scala:110`, and `org\apache\spark\injections\UDFUtils.scala`, which wraps the HTTP handler installed by `ContentUnderstanding.scala:428`. The configured Spark prefix covers `ml`, not `injections`.
- **Risk**: A generator change can silently omit the live test from ordinary pytest discovery while the gate skips the explicit invocation that would detect its absence. A handler change likewise skips both live consumers despite changing their execution path.
- **Suggested Fix**: Add exact CU input rules for these files and exercise each as the sole changed path through `select_outputs`. Keep unrelated core files and the existing notebook-family rules unchanged.

### Issue 2: The CI selection link has no target on the published documentation site
- **Severity**: Low
- **File**: `docs\Explore Algorithms\AI Services\Content Understanding.md`
- **Line(s)**: 736-740
- **Description**: The relative link reaches `tools\ci\README.md` in the repository, but `tools\docgen\docgen\manifest.yaml:2-4` projects only `docs` into `website\docs`. `WebsiteChannel` copies this Markdown without rewriting the link or publishing its target.
- **Risk**: Readers of the published CU guide cannot reach the selection rules, and site link checking can reject the link.
- **Suggested Fix**: Link to the [repository-hosted selection rules](https://github.com/microsoft/SynapseML/blob/master/tools/ci/README.md#content-understanding-live-test-selection) rather than using a repository-relative path.

### Issue 3: The preview propagation assertion does not inspect the environment the runner actually uses
- **Severity**: Low
- **File**: `tools\ci\tests\test_content_understanding_e2e.py`
- **Line(s)**: 60-65
- **Description**: The current runner omits the `env` argument, so `kwargs.get("env") is None` satisfies the assertion without observing the inherited flag. If the runner cleared or changed `CONTENT_UNDERSTANDING_TEST_PREVIEW` before spawning pytest, this test would still pass.
- **Risk**: The preview case could silently become a successful unittest skip without the offline contract test detecting it.
- **Suggested Fix**: Have the subprocess mock capture the flag at invocation time from the explicit child environment, or from `os.environ` when the child inherits it. Assert that the captured value is `"1"`.

### Issue 4: The revised CI instructions name the wrong service connection
- **Severity**: Low
- **File**: `docs\Explore Algorithms\AI Services\Content Understanding.md`
- **Line(s)**: 721-725
- **Description**: The revised paragraph retains the pre-existing name `SynapseML Build`. The actual CU credential task at `pipeline.yaml:838-844` specifies `SynapseML OSS Build`.
- **Risk**: An administrator following the guide can check or grant vault access for the wrong identity when troubleshooting live validation.
- **Suggested Fix**: Change the documented name to `SynapseML OSS Build`; no pipeline or permission change is needed.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Confirmed generator, wrapper-discovery, and handler inputs fall outside the CU rules.
- **How verified**: Compared producer and runtime call sites with `CU_FILES`, `CU_PREFIXES`, and `CU_TOKEN_PREFIXES`.

### Issue 2
- **Status**: Open
- **What changed**: Pending.
- **Why**: The target exists in the checkout but not in the published docs tree.
- **How verified**: Compared the link with the website channel manifest and copy logic.

### Issue 3
- **Status**: Open
- **What changed**: Pending.
- **Why**: The assertion short-circuits on the runner’s normal invocation.
- **How verified**: Compared the mock assertion with the `subprocess.run` call and the preview skip guard.

### Issue 4
- **Status**: Open
- **What changed**: Pending.
- **Why**: The documented connection differs from the one configured for CU.
- **How verified**: Compared the published instructions with the CU Key Vault task’s `azureSubscription` value.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `07f9aefd3da18e7d108e19d9c04058f4509435d0ac90ab6e736e625dac4c4c27`.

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
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
