---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 6
round: 2
timestamp: "2026-12-03T20:05:49Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "f2bc1c26c65287e2f554a6f58df76fced1b881af9bd485ecc0d3ba85ed2975db"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-6-review-2-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Pipeline wiring (`pipeline.yaml`).**
  - PythonTests (line 762) sets `runContentUnderstandingLive` from `dependencies.BuildAndCacheSbt.outputs['detectTestImpact.runContentUnderstandingLive']` at line 765. A job variable is the correct pattern here, because `dependencies.*` is not available in step conditions.
  - The JAR snapshot (808), key fetch (840), live suite (850) and semantic notebook (860) use the same condition. `ne(…, 'false')` keeps them enabled when the output is missing, which matches the notebook-family fail-open style.
  - The live step sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` at line 854.
  - CIHelpers (119) and BuildAndCacheSbt (135) no longer have conditions.
  - The `**/python-test-*.xml` publish glob (874) does not match the private `target/cu-live-*/pending.xml`.
- [x] **Detector structure (`tools/ci/e2e_impact.py`).**
  - `CU_OUTPUT = "runContentUnderstandingLive"` (line 20) follows the `run<Family>E2E` names in `OUTPUTS` (15-19).
  - Both policies share `valid_path` (91-97).
  - The notebook helpers `suites_for_path` and `required_suites` (100-125) have no side effects. Only the orchestrator `suites_for_changes` (247-253) logs.
  - `requires_content_understanding` (128-154) mixes matching with logging; see Issue 1.
- [x] **Audited CU boundary compared with actual dependencies.**
  - The CU Scala package uses codegen, core/schema, io/http, logging, param, `CognitiveServiceBase.scala`, `stages` DropColumns/Lambda and `org/apache/spark/ml`. All are covered by `CU_FILES` and `CU_PREFIXES` (36-86).
  - `run_content_understanding_notebook.py` (lines 182, 237-238, 399) and the Quickstart notebook import only `synapse.ml.core` and `synapse.ml.services.contentunderstanding`.
  - `fabric/FabricClient` is used only on Fabric, and `core/utils/AsyncUtils` is reached through `io/http/Clients.scala` only when concurrency > 1. These are transitive omissions, which the approved policy allows.
  - `templates/conda.yml` does not call `get_python_version.sh`.
- [x] **Removal is complete.**
  - No references to the three parameters, `ContentUnderstandingDiagnostic`, `--configure-defaults`, `deployments.json` or `defaults.json` remain outside the tests that assert their absence.
  - `diagnose_content_understanding.main` (214-228) chooses between two modes with one `store_true` flag and `parse_args`.
  - I did not flag `test_removed_defaults_configuration_option_is_rejected` (`test_diagnose_content_understanding.py`, 435-454). It keeps a stale `--configure-defaults` from silently falling through to the mutating default mode, for example if the parser were changed to `parse_known_args`.
- [x] **Runner structure (`tools/ci/run_content_understanding_e2e.py`).**
  - Constants are at 10-15, `preview_failure` at 18-40, `run_tests` at 43-72 and `main` at 75-97.
  - The private report lives in a `TemporaryDirectory` under `target/`. The `finally` block moves it to the public path before the directory is cleaned up.
  - `PREVIEW_TEST_NAME` plus the AST contract test make the cross-file test-name dependency explicit.
- [x] **Docs and conventions.**
  - The CI section of `docs/Explore Algorithms/AI Services/Content Understanding.md` (about lines 719-758) matches the pipeline: the `SynapseML OSS Build` connection, the preview variable, the skip rules and the caveat about running pytest directly.
  - The `blob/master` README link follows the existing docs pattern.
  - AGENTS.md, CONTRIBUTING.md and `.github/skills/code-review` have no explicit rule against duplicate test assertions, so Issue 3 is a maintainability finding.
- [x] **Pre-existing or human-approved items I did not raise:**
  - the `scala-2.12` `GENERATED_TESTS` constant;
  - the CU allowlist's opposite polarity to the notebook policy;
  - the preview-only private report;
  - the condition repeated across four steps, which extends the existing repeated `eq(variables['PACKAGE'], 'cognitive')`;
  - `select_suites` (line 256), now called only by tests (`test_e2e_impact.py` 392 and 426). `select_outputs` uses the same helpers, and the CLI contract test at line 586 covers `main`;
  - Python 3.10+ syntax, which ubuntu-22.04 `python3` 3.10 and conda 3.11.8 both support.
- [x] **Read-only inspection.** I used only view, grep and glob. I did not run any command, test, build, Azure request or Spark job. The validation results in the request are the driver's evidence and were not reproduced here. I did not access `reviews/pr-2879` or any sibling artifact.

## Issues

### Issue 1: The CU decision function mixes path matching with logging, unlike the notebook policy in the same module
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py; tools/ci/tests/test_e2e_impact.py
- **Line(s)**: e2e_impact.py 128-154 (match expression at 143-150), compared with 100-125 and 247-253; caller at 260-266. test_e2e_impact.py 311-320.
- **Description**:
  - The notebook policy has three layers:
    - `suites_for_path` classifies one path without side effects.
    - `required_suites` combines the results, also without side effects.
    - `suites_for_changes` is the only function that logs.
  - The new CU policy puts the `CU_FILES`/`CU_PREFIXES`/token match inside `requires_content_understanding`. That one function also handles `None`, empty and invalid input and prints each decision to stderr. There is no side-effect-free way to classify a single path for CU.
  - `test_cu_decision_logs_its_reason_without_changing_stdout` makes the stderr output part of the function's contract.
  - The parameter types also differ: `Iterable[str] | None` here, `list[str] | None` in `suites_for_changes`.
- **Risk**: The two policies in one detector now have different shapes, so the next policy has no clear pattern to follow. The CU match cannot be called from a test or a future re-audit helper without printing to stderr, and the decision tests depend on the log text.
- **Suggested Fix**:
  - Extract a side-effect-free `cu_input(path: str) -> bool` containing the match expression.
  - Turn the current function into `cu_for_changes(paths: list[str] | None) -> bool`, mirroring `suites_for_changes`. It would handle `None`, empty and invalid input and own the stderr messages.
  - Have `select_outputs` call `cu_for_changes`.
  - Test decisions against `cu_input` and keep the log assertions on `cu_for_changes`. Decisions and log text stay the same.

### Issue 2: `run_tests` hardcodes the public report location that only `main` creates
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 43-72 (message at 61-70), 86, 90-96
- **Description**:
  - In preview mode, `run_tests` receives the private `target/cu-live-*/pending.xml` path. After `report.is_file()` checks that private file, the error message names `target/{REPORT_NAME}` instead.
  - That message is only correct because `main`'s `finally` later runs `private_report.replace(report)`. The function depends on what its caller does afterwards.
  - The public location is also written twice: the `target/` literal at line 62 and `ROOT / "target" / REPORT_NAME` at line 86.
- **Risk**:
  - If someone changes the public location or the replace step in `main`, the Azure logissue will name the wrong file.
  - The message is printed before the replace. In the rare case that the replace raises (for example a `PermissionError` on a locked file), the message points to a public report that still holds the previous run's results. That is the stale-report confusion this design is meant to prevent.
- **Suggested Fix**:
  - Define the location once, for example `PUBLIC_REPORT = Path("target") / REPORT_NAME`, and use `ROOT / PUBLIC_REPORT` in `main`.
  - Then either pass a display path into `run_tests`, or have `run_tests` return the verification reason so `main` prints the logissue after the replace.
  - Keep the separate "no JUnit report was produced" message for a missing report.

### Issue 3: The same pipeline-wiring assertions appear in both the selector and pipeline test files
- **Severity**: Low
- **File**: tools/ci/tests/test_e2e_impact.py; tools/ci/tests/test_pipeline_yaml.py
- **Line(s)**: test_e2e_impact.py 672-678 and 686; test_pipeline_yaml.py 124-125, 132-134 and 374
- **Description**: These contracts are each asserted in more than one place:
  - The `runContentUnderstandingLive` job-variable expression appears word for word in both files (test_e2e_impact.py 674-677; test_pipeline_yaml.py 132-134).
  - The check that CIHelpers has no condition appears in both files (test_e2e_impact.py 686; test_pipeline_yaml.py 124-125).
  - The check that BuildAndCacheSbt has no condition appears twice in test_pipeline_yaml.py (124-125 and `test_prewarm_job_present` at 374).

  The diff added or changed all of these lines: the variable is new, and both jobs previously carried the removed diagnostic condition.
- **Risk**: Any future change to CU wiring or job conditions needs two or three matching edits. Neither file clearly owns these contracts, so a partial update can leave one copy stale.
- **Suggested Fix**:
  - Let `test_pipeline_gates_only_audited_families_and_keeps_full_schedule` own the output-to-consumer mapping, since it already audits every consumer of detector outputs. Keep the `pop` and the expression assertion there.
  - Remove lines 132-134 from test_pipeline_yaml.py and keep its step-level gating assertions.
  - Keep the job-condition checks in one test, such as `test_build_has_no_cu_resource_setup_or_diagnostic_only_mode`. Drop the CIHelpers check at test_e2e_impact.py 686 and the BuildAndCacheSbt check at test_pipeline_yaml.py 374.

### Issue 4: The CI README's preview paragraph repeats itself and overstates private-report isolation
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 179-188, 194
- **Description**:
  - Two consecutive sentences start with "When preview is requested" (lines 181 and 183), and the preview contract is split between them.
  - Line 185 says "Each run writes a private report outside Azure's upload glob." The runner only does this when `CONTENT_UNDERSTANDING_TEST_PREVIEW=1`. A non-preview run writes `target/python-test-content-understanding-live.xml` directly (`run_content_understanding_e2e.py:97`), so the public report changes during the run.
  - The new heading at line 194 uses a hyphen (` - `) between the file name and its description. The existing heading at line 3 (`sbt_retry.sh`) uses an em dash (` — `).
- **Risk**: A maintainer may assume local non-preview runs are isolated from the public report and protected from stale results, which they are not. The repeated wording also makes the preview contract harder to scan, and the heading style is inconsistent.
- **Suggested Fix**:
  - Merge the two sentences into one: "When preview is requested (`CONTENT_UNDERSTANDING_TEST_PREVIEW=1`), the runner requires … and ignores inherited `addopts` …".
  - Change "Each run" to "Each preview run".
  - Optionally use an em dash in the new heading to match line 3.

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

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `9aa6e836853eace4c7ee6b125ccb177789ed3f78f7efcc234c0fa27732e5e477`.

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
- **Disposition**: Optional architecture refactor; not required.
- **Rationale**: A side-effect-free per-path CU helper is not needed by any caller or requested behavior. The current bool decision and stderr reason are intentional, independently tested and do not alter stdout. Renaming/extracting the selector would add churn without correcting a current defect.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.

### Finding 3
- **Disposition**: Optional test deduplication; not required.
- **Rationale**: The overlapping assertions protect separate selector-to-pipeline and pipeline configuration contracts. No current assertion is incorrect or causes a behavioral problem; removing a few cheap checks is unrelated cleanup.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
