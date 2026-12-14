---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 6
timestamp: "2026-12-03T18:56:06Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "29ec383e9ba74319725bcfe42adbd637a519524bf8b4e8fe0826917d70799ac4"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-3-review-6-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **How this review was done.** I only read source, tests and docs with view, grep and glob. I ran no commands, builds or tests, and I did not reproduce the driver's validation results (267 Linux tests, Black, `git diff --check`). I did not open, list or search `reviews\pr-2879` or any run directory.
- [x] **Diagnostic job removal in `pipeline.yaml`.**
  - Parameters now start at `fullTests` (lines 53-57).
  - The `ContentUnderstandingDiagnostic` job is gone.
  - `CIHelpers` (119-133) and `BuildAndCacheSbt` (135-155) no longer have diagnostic-only conditions.
  - The detect step (141-149) runs `python3 tools/ci/e2e_impact.py` under `set -euo pipefail`, with its display name updated.
- [x] **CU gating in `pipeline.yaml`.**
  - Line 765 maps `dependencies.BuildAndCacheSbt.outputs['detectTestImpact.runContentUnderstandingLive']` to a job variable.
  - The four CU steps (808, 840, 850, 860) add `ne(variables['runContentUnderstandingLive'], 'false')`. A missing output evaluates to `''`, so the steps still run; the gate fails safe.
  - Line 854 sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` on the live E2E step only.
  - The job condition (768), `Test Python Code`, `PublishTestResults` (871-876, glob `**/python-test-*.xml`), `coverageReport` and the codecov/ADO coverage templates are unchanged.
  - The evidence publish step (867) still depends on `cuNotebookEvidenceReady`, so nothing empty is published when CU is skipped.
- [x] **Detector logic in `tools/ci/e2e_impact.py`.**
  - `requires_content_understanding` (128-154) logs to stderr on every branch.
  - When it returns `None`, the reason is already logged in `select_changed_paths` (212-244).
  - `select_outputs` (260-266) and `main` (269-274) emit the three notebook outputs plus `runContentUnderstandingLive` through `##vso[task.setvariable …;isOutput=true]`.
- [x] **CU allowlist entries.** Every current `CU_FILES` entry (36-64) exists as a file and every `CU_PREFIXES` entry (65-80) exists as a directory, checked by glob. All existing CU-named files match `CU_PATH_TOKENS` under `CU_TOKEN_PREFIXES` (81-86).
- [x] **Standalone diagnostic in `tools/ci/diagnose_content_understanding.py`.**
  - `configure_defaults` is removed and its imports (1-22) are not left orphaned.
  - `main(argv)` (211-224) accepts only `--inspect-models`.
  - `inspect_models` (171-208) sends only GET requests, writes `models.json` and returns 0.
  - `diagnose` cleans up in `finally` and writes `evidence.json` (~150-167).
  - The README section at lines 183-208 matches this behaviour.
- [x] **No leftover references.** I grepped `tools/`, `docs/Explore Algorithms/AI Services`, `pipeline.yaml` and `templates/` for `diagnoseContentUnderstanding`, `inspectContentUnderstanding`, `configureContentUnderstanding`, `configure-defaults`, `deployments.json` and `defaults.json`. The only hits are tests asserting removal: `test_pipeline_yaml.py` 117-121 and `test_diagnose_content_understanding.py` 448-450.
- [x] **Website doc accuracy** (`docs/Explore Algorithms/AI Services/Content Understanding.md`, lines 719-753).
  - The `SynapseML OSS Build` service connection at line 725 matches `pipeline.yaml` line 842.
  - The preview `prebuilt-layout` analyzer on `2026-06-01-preview` matches `test_ContentUnderstandingE2E.py` lines 27-28 and 116-135.
  - The GA default (`prebuilt-read`, `2025-11-01`) matches `ContentUnderstandingParams.scala` line 135 and `ContentUnderstandingProtocol.scala` line 48.
  - The link anchor `#content-understanding-live-test-selection` matches the `tools/ci/README.md` heading at line 156.
- [x] **Test coverage.**
  - `test_pipeline_yaml.py` covers removal of the diagnostic mode (112-126), exact CU conditions, and that the preview variable is `"1"` (129-232, assertion at 196).
  - `test_e2e_impact.py` covers include, exclude, uncertain and logging cases (156-268).
  - `test_content_understanding_e2e.py` covers passing the environment through to pytest (39-68).
  - `test_diagnose_content_understanding.py` covers removed-flag rejection and CLI dispatch (435-474).
- [x] **Performance and runtime.**
  - The detector adds one linear pass over changed paths that stops at the first match.
  - Unrelated PRs now skip the JAR snapshot, the Key Vault fetch and the billable live suite and notebook.
  - The `X | None` annotations need Python 3.10. That is satisfied by the `ubuntu-22.04` system `python3` (`pipeline.yaml` line 109), and the diagnostic already required it (line 28).

## Issues

### Issue 1: The published CU guide contains a temporary "still needs observation" note
- **Severity**: Low
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md (also tools/ci/README.md)
- **Line(s)**: 741-742 (README 178-179)
- **Description**: The new sentence "The new step-level skip path still needs observation in Azure on a CU PR and an unrelated PR; offline helper tests alone do not prove Azure scheduling behavior." is a maintainer to-do with a date-bound meaning, placed in a user-facing website page.
  - This file is converted for the website (`convertNotebooks` / `tools/docgen`, `build.sbt` lines 418-422).
  - The site keeps per-release doc versions (`website/versions.json` lists 21 versions; `website/README.md` line 60 uses `docusaurus docs:version`).
  - Once the skip path is observed, "new" and "still needs observation" become false, and no tracked item removes the sentence. Website readers cannot act on it.
  - Related: "Verified PRs" (line 736) is never defined in this doc. The two-parent merge verification is only explained in `tools/ci/README.md`.
- **Risk**: Published docs go stale, and release snapshots keep the stale text. Users may conclude that CU gating is unreliable.
- **Suggested Fix**:
  - Remove the sentence from the website doc; the linked CI README already covers it.
  - Track the Azure observation in the PR description or task 5947094.
  - In `tools/ci/README.md`, drop "new" or word the sentence so it is easy to delete once observed.
  - Optionally replace "Verified PRs" with "Pull-request builds with a verified merge commit".

### Issue 2: Nothing guards the CU allowlist against drift, and stale entries skip coverage silently
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py; tools/ci/tests/test_e2e_impact.py
- **Line(s)**: e2e_impact.py 36-86 and 128-154; test_e2e_impact.py 12-25 and 156-197
- **Description**: CU selection only runs the live suite when a path matches. Any valid path not covered by `CU_FILES`, `CU_PREFIXES` or the token rules skips live CU.
  - The include test hard-codes the same literals as `CU_FILES`, so it keeps passing after a listed file or package is renamed or moved.
  - Example: rename `CognitiveServiceBase.scala` or move `io/http/`. The rename PR itself still triggers CU because the deleted old path matches. Every later PR that edits the new path then skips live CU silently.
  - `GOVERNANCE_FILES` works the other way round: a stale entry there is harmless, because an unknown path runs everything.
  - No test checks that `CU_FILES` or `CU_PREFIXES` entries exist; grepping `tools/ci/tests` for those names returns nothing.
  - All entries exist today, so this is hardening rather than a current defect.
- **Risk**: Live CU coverage at PR time erodes without anyone noticing. Regressions surface only after merge, in master or scheduled runs, which contradicts the documented "audited boundary".
- **Suggested Fix**: Add one offline test to `test_e2e_impact.py` asserting `(ROOT / p).is_file()` for every `CU_FILES` entry and `(ROOT / p).is_dir()` for every `CU_PREFIXES` entry. Optionally also assert that each `CU_TOKEN_PREFIXES` root contains at least one file matching `CU_PATH_TOKENS`. The test runs in `CIHelpers` and would fail in the rename PR itself.

### Issue 3: CI cannot tell when the newly enabled preview case was skipped
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py; cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py; tools/ci/tests/test_content_understanding_e2e.py
- **Line(s)**: run_content_understanding_e2e.py 24-36; test_ContentUnderstandingE2E.py 116-120; test_content_understanding_e2e.py 39-68
- **Description**: `pipeline.yaml` line 854 sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'`, and both docs now say CI runs the preview case alongside GA. The case is still guarded by `skipUnless(os.environ.get("CONTENT_UNDERSTANDING_TEST_PREVIEW") == "1")`.
  - The runner passes only `--junitxml` and `--tb=short`. It neither logs skip reasons (`-rs`) nor fails when a test is skipped.
  - The offline runner test sets the variable itself and only checks that it reaches pytest. Nothing ties the pipeline's name and value to the gate in the test.
  - If the gate's variable name or accepted value changes, the preview case is reported as skipped (NotExecuted) and the step stays green.
  - The runner already rejects a missing endpoint or key, so the class-level skip cannot fire in CI. No skip is expected there.
- **Risk**: The documented preview coverage can quietly stop running. Regressions in `prebuilt-layout` on `2026-06-01-preview` would then pass CU PRs unnoticed.
- **Suggested Fix**: Add `-rs` to the runner. When `CONTENT_UNDERSTANDING_TEST_PREVIEW == "1"`, parse the JUnit report and return nonzero if anything was skipped. Alternatively, add an offline test asserting that the generated suite's preview gate uses the variable name and value the pipeline sets.

### Issue 4: The standalone diagnostic docs sit under the PR notebook-selection heading
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 99, 156, 183-208
- **Description**: The new `### Standalone CU diagnostics` section describes a manual, local-only tool, but it is nested under `## Conservative PR notebook E2E selection`, after the CU selection subsection.
  - Other scripts in this README get their own top-level heading: `## sbt_retry.sh`, `## get_python_version.sh`, `## patch_internal_typing_support.py`.
  - Someone looking for how to run `diagnose_content_understanding.py` will find no heading that names it.
  - The parent heading suggests the tool is part of PR gating, which is the role this change removed.
- **Risk**: The tool is harder to find, and the CI selection section reads as if diagnostics still take part in pipeline behaviour.
- **Suggested Fix**: Promote it to its own top-level section, for example `## diagnose_content_understanding.py — standalone CU diagnostics`, next to the other per-script sections. The `#content-understanding-live-test-selection` anchor linked from the website doc (line 740) is not affected.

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

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `d665dba546e3a3cad6707bbc9d27fee0a8524e0d33007ec45365e1cb1beddadd`.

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
- **What/why (drift-guards)**: Validate every declared CU file/directory exists, directory-prefix boundaries are explicit, and derive PythonTests setup templates plus the default sbt retry helper from live YAML. Expanded representative behavioral cases across all audited packages and previously omitted explicit inputs. README explicitly requires re-auditing when CU changes direct dependencies. Detect typos, renamed paths and newly introduced setup dependencies without a second independent hard-coded dependency list.
- **Verification**: Focused test_e2e_impact cases passed as part of the 318-test Linux run; the runner layout is independently checked against the branch's build.sbt Scala binary version, and YAML tests bind the actual upload pattern.

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (diagnostics)**: Added main(argv), fully offline rejected-option and remaining-dispatch tests, inspection help and a top-level standalone diagnostic heading with separate read-only and mutating command blocks. Removed-option testing clears live credentials, redirects ROOT to a temporary directory, and blocks network construction. Existing inspection error/exit behavior is explicitly documented. A failure of the negative regression test must never mutate a configured developer resource; both surviving dispatch branches must remain usable.
- **Verification**: Diagnostic tests cover argument rejection, no dispatch/network access and both selected handlers.
