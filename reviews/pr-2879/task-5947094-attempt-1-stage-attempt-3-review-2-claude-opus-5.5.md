---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 2
timestamp: "2026-12-03T18:52:30Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "edf6f4791474015aac7f61ea5a80996e72a311dbc0daae551707a1de24b9259a"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-3-review-2-claude-opus-5.5.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read all of `tools/ci/e2e_impact.py`.
  - The CU rules are on lines 34-86 (`CU_FILES` 36-64, `CU_PREFIXES` 65-80, `CU_TOKEN_PREFIXES` 81, `CU_PATH_TOKENS` 82-86).
  - `valid_path` (line 91) is shared by `suites_for_path` (line 102) and `requires_content_understanding` (lines 128 and 137). The extraction keeps notebook-family behaviour the same.
  - `select_outputs` (line 260) runs change detection once and feeds both policies. `select_changed_paths` (line 212) returns `None` for non-PR builds, the full-tests override and detection errors, and that `None` turns on every output.
- [x] Checked `pipeline.yaml` (lines 1-200, 230-440 and 740-900).
  - The three parameters, the `ContentUnderstandingDiagnostic` job and the diagnostic-only `condition:` bypasses on `CIHelpers`/`BuildAndCacheSbt` are gone.
  - The job variable is on line 765. The four CU steps on lines 808, 840, 850 and 860 share the condition `ne(variables['runContentUnderstandingLive'], 'false')`, so a missing output still runs them, the same way the notebook-family job gates behave.
  - `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` is set only on the live E2E step (line 854). The Codecov and ADO coverage steps stay ungated.
- [x] PythonTests uses exactly four setup templates, on `pipeline.yaml` lines 792-795 (`sbt_cache`, `update_cli`, `conda`, `kv`). They match `CU_FILES` lines 41-44 and test lines 177-180.
  - `templates/java_setup.yml` exists and is used by AIPromptRecovery (asserted at `tools/ci/tests/test_pipeline_yaml.py:1031`), but it is not in `CU_FILES`.
  - `get_python_version.sh` and `get_sbt_version.sh` are used only outside PythonTests, so the negative rows at `tools/ci/tests/test_e2e_impact.py:224-225` are consistent.
- [x] Read all of `tools/ci/diagnose_content_understanding.py`.
  - `main(argv)` on line 211 keeps only `--inspect-models`. Every remaining import is still used.
  - The `list[str] | None` annotation matches the module's existing `str | None` on line 28.
  - A scoped grep of `tools`, `docs`, `templates`, `pipeline.yaml` and `.github` found no leftover references to `--configure-defaults`, `defaults.json`, `deployments.json` or the removed parameters, apart from tests that check they are gone or rejected.
- [x] The live runners' inputs are all covered by the allowlist.
  - `tools/ci/run_content_understanding_notebook.py` imports only the standard library, `synapse.ml.core` (covered by the prefix) and `synapse.ml.services.contentunderstanding` (covered by the name token).
  - Its notebook, `docs/Explore Algorithms/AI Services/Quickstart - Azure Content Understanding in Spark.ipynb` (lines 25-30), is also covered by the name token. `run_content_understanding_e2e.py` targets the token-covered `test_ContentUnderstandingE2E.py`.
- [x] Checked CU's Scala imports against `CU_FILES`/`CU_PREFIXES`. The shared traits are all in `CognitiveServiceBase.scala`.
  - `AIDefaults.scala` has a CU-specific scope (lines 176-177, 190, 275), which justifies including unified `AIDefaults`.
  - Core `fabric/FabricClient` is outside the set. It is only reached on Fabric, and keyless Fabric is explicitly out of scope.
- [x] Read the test files.
  - `tools/ci/tests/test_e2e_impact.py`: positive and negative CU rows, the selection driven by verified merges (lines 341-361), the failure modes asserting both selectors (lines 363-470), the exact CLI output contract (lines 472-565), the job walk that pops only `PythonTests.variables[CU_OUTPUT]` (lines 566-650), and the coverage-upload preservation test (lines 651-684).
  - `tools/ci/tests/test_pipeline_yaml.py`: the removed-mode and CU-wiring tests, and the prewarm and Databricks gating tests (lines 368-420).
- [x] Read the CU doc (`docs/Explore Algorithms/AI Services/Content Understanding.md`, lines 690-800) and the new CI README sections (`tools/ci/README.md` lines 156-181 and 183 onward).
  - Confirmed that `website/versions.json` and the Docusaurus version dropdown snapshot docs at release.
  - The service-connection rename to `SynapseML OSS Build` now matches the pipeline.
- [x] Checked repository conventions in `AGENTS.md`, `.github/skills/code-review/SKILL.md` and `.github/skills/synapseml-branches/references/branch-spark4-common.md`. No GitHub workflow uses the changed selector, outputs or diagnostic CLI; a scoped grep of `.github/workflows` found nothing.
- [x] Considered these points and did not flag them, because they are approved, documented, pre-existing or acceptable:
  - Unknown valid paths skip CU: the inverted allowlist.
  - Rules are file/package-granular, not a transitive dependency graph.
  - Edits to the CI README or docs trigger CU.
  - The CU gate sits on steps, while notebook families gate whole jobs. This is required because CU lives inside the cognitive matrix lane.
  - The four step conditions are duplicated, but tests guard them.
  - `select_suites` survives as a thin wrapper used only by tests.
  - The diagnostic module stays under `tools/ci`, as the requirements say to preserve it.
  - The documented HTTP/exit-status behaviour of the standalone diagnostic.
- [x] Disclosure: early on, one grep with a too-broad scope returned matching lines from files under `reviews/pr-2879` and `reviews/pr-2736`. I did not open, read further or use those files. Every later search was limited to source, test and doc paths, and all findings below come from my own inspection of the source.
- [ ] Tests not executed: this review was read-only by mandate. Validation relies on the supplied evidence (267 Linux/WSL tests passed, Black 22.3.0, `git diff --check`). There is no Azure scheduling evidence.

## Issues

### Issue 1: CU allowlist copies the PythonTests setup inputs by hand, and nothing checks it stays in sync
- **Severity**: Low
- **File**: tools/ci/e2e_impact.py; tools/ci/tests/test_e2e_impact.py; tools/ci/README.md
- **Line(s)**: e2e_impact.py 41-44 and 48; test_e2e_impact.py 177-180; README.md 163; pipeline.yaml 792-795
- **Description**: The README (line 163) says the CU trigger set includes "the Python job's setup templates". Three hand-written copies enforce that claim:
  - the `CU_FILES` entries for the four templates and `tools/ci/sbt_retry.sh` (the default `retryScriptPath` of `sbt_cache.yml`);
  - a matching hand-written list in the test (lines 177-180);
  - `pipeline.yaml` itself.

  No test derives the list from the steps before the last CU-gated step in `PythonTests`. The same test file already uses the stronger pattern elsewhere: it walks `pipeline.yaml` jobs and conditions (lines 566-650) and derives the `codecov.yml` consumers from the pipeline (lines 651-684). The CU template mirror departs from that pattern.
- **Risk**: The risk is maintenance drift, not current behaviour. Today the four templates match exactly. Suppose PythonTests later adopts another setup input, such as `templates/java_setup.yml`, which already exists and AIPromptRecovery uses. The PR that adds it runs live CU, because `pipeline.yaml` is in `CU_FILES`. Later PRs that edit only that template are then treated as unrelated valid paths and skip live CU. A break in the CU steps' setup would surface only after merge, in the master or scheduled builds, and the README's claim would quietly become false.
- **Suggested Fix**: Add a structural test in `tools/ci/tests/test_e2e_impact.py` that:
  1. loads `pipeline.yaml`;
  2. takes the `PythonTests` steps up to the last step whose condition references `runContentUnderstandingLive`;
  3. collects every `template:` path, the `retryScriptPath` default declared in `templates/sbt_cache.yml`, and every `tools/ci/` script named in those steps' `bash`/`inlineScript`;
  4. asserts `requires_content_understanding([path])` for each.

  Then replace the hand-written template rows (lines 177-180) with the derived set. Derive at test time rather than at detector run time, so the detector stays standard-library only on the agent's default `python3`.

### Issue 2: Temporary validation-status caveat is copied into the published, versioned CU user doc
- **Severity**: Low
- **File**: docs/Explore Algorithms/AI Services/Content Understanding.md
- **Line(s)**: 741-742 (duplicates tools/ci/README.md 178-179)
- **Description**: The sentence "The new step-level skip path still needs observation in Azure on a CU PR and an unrelated PR; offline helper tests alone do not prove Azure scheduling behavior." describes where this change's validation stands, not how the product behaves. It appears right after the link on line 740 to the README section, which is the source of truth and already carries the same caveat (README lines 178-179). That README follows its own precedent for the notebook skip path (lines 153-154). Line 747 already has older change-relative wording ("this change does not alter that policy"). That line is not part of this finding, but the new sentence adds another instance of the pattern.
- **Risk**: Docs are snapshotted into versioned website releases, so a release cut before the Azure observation preserves the outdated caveat permanently. Once the skip path is observed, two documents must be updated together, and the two statements are already worded differently ("step-level" vs "variable-to-step"), which invites drift.
- **Suggested Fix**: Delete lines 741-742 from the CU doc and keep the link on line 740. Keep the caveat only in `tools/ci/README.md`, which is maintainer-facing and not versioned, so it can be removed in one place once Azure scheduling is observed on both a CU PR and an unrelated PR.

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

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `9920bcceb2b088505dcc683010ba0c6ef2f71126184a36f8253c087126bee245`.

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
- **What/why (drift-guards)**: Validate every declared CU file/directory exists, directory-prefix boundaries are explicit, and derive PythonTests setup templates plus the default sbt retry helper from live YAML. Expanded representative behavioral cases across all audited packages and previously omitted explicit inputs. README explicitly requires re-auditing when CU changes direct dependencies. Detect typos, renamed paths and newly introduced setup dependencies without a second independent hard-coded dependency list.
- **Verification**: Focused test_e2e_impact cases passed as part of the 318-test Linux run; the runner layout is independently checked against the branch's build.sbt Scala binary version, and YAML tests bind the actual upload pattern.

### Finding 2
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
