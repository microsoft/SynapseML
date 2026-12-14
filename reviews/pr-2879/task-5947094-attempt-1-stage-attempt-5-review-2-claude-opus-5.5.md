---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 2
timestamp: "2026-12-03T19:41:14Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "46795c98b1b8c1a6096e8cc8d35c190b4a1eaedd9217f960721908c7fa334c17"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-5-review-2-claude-opus-5.5.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Pipeline gating** (`pipeline.yaml` 765, 808, 840, 850, 854, 860, 867):
  - `PythonTests` maps `detectTestImpact.runContentUnderstandingLive` to a job variable. This is needed because step conditions cannot read `dependencies.*`.
  - The JAR snapshot, key fetch, live E2E and notebook steps all use the same `ne(variables['runContentUnderstandingLive'], 'false')` condition. A missing output therefore still runs them, matching the notebook-family `ne(..., 'false')` pattern at 245/278/314/409/419.
  - `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` is set only on the live E2E step.
  - Evidence publishing stays tied to `cuNotebookEvidenceReady`, while "Test Python Code" and coverage remain ungated.
- [x] **Diagnostic removal**:
  - `pipeline.yaml` no longer has the diagnostic job, its three parameters, or the CIHelpers/BuildAndCacheSbt conditions.
  - A scoped search of `docs/`, `tools/`, `templates/`, `.github/` and `cognitive/src` found no leftover references to `configure-defaults`, the removed parameters, `ContentUnderstandingDiagnostic`, `defaults.json` or `deployments.json`. The only matches are intentional negative assertions (`tools/ci/tests/test_pipeline_yaml.py` 115–119; `tools/ci/tests/test_diagnose_content_understanding.py` 448–450).
- [x] **Selector design** (`tools/ci/e2e_impact.py` 128–154, 212–273):
  - `select_changed_paths` detects changes once and feeds both policies through `select_outputs`; `valid_path` is shared.
  - `None`, empty lists and invalid paths keep CU enabled, and every decision is logged to stderr like the notebook family.
  - `select_suites` (256–257) is now a thin wrapper used only by tests. This was reviewed and is acceptable.
- [x] **Audited CU boundary**:
  - CU's direct Scala imports fall inside the audited lists: codegen, core/schema, io/http, logging, param, `services/CognitiveServiceBase.scala`, stages and `org/apache/spark/ml`.
  - `FabricClient` is reached only under `PlatformDetails.runningOnFabric()`. Leaving it out fits keyless Fabric being separate work.
  - `get_python_version.sh` (BuildDocker only), `get_sbt_version.sh` (Publish/BuildDocker) and `environment.dev.yml` (no PythonTests template) are correctly left out, consistent with keeping Docker/dev-environment helpers distinct.
- [x] **Runner** (`tools/ci/run_content_understanding_e2e.py` 14–92):
  - With preview requested, the report goes to a private `TemporaryDirectory` under `target/` and is moved into place with `replace` in `finally`. `PYTEST_ADDOPTS=""` plus `--override-ini=addopts=` apply only in this mode; the non-preview path is unchanged.
  - CodegenPlugin's `testPython` generates no pytest.ini or addopts, so disabling addopts does not change the real run.
  - `environment.yml` pins Python 3.11.8, which supports `str | None`.
- [x] **Tests** (`tools/ci/tests/test_content_understanding_e2e.py` 160–235):
  - The AST contract test ties `PREVIEW_TEST_NAME` to the real suite without importing Spark.
  - The real-subprocess and overlapping-writer tests exercise the runner's actual behavior.
  - The removal-guard test `test_build_has_no_cu_resource_setup_or_diagnostic_only_mode` follows the existing `test_pipeline_has_no_release_branch_replay` precedent.
- [x] **Docs**:
  - The `blob/master/tools/ci/README.md#content-understanding-live-test-selection` link follows the absolute-GitHub-link convention used across `docs/`, and its anchor matches the new README heading.
  - The service connection name now matches `pipeline.yaml` (`SynapseML OSS Build`).
  - The README's standalone diagnostic section matches the code: `inspect_models` only sends GETs and returns 0, and missing configuration or non-JSON responses raise.
- [x] **Branch model**:
  - `.github/skills/synapseml-branches/SKILL.md:18` lists `spark4.0` and `spark4.1` as active ports.
  - `references/branch-spark4-common.md:21` states that Spark 4 uses Scala 2.13.
  - `tools/ci/run_content_understanding_notebook.py` 147/193 match `scala-*` with globs, unlike the E2E runner's hard-coded path. This is the basis for Issue 1.
- [x] **Independence disclosure**: One early, mistakenly unscoped grep from the repo root returned line snippets from files under `reviews/pr-2879/`. I opened none of those files and used none of that content for any finding. All later searches were limited to source, test and documentation paths.
- [x] **No execution**: This review is read-only; I ran no tests, builds or Black. The validation results in the request (302 passed on WSL, 27 on Windows, Black and `git diff --check` clean) are the requester's claims and were not reproduced.
- [ ] **Azure scheduling of the new variable-to-step skip path**: This cannot be observed through read-only inspection. `tools/ci/README.md` already records that it must be observed in Azure on both a CU PR and an unrelated PR.

## Issues

### Issue 1: New subprocess test copies the runner's Scala 2.12 path instead of getting it from the runner
- **Severity**: Low
- **File**: `tools/ci/tests/test_content_understanding_e2e.py`
- **Line(s)**: 185. Related: 92–98 in the same file (existing `scala-2.12` assertion at 95) and `tools/ci/run_content_understanding_e2e.py` 77–79.
- **Description**:
  - `test_verified_preview_executes_the_body_despite_inherited_options` builds its fixture suite at `runner.ROOT / "cognitive/target/scala-2.12/generated/test/python"`. This repeats a Scala-version-specific path that the runner builds inline in `main()` (77–79).
  - No single place defines the generated-tests location; the version literal now appears at three sites (runner line 78 and test lines 95 and 185).
  - The sibling `run_content_understanding_notebook.py` avoids this by matching `scala-*` with globs (147, 193), which is why its tests can use 2.12 fixture paths on any branch.
- **Risk**:
  - Spark 4 ports receive master by merge and use Scala 2.13 (`branch-spark4-common.md:21`). Whether a port already has a 2.13 runner or adapts it during the sync, the runner path must say 2.13.
  - This diff changes runner line 78 (`root` → `ROOT`), so that hunk will show up as a conflict, and whoever merges will resolve it to 2.13. Test line 185 sits in an entirely new function, so it merges cleanly and keeps `scala-2.12`.
  - The fixture then lands where the port's runner does not look. `subprocess.run(..., cwd=<missing dir>)` raises `FileNotFoundError` in both parametrizations, and CIHelpers fails on the sync PR.
  - The failure is loud rather than silent, hence Low. Still, it adds avoidable friction to every port sync, and it invites editing tests instead of keeping version differences explicit, as `AGENTS.md` and the branch skill require.
- **Suggested Fix**: Make the runner the single owner of the layout, for example:
  - add a module constant `GENERATED_TESTS = Path("cognitive", "target", "scala-2.12", "generated", "test", "python")` (or a `generated_tests(root)` helper) and use `ROOT / GENERATED_TESTS` in `main()`;
  - have line 185 use `runner.ROOT / runner.GENERATED_TESTS`;
  - have the line-95 assertion compare `kwargs["cwd"]` against that same value.

  Each branch then has one version literal, and a port merge will conflict on it visibly. Adopting the notebook runner's `scala-*` glob would also work, but it needs defined behavior for zero or several matches, so the constant is the smaller change.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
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
Original generated report SHA-256: `3bba27e9ff3e912824cdb5fae229827ab38331ab3c76ece60567b90e01e0b515`.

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
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.
