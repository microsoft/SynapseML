---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 6
round: 6
timestamp: "2026-12-03T20:02:29Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "447ce7f4ac75b899f3f4127db825edabe8ef28fc2f65e474de93f1300ffba2e0"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-6-review-6-claude-opus-5.5.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] The live source matches the supplied diff in these files: `tools/ci/run_content_understanding_e2e.py`, `tools/ci/e2e_impact.py`, `tools/ci/diagnose_content_understanding.py`, `tools/ci/README.md`, the four changed test files, `pipeline.yaml` lines 116-152 and 761-878, and `docs/Explore Algorithms/AI Services/Content Understanding.md` lines 719-755.
- [x] The pipeline gate is wired correctly:
  - **Variable:** `PythonTests` defines a job-level `runContentUnderstandingLive` variable at `pipeline.yaml:765`.
  - **Gated steps:** the four CU steps at lines 808, 840, 850 and 860 all use `ne(variables['runContentUnderstandingLive'], 'false')`. If the output is missing, the steps still run.
  - **Preview opt-in:** `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` is set only on the live step (line 854).
  - **Publishing:** the glob `**/python-test-*.xml` (line 874) cannot match `target/cu-live-*/pending.xml`.
  - **Coverage:** the coverage and Codecov steps are not gated.
- [x] The preview contract matches the real suite. `test_preview_docx_layout_preserves_metadata` is the only case in `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py` decorated with `skipUnless(... == "1")`. It runs `prebuilt-layout` on `2026-06-01-preview`. The GA default is `prebuilt-read` (`ContentUnderstandingParams.scala:135`), so the requirement stated in the CU doc is correct.
- [x] Disabling `addopts` has no side effect in CI:
  - No `pytest.ini`, `setup.cfg`, `tox.ini` or `conftest.py` exists under `cognitive/src`, `core/src` or `tools`.
  - `pyproject.toml` contains only `[tool.black]`.
  - `testPython` in `project/CodegenPlugin.scala` (lines 317-336) does not depend on any `addopts` value.
- [x] Skipping live CU does not change coverage content. `init_spark.py` loads the M2 JARs through `spark.jars.packages`, and `sbt publishM2` runs without `coverage`. `--cov` is commented out at `CodegenPlugin.scala:332-333`. The README's "without filtering coverage uploads" claim therefore holds.
- [x] The README's audited-boundary claim is accurate for direct imports. Every direct import in `services/contentunderstanding/*.scala` is covered by `CU_FILES` or `CU_PREFIXES`:
  - the codegen, `core/schema`, `io/http`, `logging` and `param` packages;
  - the `CognitiveServiceBase.scala` traits;
  - `stages.{DropColumns, Lambda}`;
  - `org.apache.spark.ml`.
- [x] Runtime versions support the new syntax. `UBUNTU_VERSION` is `ubuntu-22.04` (system Python 3.10), which supports the `X | None` annotations in `e2e_impact.py`. The conda environment uses `python=3.11.8` for the runner.
- [x] The removal is clean:
  - Nothing in `tools`, `templates`, `.github`, `cognitive/src` or `docs` still references the removed parameters, `--configure-defaults`, `defaults.json` or `deployments.json`.
  - Every import in `diagnose_content_understanding.py` is still used.
  - The README's diagnostic claims match the code: inspection is GET-only and writes `models.json`, and an empty endpoint raises inside `Request`.
- [x] `select_changed_paths` appears only once in `tools/ci/tests/test_e2e_impact.py`, on its import line (line 24).
- [ ] Tests were not executed. This was a read-only review; I relied on the supplied validation evidence (Linux 312 passed, Windows 35 passed, Black, `git diff --check`). I did not read any artifacts under `reviews/pr-2879`.

## Issues

### Issue 1: Unused `select_changed_paths` import in the selector tests
- **Severity**: Low
- **File**: tools/ci/tests/test_e2e_impact.py
- **Line(s)**: 24
- **Description**: The diff adds `select_changed_paths` to the imports from `tools.ci.e2e_impact`, but no test calls it. It is only exercised indirectly through `select_outputs` and `select_suites`.
- **Risk**: The import suggests the function has direct test coverage when it does not. Black does not catch unused imports, so this would land as dead code and fail any later pyflakes or ruff check.
- **Suggested Fix**: Remove the import. Alternatively, if direct coverage is wanted, add one assertion: `None` for non-PR and full-override builds, and the exact path list for a verified merge.

### Issue 2: README says every run uses the preview-only report handling, and repeats the same lead-in
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 181-188
- **Description**:
  - Two consecutive sentences (lines 181 and 183) both begin "When preview is requested".
  - Line 185 says "Each run writes a private report outside Azure's upload glob, checks it when pytest exits zero, and atomically replaces the standard report file". `main()` only does this when `CONTENT_UNDERSTANDING_TEST_PREVIEW=1`.
  - Runs without the opt-in call `run_tests(tests, report, preview_requested=False)`. They write `target/python-test-content-understanding-live.xml` directly, keep inherited options and skip the report check.
  - The upload glob is referred to but never named.
- **Risk**: A maintainer running the entry point locally without preview (the default) would expect report isolation and verification that does not happen. They might treat a directly written report as verified.
- **Suggested Fix**: Merge the two sentences into one passage, for example: "When `CONTENT_UNDERSTANDING_TEST_PREVIEW=1` (always set in CI), the runner ignores inherited `PYTEST_ADDOPTS` and ini `addopts` and writes a private report outside the `**/python-test-*.xml` publish glob. If pytest exits zero, it requires `test_preview_docx_layout_preserves_metadata` to pass. It then atomically replaces the standard report with any report produced. Without the opt-in, the runner writes the standard report directly and returns pytest's exit code unchanged."

### Issue 3: The preview failure message hard-codes the public report path inside `run_tests`
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 60-72, 86-97
- **Description**: In preview mode, `run_tests` receives only the private `pending.xml` path. Its Azure error annotation nevertheless names `target/{REPORT_NAME}`. That path is chosen separately in `main()` (line 87) and only filled later by the `finally` block (lines 95-97). The annotation is printed before the replacement happens.
- **Risk**: The same path is defined in two places. If the public location or the replacement logic changes, or `replace()` fails, the annotation would point to the wrong or a stale file. That is the confusion the per-invocation report was designed to prevent.
- **Suggested Fix**: Pass the public report path, or a display string such as `public.relative_to(ROOT)`, into `run_tests` and build the message from it. Alternatively, return the failure reason to `main()` and emit the annotation after the replacement succeeds.

### Issue 4: Inherited pytest options are discarded without any log line
- **Severity**: Low
- **File**: tools/ci/run_content_understanding_e2e.py
- **Line(s)**: 1, 54-57
- **Description**: For opted-in runs, the runner sets `PYTEST_ADDOPTS=""` and passes `--override-ini=addopts=` but prints nothing about it. The module docstring still only says it runs the generated suite.
- **Risk**: Azure exposes pipeline variables as environment variables. A maintainer who queues a build with `PYTEST_ADDOPTS` (for example `-vv`, `-x` or `--log-cli-level=DEBUG`) to debug the CU step will see it silently ignored in CI, where preview is always on. The ordinary `Test Python Code` step still honors it. This wastes debugging time, and the behavior is discoverable only from the README or the code.
- **Suggested Fix**: When preview is requested and `PYTEST_ADDOPTS` is non-empty (or always), print one stderr line such as "CU preview verification: ignoring inherited PYTEST_ADDOPTS and ini addopts" without echoing the values. Also add one sentence describing the preview contract to the module docstring.

### Issue 5: The CU live-test section sits under the notebook E2E heading and mixes selection with runner verification
- **Severity**: Low
- **File**: tools/ci/README.md
- **Line(s)**: 99, 157-192, 170-171, 194
- **Description**:
  - "### Content Understanding live-test selection" (line 157) is nested under "## Conservative PR notebook E2E selection" (line 99), although its own text says CU follows a separate policy and is not a notebook family.
  - The section also covers preview verification and report replacement, which are not selection.
  - The new heading at line 194 uses " - " while the existing tool headings use " — " (line 3).
  - Lines 170-171 have a leftover mid-sentence line break after "file/package-granular,".
- **Risk**: The README outline implies CU live tests are a sub-policy of notebook E2E selection. A maintainer looking for the preview or report behavior is unlikely to find it under a "selection" heading.
- **Suggested Fix**:
  - Add an H2, "## Content Understanding live tests".
  - Keep "### Content Understanding live-test selection" as a subsection under it, so the anchor linked from the published CU page still resolves.
  - Move the runner and report text into a sibling "### Preview verification" subsection.
  - Use "—" in the diagnostics heading.
  - Rejoin the text split across lines 170-171.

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

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `6cd0d6fafc8f225fc28fab4734aa703be66ce6c150d7151021ce0d68361ee3f4`.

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

### Finding 3
- **Disposition**: Addressed in the final source candidate.
- **What/why (report-publication)**: Keep the old public report until a new per-run pending.xml exists outside Azure's XML upload glob. Atomically replace it only with newly produced output, even on pytest failure. Handle replacement errors neutrally as publication failures, preserving staging data and any nonzero pytest status while failing a zero result. Emit accurate locations and a positive verified-pass line. Unexpected cleanup errors warn without changing results; expected nonempty/missing directories do not warn. No second stat probe follows read errors. Avoid deleting another completed run's evidence or uploading interrupted staging XML while preserving real pytest diagnostics.
- **Verification**: Tests assert public report contents after green and failed runs, retention on missing output, private isolation, forced PermissionError replacement on exit 0/3 with retained data, denied reads/stat probes, and non-matching staging filenames. Real subprocess tests prove cleanup or deliberate retention.

### Finding 4
- **Disposition**: Addressed in the final source candidate.
- **What/why (observability)**: Added CU trigger/skip/invalid-path stderr messages, documented sentinel behavior and updated module/pipeline descriptions. None defers to the already-emitted non-PR/override/detection reason rather than falsely reporting unproven changes. Preview-check failures emit safe Azure logissue errors with distinct missing-report wording and canonical report locations. CI logs must explain billable live-test selection without changing the exact stdout output contract.
- **Verification**: Focused stderr tests and exact CLI stdout tests.
- **What/why (preview-proof)**: For explicit preview opt-in only, use a per-run private JUnit report, clear inherited environment/ini addopts with a safe explanatory log, invoke pytest once, and require a passing preview testcase in a supported JUnit suite after pytest exits zero. Handle absent, unreadable and unsupported-encoding reports without a second metadata probe or reflecting XML content. Export the testcase name and AST-check the real suite. Preserve nonzero results and non-opted-in behavior. The environment flag alone cannot prove the preview test ran rather than skipped.
- **Verification**: Current source: 45 runner tests passed on Windows and Linux. Includes actual unittest pass/fail/skip/body markers, clean output creation, both JUnit roots, named-case discrimination from GA and unrelated skips, encodings, compound errors, exact opt-in, nonzero exits, non-echoing notices and GA preservation. Immediately preceding full Linux result: 318 passed/no skips; unchanged helper files retain that coverage.

### Finding 5
- **Disposition**: Addressed in the final source candidate.
- **What/why (preview-docs)**: Updated the CU service guide with impact selection, CI GA-plus-preview behavior, prebuilt-layout prerequisites, the correct existing service-connection name, and a repository-hosted website-safe link. The E2E mock captures the effective preview environment at invocation time. Maintainer README retains the pending Azure-observation caveat; the website instead defines verified PR behavior without transient implementation status. Published prerequisites and actual selected CI coverage must agree.
- **Verification**: Offline E2E entrypoint tests and source comparison with the live preview case.
