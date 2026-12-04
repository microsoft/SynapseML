---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 2
timestamp: "2026-12-03T21:00:44Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "7ea27ffb90469bf849fd27e0784f91d4174658f57584f26a2491b92523e93534"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2879\task-5947094-attempt-1-stage-attempt-8-review-2-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] I read all of `tools/ci/run_content_understanding_e2e.py` (lines 1-139) and confirmed it matches the candidate diff. I traced each preview-mode outcome against the stated requirements, and every one matches:
  - It creates a private staging directory with `mkdtemp` under `target/` and writes `pending.xml` there (89-92).
  - It checks the report only when pytest exits zero (95).
  - It replaces the public report atomically with `Path.replace` (97).
  - When no report was produced, it fails without probing the file a second time (98-104).
  - When replacement fails, it keeps the staging data and pytest's nonzero code, and adds the preview-check reason separately (105-111).
  - When the check fails, it logs the reason and the canonical report location (112-117).
  - On success, it logs the test name and report location (118-123).
  - Cleanup warns only for unexpected errors; ENOTEMPTY, EEXIST and ENOENT are ignored (125-134).
  - The GA-only path is unchanged (135).
- [x] In `tools/ci/tests/test_content_understanding_e2e.py` I counted 45 test cases after parametrization (3+12+13+1+1+6+2+1+3+1+2), which matches the claimed count. I did not run them. They cover:
  - result propagation in GA and preview modes, with inherited options kept out of the output (60-128);
  - 13 failing report shapes: missing, invalid XML, unknown encoding, not JUnit, case not found, and skipped/failure/error (131-207);
  - an AST check against the real suite (210-232) and a layout check derived from `build.sbt` (235-249);
  - real pytest runs with pass, fail and skip outcomes under inherited `--setup-only` and `--setup-plan`, set through both `PYTEST_ADDOPTS` and `pytest.ini` (252-281);
  - overlapping-run isolation, replacement failure, unreadable report and the cleanup warning (306-397).
- [x] The AST check matches the real suite. In `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py`, line 117 is the only exact `"CONTENT_UNDERSTANDING_TEST_PREVIEW"` string inside `TestContentUnderstandingE2E` (line 31). It sits on the `skipUnless` decorator of `test_preview_docx_layout_preserves_metadata` (line 120). Line 8 is the module docstring and line 118 is a different string. Because the class skips in `setUpClass` when credentials are missing (line 38), that case also shows up as a preview skip and fails the run.
- [x] The runner follows existing `tools/ci` patterns:
  - `log_issue` (72-73) writes `##vso[task.logissue]` to stderr using exception type names, like `tools/ci/e2e_impact.py` lines 238-242. A search for `logissue` and `##vso` found no shared helper it should have reused.
  - Only fixed strings, type names and relative paths reach the logging commands; no report XML or environment values do.
  - The `str | None` annotation matches `e2e_impact.py` line 246, and `ROOT = Path(__file__).resolve().parents[2]` matches the sibling runner.
- [x] The hardcoded Scala version is handled. `GENERATED_TESTS` uses `scala-2.12` (16-18), while the sibling `run_content_understanding_notebook.py` uses `scala-*` globs (147, 193). The new layout test reads `ThisBuild / scalaVersion` from `build.sbt`, so a merge into a Scala 2.13 port fails CIHelpers visibly instead of pointing at a missing directory. That follows the AGENTS.md rule that ports keep only version-driven differences. Switching to a glob would be an optional consistency cleanup, not a fix for a current problem.
- [x] Report publication is isolated. The staging file `target/cu-live-*/pending.xml` is outside the `**/python-test-*.xml` glob that `PublishTestResults@2` uploads, and the propagation test asserts `not report.match("**/python-test-*.xml")`. The published report keeps its documented `python-test-content-understanding-live.xml` name. In `pipeline.yaml`, the live step sets `CONTENT_UNDERSTANDING_TEST_PREVIEW: '1'` and is gated by `ne(variables['runContentUnderstandingLive'], 'false')`, so a missing variable still runs it.
- [x] Pytest option handling works and only affects preview runs:
  - pytest ignores an empty `PYTEST_ADDOPTS` (line 66), and `getini` honors `--override-ini=addopts=` (line 67).
  - The repository has no pytest ini or addopts configuration: `pyproject.toml` contains only `[tool.black]`, and there is no `.flake8`, `setup.cfg`, `tox.ini` or ruff/pylint config. Clearing addopts therefore drops nothing in CI.
  - The notice (62-65) does not echo the option values, and GA runs keep `env=None`.
  - Line 63 is 90 characters, but Black cannot split string literals, so the Black check is unaffected.
- [x] The documentation matches the code:
  - `tools/ci/README.md` gives notebook selection (99), CU selection (159), preview verification (186) and standalone diagnostics (201) their own sections.
  - Every sentence in "Preview verification" (188-199) matches the runner.
  - Lines 181-182 say that Azure scheduling still has to be observed after publication.
  - The CI paragraph in `docs/Explore Algorithms/AI Services/Content Understanding.md` (719-758) describes the runner correctly, says direct pytest does not perform the report check, and links to `#content-understanding-live-test-selection`, which resolves to README line 159. The `SynapseML OSS Build` connection name matches `pipeline.yaml`.
- [x] Considered but not counted, because each is an optional refactor, an intentional design choice or predates this diff:
  - The `--junitxml=` path extraction is copied inline about eight times in the tests, along with similar fake `run_tests` side effects; a shared helper is optional.
  - `kwargs["env"] is None` and `"timeout" not in kwargs` pin the exact GA call more tightly than needed.
  - The preview branch of `main()` (89-134) could be moved into its own function.
  - When the preview case is skipped, the Tests tab shows it as skipped while the step fails through logissue; the requirements intend this.
  - Matching test cases by name only is conservative, because every case with that name must pass.
  - The unreadable-report test only catches a second probe made through `Path.stat`.
  - The heading at README line 201 uses " - " where line 3 uses an em dash.
  - The CU tools scripts have no license headers, but that predates this diff.
- [x] Scope and constraints: I did not list, search or read `reviews/pr-2879` or any review or run directory, and I ran no commands, builds or tests. I relied on the supplied results for the 45 runner tests, Black 22.3.0 and `git diff --check` without re-running them. Selector, pipeline and diagnostic code is unchanged since the previous candidate, so I only confirmed it matches the diff instead of auditing it again.

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Only machine-local path prefixes
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `41eb86131513161844787432f0e7c8bbfcd14922d5a70d596f60b2a6366c6b37`.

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

- Original result: CLEAN.
