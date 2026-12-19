---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 6
timestamp: "2026-12-17T09:54:24Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "0959cb9f5609dc9a27deb0029cd23ca1e1ce72738aae434d4a53cfe8fcd4ceab"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-6-gemini-4-neon-ship-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `pipeline.yaml` (`FabricE2E` and `InternalCompat`), `project/ReleaseVersion.scala`, `project/CondaPlugin.scala`, `project/CodegenPlugin.scala`, and `build.sbt` for build performance, snapshot isolation, and CI log observability; confirmed `CondaPlugin.createCondaEnvTask` reuses the pre-created minimal `synapseml` environment during `packageSynapseML` without invoking `environment.yml`.
- [x] Inspected `tools/docgen/docgen/website_markdown.py` and `tools/docgen/docgen/channels.py` for regex performance and naming clarity; confirmed linear-time patterns without nested ambiguous quantifiers and scoped HTML style stripping.
- [x] Inspected `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/` guides, `docs/Explore Algorithms/` and `docs/Quick Examples/` updates, `docs/Use with MLFlow/Overview.md`, `start`, and `tools/docker/` files; confirmed consistent `1.2.1` coordinates, Spark 4.0 and 4.1 matrices, working relative links, and zero residual `1.2.0`, `1.1.3`, `1.0.15`, or `1.0.13` pins in the inspected documentation and website source paths.
- [x] Inspected `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/src/css/custom.css`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/test_release_version.py`, and representative Part 1/3 pages under `website/versioned_docs/version-1.2.1/`.

## Issues

### Issue 1: Missing failure diagnostics in InternalCompat Python candidate verification
- **Severity**: Low
- **File**: `pipeline.yaml`
- **Line(s)**: 2055-2056
- **Description**: The `check_oss_python` function rejects a stale or shadowed SynapseML installation with a message that prints only the expected version. The error omits the installed distribution version, the imported `Utils.__file__` path, and which predicate failed (version mismatch or file content mismatch). The success log on line 2057 prints `Utils.__file__`, but the failure path hides it.
- **Risk**: When `InternalCompat` fails before fixture creation or after `sbt testPythonAIFuncCommon`, CI logs hide what version of `synapseml` Python loaded and where `Utils.py` came from. Maintainers cannot distinguish package metadata drift from `sys.path` shadowing without reproducing the failure.
- **Suggested Fix**: Assign `installed = Version(version("synapseml"))` and `imported = Path(Utils.__file__)`. Check version equality and byte equality separately or record the mismatch reason. Include `expected`, `installed`, `imported`, and the failing condition in the `SystemExit` message.

### Issue 2: Missing matched wheel paths in InternalCompat wheel-count error
- **Severity**: Low
- **File**: `pipeline.yaml`
- **Line(s)**: 1893-1897
- **Description**: The wheel verification guard in `Install OSS wheel for Internal Python` prints only the count of matched files when the glob does not return exactly one wheel. It omits the matched file paths in `wheels`.
- **Risk**: When duplicate or stale wheels exist under `target/scala-*/generated/package/python/`, CI logs show only the count (for example, `found 2`) without naming the unexpected files. This slows diagnosis of stale build outputs.
- **Suggested Fix**: Print the matched wheel paths in the error message, for example: `echo "Expected one OSS wheel for $OSS_VERSION, found ${#wheels[@]}: ${wheels[*]:-none}" >&2`.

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

## Driver resolution: combined revision

The original verdict above applies to tree `7ed3cf3f3e26194fae74c767dad00ed7671d7e98`. All InternalCompat findings in this report
are addressed locally in `bc6e1ffe81714bd6bb2bcc3c471fdfa92c7dd087`; no commit, CI, or release approval is implied.

- `tools/ci/tests/test_pipeline_yaml.py`: Bash tests now follow the POSIX guard, copy the helper,
  and run the active Python interpreter without ambient Python paths. A regular fixture package
  prevents an installed SynapseML package from overriding the test. Checks cover the working
  directory, builder environment, separate SBT arguments, activation order, missing version,
  missing/duplicate/non-file wheels, plain and port versions, and multi-hyphen PR snapshots.
- `pipeline.yaml`: failed checks now name the wheel matches or the installed version, imported
  module, and specific mismatch. Negative tests check stderr and that invalid inputs do not install.
- Before the fix both Bash tests failed on Windows and all four new diagnostic cases failed on
  Linux. Afterward, `python -m pytest tools/ci/tests/test_pipeline_yaml.py -k test_internal_python`
  passed six Linux cases. Windows passed two portable cases and skipped the four Bash cases.
  Full Linux pipeline, version, website helper and Node preview suites passed without skips.
