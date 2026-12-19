---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 6
timestamp: "2026-12-18T19:52:54Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "01f7139f49ce2ec2f1edd8e203a7c6eab11b39418996f9419abaa3501be0afda"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-6-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `README.md` (lines 14-27, 90-96, 158-375), `start`, `postBuild`, `environment.yml`, and `tools/docker/demo/init_notebook.py`: verified all runtime tags, `1.2.1` / `1.2.1-spark4.0` / `1.2.1-spark4.1` coordinates, port suffixes on `spark4.1`, and the Binder `%pip install synapseml==1.2.1`, kernel restart, and `LightGBMRegressor` import steps.
- [x] Inspected `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js`: verified `useActiveVersion` selects archive API doc versions, maps `"current"` to `customFields.version` (`1.2.1`), falls back on unversioned pages, and preserves explicit `docsVersion` overrides.
- [x] Inspected `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md`, and `website/test/guideExamples.test.js`: verified multi-column `StringIndexer(..., handleInvalid="keep").fit(train)` transforms `train` and `test` without fitting on `test` and drops original string columns cleanly.
- [x] Inspected `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Deploy Models/Overview.md`, `docs/Use with MLFlow/Overview.md`, and source classes `AnalyzeText.scala`, `TextAnalytics.scala`, `Wrappable.scala`, and `ComputerVision.scala`: verified retired `RecognizeText` replacement with `ReadImage` (`analyzeResult.readResults`), removal of Databricks SSH forwarding and `forwarding.*` parameters, and validity of all in-memory `AnalyzeText` Python setters with no credential persistence.
- [x] Inspected `docs/Reference/Docker Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/README.md`, `tools/docker/minimal/Dockerfile`, and `website/test/installDocs.test.js`: identified missing `--platform linux/amd64` flags and ARM64 emulation guidance in `tools/docker/demo/README.md`.
- [x] Scanned `docs/`, `website/versioned_docs/version-1.2.1/`, `website/src/`, `website/docusaurus.config.js`, `website/versions.json`, `tools/helm/zeppelin/zeppelin-env.sh`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`: confirmed zero stale `1.2.0` or `1.1.3` API/coordinate references and consistent `1.2.1` version naming.

## Issues

### Issue 1: Missing `linux/amd64` platform flags and ARM64 note in demo Docker README
- **Severity**: Medium
- **File**: `tools/docker/demo/README.md`
- **Line(s)**: 17-39
- **Description**: `tools/docker/demo/README.md` omits `--platform linux/amd64` from the `docker build` (lines 20-23) and `docker run` (lines 31-38) commands and omits the ARM64 emulation requirement. This PR adds both requirements to `docs/Reference/Docker Setup.md` (lines 14-16, 38, 52) and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` because `tools/docker/demo/Dockerfile` pins a multi-arch `ubuntu:22.04` base (line 1) while hardcoding an amd64 `JAVA_HOME` (line 10) and an x86-64 Miniconda installer (line 26). The PR updates `tools/docker/demo/README.md` (line 8) for `1.2.1`, but leaves its build and run commands out of sync with `docs/Reference/Docker Setup.md`. `website/test/installDocs.test.js` (lines 48-58) checks only `docs/Reference/Docker Setup.md` and its versioned copy, so it misses this drift.
- **Risk**: Readers on ARM64 hosts who follow `tools/docker/demo/README.md` build against the `linux/arm64` base layer. The build fails during the x86-64 Miniconda installation or resolves a missing amd64 `JAVA_HOME`. The two guides for `tools/docker/demo/Dockerfile` give conflicting build and run commands.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation requirement to `tools/docker/demo/README.md`. Add `--platform linux/amd64` to the `docker build` and `docker run` commands in `tools/docker/demo/README.md`. Extend the Docker documentation test in `website/test/installDocs.test.js` to validate `tools/docker/demo/README.md` alongside `docs/Reference/Docker Setup.md`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `4a8d079cd33fc4579f1ade336fd37d27e2c4b85b`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.
