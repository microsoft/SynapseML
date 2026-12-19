---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-18T19:55:00Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "ad122d6e03fcdc6e4d2caac8ea05801df9d0a1865fc00f7e1d7b13a1969a70c4"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-3-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `website/src/theme/DocumentationTable/index.js`, `website/test/documentationTable.test.js`, `website/docusaurus.config.js`, `website/versions.json`, `website/package.json`, and `website/package-lock.json` to verify archive version selection, `"current"` fallback, non-docs fallback (`useActiveVersion()?.name`), and explicit `docsVersion` override precedence.
- [x] Inspected `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md`, `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` to verify `StringIndexer(..., handleInvalid="keep")` nominal metadata (`numValues = K + 1`) compatibility with downstream `OneHotEncoder` for unseen, null, and single-category edge cases.
- [x] Inspected `docs/Use with MLFlow/Overview.md`, `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `core/src/main/python/synapse/ml/core/schema/Utils.py` to verify credential-free persistence guidance and `AnalyzeText().setLanguage("en")` Python-to-JVM bridging and auto-batch language broadcasting.
- [x] Inspected `docs/Explore Algorithms/AI Services/Overview.ipynb`, `website/versioned_docs/version-1.2.1/Explore Algorithms/AI Services/Overview.md`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/OCRSchemas.scala`, and `docs/Deploy Models/Overview.md` to confirm removal of retired `RecognizeText` and insecure SSH key-SAS forwarding guidance.
- [x] Inspected `README.md`, `start`, `postBuild`, `environment.yml`, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/README.md`, `docs/Reference/Docker Setup.md`, `website/test/installDocs.test.js`, and `website/test/guideExamples.test.js` for Binder startup alignment, Docker ARM64 failure modes, port coordinate preservation (`-spark4.1`), and test boundary handling.

## Issues

### Issue 1: Demo Docker README omits `linux/amd64` platform flags and ARM64 emulation requirement
- **Severity**: Medium
- **File**: tools/docker/demo/README.md
- **Line(s)**: 20-38
- **Description**: The updated `tools/docker/demo/README.md` omits `--platform linux/amd64` from its `docker build` and `docker run` commands. It also omits the ARM64 emulation requirement added to `docs/Reference/Docker Setup.md`. However, `tools/docker/demo/Dockerfile` uses a multi-architecture `ubuntu:22.04` base image, hardcodes an amd64 `JAVA_HOME` path, and runs `Miniconda3-latest-Linux-x86_64.sh`.
- **Risk**: On ARM64 hosts, Docker pulls the `linux/arm64` base image by default. Executing the x86-64 Miniconda installer fails during the build, and `JAVA_HOME` points to a nonexistent path. Because `website/test/installDocs.test.js` checks only `docs/Reference/Docker Setup.md` and its versioned copy, the test suite misses this drift.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation requirement to `tools/docker/demo/README.md`. Add `--platform linux/amd64` to both the `docker build` and `docker run` commands in `tools/docker/demo/README.md`. Extend the Docker test in `website/test/installDocs.test.js` to validate `tools/docker/demo/README.md` alongside `docs/Reference/Docker Setup.md`.

### Issue 2: Binder documentation test slices `README.md` with unchecked `indexOf` boundaries
- **Severity**: Low
- **File**: website/test/installDocs.test.js
- **Line(s)**: 69
- **Description**: The new Binder test computes `setup` with `readme.slice(readme.indexOf("| Binder"), readme.indexOf("<details"))` without checking either index. If `"<details"` is missing, `indexOf` returns `-1`. JavaScript `String.prototype.slice` then reads almost the entire `README.md` instead of failing the boundary check.
- **Risk**: A structural edit that removes or renames the `"<details"` marker silently widens the tested region to the rest of `README.md`. Matching text later in the file then satisfies assertions meant for the Binder setup block. A missing `"| Binder"` row also produces an empty slice and reports a misleading launcher error.
- **Suggested Fix**: Store both `indexOf` results in local variables before slicing. Assert that `start` is greater than or equal to `0` and `end` is greater than `start` before calling `readme.slice(start, end)`.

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

## Driver resolution on `4a8d079cd33fc4579f1ade336fd37d27e2c4b85b`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.

The Binder test now checks that the heading exists and that the next
details section follows it before checking the installation instructions.
