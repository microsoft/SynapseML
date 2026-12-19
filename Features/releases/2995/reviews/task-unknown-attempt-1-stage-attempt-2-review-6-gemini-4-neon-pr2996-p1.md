---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 6
timestamp: "2026-12-18T19:53:09Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "e6dffc80710ac973b886f49ff8a2f1cca44624fb0299719847a02d2d53bfcc75"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-6-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified version updates (`1.2.1` and port suffixes `-spark4.0`/`-spark4.1`) across `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/*.md`, `start`, `tools/docker/*/Dockerfile`, `tools/docker/demo/init_notebook.py`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `website/versions.json`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, and the 42 Part 1/3 files under `website/versioned_docs/version-1.2.1/`, confirming zero leftover `1.2.0` references.
- [x] Inspected archive link selection in `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js`, confirming `useActiveVersion()?.name` maps `"current"` to `customFields.version`, preserves archived release versions, and respects explicit `docsVersion` overrides.
- [x] Checked `docs/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, confirming credential-free LightGBM persistence and valid in-memory `AnalyzeText` Python setter calls (`setLanguage("en")` binds to the JVM `String` overload).
- [x] Checked `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Deploy Models/Overview.md`, and `README.md` (Binder instructions) against `TrainRegressor.scala`, `Featurize.scala`, `ComputerVision.scala`, `OCRSchemas.scala`, `PortForwarding.scala`, `start`, `postBuild`, and `website/test/guideExamples.test.js`.
- [x] Compared `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, and `website/test/installDocs.test.js`, identifying omitted `--platform linux/amd64` flags and ARM64 guidance in `tools/docker/demo/README.md`.

## Issues

### Issue 1: Demo Docker README omits `--platform linux/amd64` and ARM64 emulation requirement
- **Severity**: Medium
- **File**: `tools/docker/demo/README.md`
- **Line(s)**: 20-23, 32-38 (and `website/test/installDocs.test.js` lines 44-57)
- **Description**: `tools/docker/demo/README.md` omits the `linux/amd64` requirement, the ARM64 emulation instruction, and `--platform linux/amd64` on `docker build` (lines 20-23) and `docker run` (lines 32-38). This change adds those requirements to `docs/Reference/Docker Setup.md` (lines 14-16, 38, 52) and edits `tools/docker/demo/README.md` (line 8), leaving the two Docker guides out of sync. `website/test/installDocs.test.js` (lines 44-57) checks only `docs/Reference/Docker Setup.md` and the versioned copy, so it misses `tools/docker/demo/README.md`.
- **Risk**: `tools/docker/demo/Dockerfile` hardcodes `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64` (line 10) and downloads `Miniconda3-latest-Linux-x86_64.sh` (line 27) on a multi-architecture `ubuntu:22.04` digest. On ARM64 hosts, running the `docker build` command in `tools/docker/demo/README.md` selects `linux/arm64` and fails during image build or startup.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation note to `tools/docker/demo/README.md`. Pass `--platform linux/amd64` to `docker build` (line 20) and `docker run` (line 32). Add `read("tools", "docker", "demo", "README.md")` to the Docker guide assertions in `website/test/installDocs.test.js` (lines 44-57) to prevent future drift.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution on `564addbc7ffd94eda151d7a3650926e4f5cfeeaf`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.
