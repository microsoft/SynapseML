---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-18T19:54:22Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "37e97abc97c79cb3331081de75578d95a2ae62561277c727172ee9e18029e597"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-4-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified archive API link selection in `website/src/theme/DocumentationTable/index.js` (`useActiveVersion()?.name`, `"current"` fallback, `docsVersion ?? release ?? context.siteConfig.customFields.version`), `@docusaurus/plugin-content-docs` 3.10.2 in `website/package-lock.json`, and unit tests in `website/test/documentationTable.test.js`.
- [x] Verified training-only multi-column `StringIndexer(..., handleInvalid="keep").fit(train)` and `.drop(*categoricalCols)` data flow in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` (`NominalAttribute` detection and `OneHotEncoder`).
- [x] Verified retired API replacement (`ReadImage` and `analyzeResult.readResults`) in `docs/Explore Algorithms/AI Services/Overview.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/AI Services/Overview.md`, and verified `AnalyzeText` in-memory usage in `docs/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala` and `website/test/guideExamples.test.js`.
- [x] Verified Spark Serving SSH forwarding removal in `docs/Deploy Models/Overview.md` and `website/versioned_docs/version-1.2.1/Deploy Models/Overview.md`, plus Binder Python install guidance in `README.md`, `start`, and `tools/docker/demo/init_notebook.py`.
- [x] Verified `1.2.1` and `1.2.1-spark4.0` coordinate consistency across `README.md`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `website/versions.json`, `website/src/pages/index.js`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `tools/docker/**`, `docs/**`, and `website/versioned_docs/version-1.2.1/**`, identifying a platform-flag mismatch in `tools/docker/demo/README.md`.

## Issues

### Issue 1: `tools/docker/demo/README.md` omits `--platform linux/amd64` and ARM64 emulation requirement
- **Severity**: Low
- **File**: tools/docker/demo/README.md
- **Line(s)**: 18-38
- **Description**: `tools/docker/demo/Dockerfile` hardcodes `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64` (line 10) and installs `Miniconda3-latest-Linux-x86_64.sh` (line 27). This diff adds `--platform linux/amd64` to `docker build` and `docker run` and adds an ARM64 emulation note in `docs/Reference/Docker Setup.md` (lines 14-16, 37, 51) and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`. This diff also updates `tools/docker/demo/README.md` (line 8), but leaves its `docker build` (lines 20-23) and `docker run` (lines 31-37) commands without `--platform linux/amd64` and without the `linux/amd64` note.
- **Risk**: On ARM64 hosts, readers who run the commands in `tools/docker/demo/README.md` build and launch the wrong container architecture. The x86-64 Miniconda installer fails during the build, and `JAVA_HOME` points to a missing amd64 JDK path.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation note to `tools/docker/demo/README.md`. Add `--platform linux/amd64` to both the `docker build` and `docker run` commands in `tools/docker/demo/README.md`. Include `tools/docker/demo/README.md` in the Docker command assertions in `website/test/installDocs.test.js`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `564addbc7ffd94eda151d7a3650926e4f5cfeeaf`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.
