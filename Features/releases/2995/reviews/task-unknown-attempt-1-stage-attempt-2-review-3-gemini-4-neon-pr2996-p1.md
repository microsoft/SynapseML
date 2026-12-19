---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-18T19:54:54Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "5fb5ebcc91870a068ae8d9d882dc46b3e9032be45a651107ac7748f0e1ab31c3"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-3-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `website/src/theme/DocumentationTable/index.js`, `website/test/documentationTable.test.js`, `website/docusaurus.config.js`, `website/versions.json`, and `website/src/pages/index.js`; verified `DocTable` selects `docsVersion`, then non-`current` active Docusaurus version, then `customFields.version` (`1.2.1`), and verified the landing-page Docker route resolves to `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`.
- [x] Inspected `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md`, `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala`; verified training-only `StringIndexer(..., handleInvalid="keep")` preserves nominal metadata compatible with `OneHotEncoder` for unseen or null test categories and no downstream cell references the dropped string columns.
- [x] Inspected `docs/Use with MLFlow/Overview.md`, `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/text/TextAnalytics.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`; verified the credential-free LightGBM persistence block and in-memory `AnalyzeText` block (`synapse.ml.services.language.AnalyzeText`, scalar `setLanguage("en")` broadcast over auto-batched rows, fail-fast `os.environ["COGNITIVE_API_KEY"]`).
- [x] Inspected `docs/Explore Algorithms/AI Services/Overview.ipynb`, `website/versioned_docs/version-1.2.1/Explore Algorithms/AI Services/Overview.md`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/OCRSchemas.scala`; verified retired `RecognizeText` links are removed and replaced with `ReadImage` and its `analyzeResult.readResults` output path.
- [x] Inspected `docs/Deploy Models/Overview.md`, `website/versioned_docs/version-1.2.1/Deploy Models/Overview.md`, `README.md`, `start`, `postBuild`, `environment.yml`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegen.scala`, `tools/ci/get_python_version.sh`, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/Dockerfile`, `tools/docker/minimal/Dockerfile`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `website/src/installArtifacts.js`, `website/test/published-spark-ports.lock`, `website/test/installDocs.test.js`, and `website/test/guideExamples.test.js`; verified `spark4.0` coordinates (`1.2.1-spark4.0` / `_2.13`), pure-Python Binder wheel install compatibility, SSH forwarding removal, and found the incomplete ARM64 fix in `tools/docker/demo/README.md`.
- [x] Noted caller-supplied validation evidence (76 website tests passed after exporting 63 notebooks, 6 release tests passed, category mapping ran on 3.5/4.0/4.1); no commands were executed during this read-only review.

## Issues

### Issue 1: Demo Docker README omits linux/amd64 platform flags and ARM64 emulation requirement
- **Severity**: Low
- **File**: tools/docker/demo/README.md
- **Line(s)**: 20-23, 32-38
- **Description**: This change adds `--platform linux/amd64` and an ARM64 emulation note to `docs/Reference/Docker Setup.md` and `website/test/installDocs.test.js`. This change also edits `tools/docker/demo/README.md` for SynapseML 1.2.1, but omits `--platform linux/amd64` from `docker build` (lines 20-23) and `docker run` (lines 32-38). The README also omits the ARM64 emulation requirement, and `website/test/installDocs.test.js` does not check `tools/docker/demo/README.md`. `tools/docker/demo/Dockerfile` hardcodes `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64` and executes `Miniconda3-latest-Linux-x86_64.sh` on a multi-architecture `ubuntu:22.04` base image.
- **Risk**: Developers on ARM64 hosts who copy the commands from `tools/docker/demo/README.md` pull the arm64 Ubuntu layer. The build fails when it executes the x86-64 Miniconda installer or mismatches the amd64 `JAVA_HOME` path.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation requirement to `tools/docker/demo/README.md`. Add `--platform linux/amd64` to both the `docker build` and `docker run` commands in `tools/docker/demo/README.md`. Include `tools/docker/demo/README.md` in the Docker guide test loop in `website/test/installDocs.test.js`.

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
