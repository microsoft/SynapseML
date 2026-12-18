---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 2
timestamp: "2026-12-18T19:51:05Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "fc6ab8e3053bd9ba9a815b0b7821be20fd6e5ffea2d6d0694dfd03fbff7a09be"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-2-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified archive API link selection and fallback precedence (`docsVersion ?? release ?? context.siteConfig.customFields.version`) in `website/src/theme/DocumentationTable/index.js`, `website/test/documentationTable.test.js`, `website/docusaurus.config.js`, `website/package.json`, and `website/package-lock.json` (`@docusaurus/plugin-content-docs` 3.10.2 resolved via `@docusaurus/preset-classic`, matching existing `@docusaurus/theme-common` swizzle convention; explicit `docsVersion` override preserved for `website/versioned_docs/version-1.2.0/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`).
- [x] Verified training-only categorical mapping in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` and `DataConversion.scala` (single `StringIndexer(..., handleInvalid="keep").fit(train)` reused on `train` and `test`, raw string columns dropped, nominal metadata compatible with `Featurize`'s `OneHotEncoder`, enforced by `website/test/guideExamples.test.js`).
- [x] Verified retired API removal and credential-free MLflow persistence across `docs/Explore Algorithms/AI Services/Overview.ipynb` (`ReadImage` and `analyzeResult.readResults` verified against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`), `docs/Deploy Models/Overview.md` (insecure SSH forwarding and `forwarding.*` parameters removed), `docs/Use with MLFlow/Overview.md` (`AnalyzeText` setters verified against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, with `mlflow.spark` persistence scoped to LightGBM only), and their `website/versioned_docs/version-1.2.1/` exports.
- [x] Verified shared `1.2.1` Python wheel, `1.2.1-spark4.0` Maven port coordinates, Binder Python install note, landing-page route alignment, and R codegen test version across `README.md`, `start`, `postBuild`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/minimal/Dockerfile`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`.
- [x] Compared local Docker demo instructions across `docs/Reference/Docker Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, and `website/test/installDocs.test.js`; identified command and platform-requirement drift in `tools/docker/demo/README.md`.

## Issues

### Issue 1: Demo Docker README omits introduced linux/amd64 platform contract
- **Severity**: Medium
- **File**: tools/docker/demo/README.md
- **Line(s)**: 17-38
- **Description**: This change adds the `linux/amd64` requirement, ARM64 emulation guidance, and `--platform linux/amd64` flags to `docs/Reference/Docker Setup.md` and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`. This change also updates `tools/docker/demo/README.md` for `1.2.1`. However, `tools/docker/demo/README.md` omits the `linux/amd64` note and omits `--platform linux/amd64` from its duplicated `docker build` (lines 20-23) and `docker run` (lines 31-38) commands. Meanwhile, `tools/docker/demo/Dockerfile` hardcodes `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64` (line 10) and `Miniconda3-latest-Linux-x86_64.sh` (line 28). In addition, `website/test/installDocs.test.js` (lines 43-56) validates only `docs/Reference/Docker Setup.md` and its versioned copy, so it misses drift in `tools/docker/demo/README.md`.
- **Risk**: Developers on ARM64 hosts who follow `tools/docker/demo/README.md` build an `arm64` base image. The build fails when Docker runs the x86-64 Miniconda installer or resolves the amd64 `JAVA_HOME` path. Duplicated Docker instructions drift silently across future releases without test coverage.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation note to `tools/docker/demo/README.md`. Add `--platform linux/amd64` to both the `docker build` and `docker run` commands in `tools/docker/demo/README.md`, or link to `docs/Reference/Docker Setup.md` to eliminate command duplication. Include `tools/docker/demo/README.md` in the Docker guide assertions in `website/test/installDocs.test.js` when both files keep build and run commands.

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
