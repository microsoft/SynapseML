---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-18T19:55:52Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "5ba4dd7ba07b2e54cc8ed8234573143fa3b694476b6cbb46312d43aa219259f9"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-4-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified archive-aware API link resolution in `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js` (`docsVersion ?? release ?? context.siteConfig.customFields.version` with `useActiveVersion()` mapping `"current"` and `undefined` to `customFields.version` and preserving archived release names and `docsVersion` overrides).
- [x] Verified training-only category mapping in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` (`StringIndexer(..., handleInvalid="keep").fit(train)` attaches `NominalAttribute` metadata including `"__unknown"` so `Featurize`'s `OneHotEncoder` scores unseen/null test categories without errors, and dropped string columns are unused downstream).
- [x] Verified retired API replacement in `docs/Explore Algorithms/AI Services/Overview.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/AI Services/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala` and `OCRSchemas.scala` (`RecognizeText` removed; `ReadImage` Scala/Python URLs and `analyzeResult.readResults` match source).
- [x] Verified credential-free MLflow guidance and in-memory `AnalyzeText` example in `docs/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `core/src/main/python/synapse/ml/core/schema/Utils.py` (`setLanguage("en")` passes `str` cleanly to `setLanguage(v: String)` via Py4J and auto-batches `StringType` text).
- [x] Verified `spark4.1` port coordinates (`1.2.1-spark4.1` and `synapseml_2.13`) in `start`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, and `tools/docker/minimal/Dockerfile`, Binder install guidance in `README.md` against `postBuild`, and website release configs/tests in `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/test/guideExamples.test.js`, and `website/test/installDocs.test.js`.
- [x] Verified Docker instructions in `docs/Reference/Docker Setup.md` against `tools/docker/demo/Dockerfile` and `tools/docker/demo/README.md`, and checked modified `docs/` files and Part 1/3 `website/versioned_docs/version-1.2.1/` exports for stale `1.2.0`/`1.1.3` references.

## Issues

### Issue 1: Demo Docker README omits the required linux/amd64 platform flag
- **Severity**: Low
- **File**: tools/docker/demo/README.md
- **Line(s)**: 20-23, 32-38
- **Description**: This PR adds `--platform linux/amd64` and an ARM64 emulation note to `docs/Reference/Docker Setup.md` because `tools/docker/demo/Dockerfile` hardcodes `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64` (line 10) and `Miniconda3-latest-Linux-x86_64.sh` (line 27). This PR updates `tools/docker/demo/README.md` for 1.2.1, but leaves its mirrored `docker build` and `docker run` commands without `--platform linux/amd64` and without the `linux/amd64` requirement note.
- **Risk**: Users who follow `tools/docker/demo/README.md` on ARM64 hosts build a native `arm64` container against an x86-64 Miniconda installer and an `amd64` `JAVA_HOME` path. The build fails with an architecture execution error, and the two Docker setup guides contradict each other.
- **Suggested Fix**: Add `--platform linux/amd64` to the `docker build` and `docker run` commands in `tools/docker/demo/README.md`. State the `linux/amd64` and ARM64 emulation requirement to match `docs/Reference/Docker Setup.md`, and check `tools/docker/demo/README.md` in `website/test/installDocs.test.js`.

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
