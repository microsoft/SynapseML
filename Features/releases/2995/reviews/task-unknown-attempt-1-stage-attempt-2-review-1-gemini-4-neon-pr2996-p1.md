---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 1
timestamp: "2026-12-18T19:51:33Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "251dfdcad81885def1d3baf5e0edcfcb1bab1c1709e0faa64e0b00e02fceb1eb"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-1-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified archive API link selection in `website/src/theme/DocumentationTable/index.js`, `website/test/documentationTable.test.js`, `website/docusaurus.config.js`, and `website/versions.json`: `useActiveVersion()?.name` selects the archived version on versioned docs, falls back to `customFields.version` (`1.2.1`) on `current` and unversioned routes, and honors explicit `docsVersion`.
- [x] Verified training-only categorical encoding in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` and `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala`: `StringIndexer(..., handleInvalid="keep").fit(train)` attaches nominal metadata compatible with `Featurize` one-hot encoding for unseen test values, and downstream cells do not read dropped raw string columns.
- [x] Verified retired API removal in `docs/Explore Algorithms/AI Services/Overview.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/AI Services/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`: `RecognizeText` is replaced with `ReadImage` and `analyzeResult.readResults`, with zero remaining `RecognizeText` references in `docs/` or `website/versioned_docs/version-1.2.1/`.
- [x] Verified credential-free persistence and SSH forwarding removals in `docs/Use with MLFlow/Overview.md`, `docs/Deploy Models/Overview.md`, and their `website/versioned_docs/version-1.2.1/` counterparts against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/TextAnalytics.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/PortForwarding.scala` (`StrictHostKeyChecking` set to `"no"`).
- [x] Verified `spark4.0` coordinate preservation (`1.2.1-spark4.0`, `synapseml_2.13`), shared `synapseml==1.2.1` wheel, Binder startup flow (`README.md`, `start`, `postBuild`, `environment.yml`, `tools/docker/demo/init_notebook.py`), R codegen test (`core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`), and Docker demo guides (`docs/Reference/Docker Setup.md`, `tools/docker/demo/Dockerfile`, `tools/docker/minimal/Dockerfile`, `tools/docker/demo/README.md`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`).
- [ ] Executed tests or build commands (not applicable: read-only static review; relied on direct source/test inspection and supplied validation evidence).

## Issues

### Issue 1: Demo Docker README omits required `linux/amd64` platform flags and ARM64 emulation note
- **Severity**: Medium
- **File**: `tools/docker/demo/README.md` (companion test: `website/test/installDocs.test.js`)
- **Line(s)**: `tools/docker/demo/README.md`: 16-39 (`website/test/installDocs.test.js`: 42-58)
- **Description**: This change adds the `linux/amd64` platform requirement, the ARM64 emulation note, and `--platform linux/amd64` flags to `docs/Reference/Docker Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, and `website/test/installDocs.test.js`. The same change updates `tools/docker/demo/README.md` to `1.2.1`, but its `docker build` and `docker run` commands omit `--platform linux/amd64` and the ARM64 emulation note. `tools/docker/demo/Dockerfile` uses a multi-architecture `ubuntu:22.04` base image, hardcodes `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64`, and executes `Miniconda3-latest-Linux-x86_64.sh`.
- **Risk**: The two demo Docker guides contradict each other. On ARM64 hosts, the commands in `tools/docker/demo/README.md` pull the `linux/arm64` base image and fail when Docker executes the x86-64 Miniconda installer. The hardcoded `amd64` `JAVA_HOME` path also breaks on non-amd64 containers. `website/test/installDocs.test.js` does not inspect `tools/docker/demo/README.md`, so tests do not detect this drift.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation note to `tools/docker/demo/README.md`. Add `--platform linux/amd64` to both the `docker build` and `docker run` commands in `tools/docker/demo/README.md`. Extend the Docker guide test in `website/test/installDocs.test.js` to validate `tools/docker/demo/README.md` alongside `docs/Reference/Docker Setup.md`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2996. Head 00c783e62cd039f4fa56a5a42e1ee04c46cc7c9c, integrated target f0c0a6e2e5e9c6a8bf1828e685f622e7b303b7c9, tree 3d4fc614b34a4e921f27e1b02899a2a039111b15, manifest c0df2c8048e381e6fd89a80c633e179e0ef38f40203c93745704f55e0103d0ca.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 2, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon overrides default model ranking. Includes targeted documentation fixes and source-bound tests. Six assignments per part; all required. Earlier rounds are archived.

## Driver resolution on `564addbc7ffd94eda151d7a3650926e4f5cfeeaf`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.
