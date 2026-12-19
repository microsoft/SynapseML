---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 2
timestamp: "2026-12-18T19:53:59Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "95da5b77fabf092b373e0cb5a280e28c8f331c9fdf6e726494644e4f755fbfdf"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-2-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected archive API link selection in `website/src/theme/DocumentationTable/index.js`, `website/docusaurus.config.js`, `website/versions.json`, `website/package.json`, and `website/test/documentationTable.test.js`; `useActiveVersion` resolves versioned docs (`1.2.0`, `1.2.1`) via the default Docusaurus docs plugin, maps `"current"` and `undefined` to `customFields.version`, and preserves explicit `docsVersion` overrides.
- [x] Inspected `spark4.1` port coordinates and Binder setup across `README.md`, `start`, `postBuild`, `environment.yml`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/minimal/Dockerfile`, `website/src/installArtifacts.js`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/R Setup.md`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`; port suffixes (`-spark4.1`, `_2.13`), shared `1.2.1` wheel references, and the Binder `%pip install` guidance align with startup behavior.
- [x] Inspected training-only category mapping in `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` against `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` and `Featurize.scala`; multi-column `StringIndexer(..., handleInvalid="keep").fit(train)` with `.drop(*categoricalCols)` emits nominal metadata consumed by `Featurize`'s `OneHotEncoder` without leaking test categories.
- [x] Inspected retired API removal and security doc updates in `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Deploy Models/Overview.md`, `docs/Use with MLFlow/Overview.md`, and their `website/versioned_docs/version-1.2.1/` exports against `ComputerVision.scala`, `TextAnalytics.scala`, `AnalyzeText.scala`, and `Wrappable.scala`; `ReadImage` (`analyzeResult.readResults`), SSH forwarding removal, and in-memory `AnalyzeText().setLanguage("en")` match JVM and generated Python contracts.
- [x] Inspected Docker demo documentation and tests in `tools/docker/demo/Dockerfile`, `tools/docker/demo/README.md`, `docs/Reference/Docker Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, and `website/test/installDocs.test.js`; identified command and platform-requirement drift in `tools/docker/demo/README.md`.
- [x] Audited `docs/` and `website/versioned_docs/version-1.2.1/` with `rg` for stale `1.2.0`/`1.1.3` coordinates, `mmlspark.azureedge.net`, `RecognizeText`, and `forwarding.*` options; confirmed zero remaining matches.

## Issues

### Issue 1: Docker demo README omits `linux/amd64` platform flags and ARM64 emulation requirement
- **Severity**: Medium
- **File**: `tools/docker/demo/README.md` (and `website/test/installDocs.test.js`)
- **Line(s)**: `tools/docker/demo/README.md:17-38`; `website/test/installDocs.test.js:42-57`
- **Description**: `tools/docker/demo/README.md` duplicates the local Docker demo commands from `docs/Reference/Docker Setup.md`. This change updates its version reference to `1.2.1`, but omits `--platform linux/amd64` from the `docker build` (lines 20–23) and `docker run` (lines 31–37) commands. It also omits the `linux/amd64` and ARM64 emulation requirement. `tools/docker/demo/Dockerfile` hardcodes `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64` (line 10) and `Miniconda3-latest-Linux-x86_64.sh` (line 27). `website/test/installDocs.test.js` checks only `docs/Reference/Docker Setup.md` and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, so the test suite does not catch this drift.
- **Risk**: Users on ARM64 hosts follow `tools/docker/demo/README.md` and hit image build failures when the x86-64 Miniconda installer or amd64 `JAVA_HOME` executes in a native ARM64 container. Maintaining two diverging copies of the same commands causes repeat documentation drift in future releases.
- **Suggested Fix**: Add the `linux/amd64` and ARM64 emulation notice and pass `--platform linux/amd64` to both `docker build` and `docker run` in `tools/docker/demo/README.md`, or replace the duplicated command blocks with a link to `docs/Reference/Docker Setup.md`. Extend the Docker test in `website/test/installDocs.test.js` (lines 42–57) to validate `tools/docker/demo/README.md` if it keeps inline commands.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution on `4a8d079cd33fc4579f1ade336fd37d27e2c4b85b`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.
