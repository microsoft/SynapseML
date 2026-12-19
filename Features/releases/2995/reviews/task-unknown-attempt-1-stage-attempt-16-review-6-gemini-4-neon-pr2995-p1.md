---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 16
round: 6
timestamp: "2026-12-18T19:49:45Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "fce657f0df01d7175f7e93fb73aac37d7fab5e294d5a5892fdd3eb14f25cd9c7"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-16-review-6-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited UID-derived default codegen and runtime transfer in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`; verified `setDefault` UID patterns across `*/src/main/scala`, O(1) hoisted set lookup in `_transfer_params_from_java`, clear private helper naming, and preserved `setParams(None)` semantics.
- [x] Audited Markdown style-stripping performance and edge cases in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, and `.github/workflows/website-deploy.yml`; verified single-pass line scanning, bounded non-backtracking inline/HTML regexes, single-subprocess notebook test execution, and intentional `{skip}` gating for plain local runs.
- [x] Audited CI observability, snapshot isolation, and wheel packaging in `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `build.sbt`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`; verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation and `run-metadata.txt` logging, minimal conda env creation for `packageSynapseML`, and strict `check_oss_python` version assertions.
- [x] Audited 1.2.1 release docs, archive link selection, credential-free persistence example, retired API replacements, and training-only category mapping across `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Deploy Models/Overview.md`, `docs/Use with MLFlow/Overview.md`, `docs/Reference/Docker Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `tools/docker/demo/README.md`, `website/src/theme/DocumentationTable/index.js`, `website/test/installDocs.test.js`, and Part 1/3 `website/versioned_docs/version-1.2.1/` exports; verified `ReadImage`, `FormOntologyLearner`, and `AnalyzeText` against Scala sources and identified Docker guide drift in `tools/docker/demo/README.md`.

## Issues

### Issue 1: Missing linux/amd64 platform flags in Docker demo README
- **Severity**: Low
- **File**: tools/docker/demo/README.md
- **Line(s)**: 17-38
- **Description**: `tools/docker/demo/README.md` omits the `linux/amd64` requirement and the ARM64 emulation note. Its `docker build` and `docker run` commands also omit `--platform linux/amd64`. This PR adds that note and both flags to `docs/Reference/Docker Setup.md` (lines 14-16, 39, and 53) and updates `tools/docker/demo/README.md` for 1.2.1 (line 8). `tools/docker/demo/Dockerfile` installs `Miniconda3-latest-Linux-x86_64.sh` and sets `JAVA_HOME` to an `amd64` path.
- **Risk**: Users on ARM64 hosts follow `tools/docker/demo/README.md` and run `docker build` for the native ARM64 architecture. The build fails when it executes the x86-64 Miniconda installer or resolves the `amd64` JDK path. The README links to `docs/Reference/Docker Setup.md` only for Python package and notebook storage instructions, so readers miss the platform prerequisite.
- **Suggested Fix**: State the `linux/amd64` requirement and ARM64 emulation prerequisite in `tools/docker/demo/README.md`. Add `--platform linux/amd64` to both the `docker build` command (lines 19-23) and the `docker run` command (lines 31-38). Extend the Docker guide test in `website/test/installDocs.test.js` (lines 42-59) to check `tools/docker/demo/README.md` alongside `docs/Reference/Docker Setup.md`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `9d9bf472de918eb1b8a35fc840d1ed1b62f245c4`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
