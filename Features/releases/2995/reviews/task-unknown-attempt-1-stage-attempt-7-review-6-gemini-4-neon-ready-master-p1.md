---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 6
timestamp: "2026-12-17T06:00:19Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "b4fc33edeaf0210caf530814283c3df25a82c11425606305085e604421500043"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-7-review-6-gemini-4-neon-ready-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Fabric snapshot isolation, validation, naming, and error clarity in `project/ReleaseVersion.scala`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected CI job configuration, observability metadata logging, and inline comments in `pipeline.yaml` (lines 600–745 and 1740–1785), confirming `fabric_snapshot_id` recording in `Collect Fabric E2E evidence` and identifying the altered historical build version at line 1774.
- [x] Inspected release version updates, links, and prose accuracy across `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Overview.md`, `docs/Explore Algorithms/Deep Learning/Getting Started.md`, `docs/Explore Algorithms/Deep Learning/ONNX.md`, `docs/Explore Algorithms/LightGBM/LightGBM - Quantile Regression for Drug Discovery (Scala).md`, `docs/Explore Algorithms/Other Algorithms/Cyber ML.md`, `docs/Reference/` guides, `tools/docker/`, `tools/helm/zeppelin/zeppelin-env.sh`, `start`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`.
- [x] Inspected repaired notebook/guide examples and Docusaurus configuration in `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/Anomaly Detection/Quickstart - Isolation Forests.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `docs/Explore Algorithms/Regression/Quickstart - Train Regressor.ipynb`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `docs/Use with MLFlow/Overview.md`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, and `website/test/guideExamples.test.js`.
- [x] Verified versioned snapshot preservation against `docs/` sources in `website/versioned_docs/version-1.2.1/` (including `Explore Algorithms/AI Services/Overview.md`, `Anomaly Detection/Quickstart - Isolation Forests.md`, `Deep Learning/Getting Started.md`, `Deep Learning/ONNX.md`, and `LightGBM/LightGBM - Quantile Regression for Drug Discovery (Scala).md`) and compared against `website/versioned_docs/version-1.2.0/Explore Algorithms/Deep Learning/Getting Started.md`.

## Issues

### Issue 1: Stale retained-release label for Spark 4.0 in Deep Learning guide
- **Severity**: Low
- **File**: `docs/Explore Algorithms/Deep Learning/Getting Started.md` (and generated `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md`)
- **Line(s)**: 30
- **Description**: Line 30 labels the Spark 4.0 command as `Spark 4.0 / Python 3.12, using its retained published release:`. This PR updates Spark 4.0 on lines 33 and 51 to `synapseml==1.2.1` and `com.microsoft.azure:synapseml_2.13:1.2.1-spark4.0`. Those coordinates match the active 1.2.1 release for Spark 3.5 and Spark 4.1. In version 1.2.0, the label explained the older `1.1.3` Spark 4.0 pin. In 1.2.1, the label contradicts the 1.2.1 command directly below it and also appears in `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md`.
- **Risk**: Readers see conflicting release status for Spark 4.0. They question whether Spark 4.0 ships in 1.2.1 or stays on an older release. The published 1.2.1 documentation snapshot preserves this inaccurate label.
- **Suggested Fix**: Change line 30 in `docs/Explore Algorithms/Deep Learning/Getting Started.md` to `Spark 4.0 / Python 3.12:`. Regenerate `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md` from `docs/`.

### Issue 2: Altered historical build version in pipeline.yaml incident comment
- **Severity**: Low
- **File**: `pipeline.yaml`
- **Line(s)**: 1774
- **Description**: Line 1774 changes the recorded OSS snapshot version inside a historical incident comment from `1.2.0-python3.13-102-bfba9c82-SNAPSHOT` to `1.2.1-python3.13-102-bfba9c82-SNAPSHOT`. Line 1755 attributes this observation to `build 231488245`. Build `231488245` ran before the 1.2.1 release and produced a `1.2.0-python3.13` snapshot on commit `bfba9c82`.
- **Risk**: The comment records a snapshot version that build `231488245` never produced. Maintainers who audit the `sbt-dynver` retargeting incident receive a false version identifier that does not match build logs or Git history.
- **Suggested Fix**: Restore line 1774 in `pipeline.yaml` to `# (1.2.0-python3.13-102-bfba9c82-SNAPSHOT in that same build).`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending