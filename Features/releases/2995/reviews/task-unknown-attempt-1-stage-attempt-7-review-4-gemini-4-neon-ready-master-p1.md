---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 4
timestamp: "2026-12-17T06:02:02Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "189852203d9dfde95eeede62e916dd13c6ff2c3f8c825c6d99c4f4586ef338cb"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-7-review-4-gemini-4-neon-ready-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Traced `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, precedence, PEP 440 conversion, R version extraction, blob overwrite gating, and pipeline propagation across `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/BlobMavenPlugin.scala`, `pipeline.yaml`, `templates/publish.yml`, `templates/sbt_cache.yml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Audited `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `docs/Overview.md`, and all seven tests in `website/test/guideExamples.test.js` alongside `website/test/installDocs.test.js` for link resolution, AST checks, and version consistency.
- [x] Verified Scala backing implementations and doc fixes across `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/form/FormRecognizer.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/form/FormOntologyLearner.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `docs/Use with MLFlow/Overview.md`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`.
- [x] Inspected modified release guides, notebooks, Docker/Helm files, and Part 1/3 `website/versioned_docs/version-1.2.1/` pages (`README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Explore Algorithms/**`, `docs/Reference/**`, `start`, `tools/docker/**`, `tools/helm/zeppelin/zeppelin-env.sh`); identified the rewritten historical build citation in `pipeline.yaml` line 1774 and the stale retained-release label in `docs/Explore Algorithms/Deep Learning/Getting Started.md` line 30 and its `version-1.2.1` snapshot.

## Issues

### Issue 1: Historical CI build citation rewritten to unreleased 1.2.1 version
- **Severity**: Low
- **File**: `pipeline.yaml`
- **Line(s)**: `1774`
- **Description**: Line 1774 changes the historical version string cited for build `231488245` at commit `bfba9c82` from `1.2.0-python3.13-102-bfba9c82-SNAPSHOT` to `1.2.1-python3.13-102-bfba9c82-SNAPSHOT`. Build `231488245` ran before version `1.2.1` existed and did not produce a `1.2.1` snapshot version.
- **Risk**: Engineers who debug future `sbt-dynver` version mismatches read an inaccurate build record that conflicts with build `231488245` logs.
- **Suggested Fix**: Restore `1.2.0-python3.13-102-bfba9c82-SNAPSHOT` on line 1774 of `pipeline.yaml`.

### Issue 2: Stale retained-release label on updated Spark 4.0 install command
- **Severity**: Low
- **File**: `docs/Explore Algorithms/Deep Learning/Getting Started.md` (and `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md`)
- **Line(s)**: `30`
- **Description**: Line 33 updates the Spark 4.0 Python install command from `synapseml==1.1.3` to `synapseml==1.2.1`, and line 48 updates the Spark 4.0 Maven coordinate to `1.2.1-spark4.0`. Line 30 still labels the command `Spark 4.0 / Python 3.12, using its retained published release:`. In release `1.2.1`, Spark 4.0 uses the current `1.2.1` release instead of a retained older release.
- **Risk**: Readers see contradictory install instructions that describe `synapseml==1.2.1` for Spark 4.0 as a retained older release instead of the current `1.2.1` release.
- **Suggested Fix**: Change line 30 to `Spark 4.0 / Python 3.12:` in `docs/Explore Algorithms/Deep Learning/Getting Started.md` and regenerate `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md`.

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