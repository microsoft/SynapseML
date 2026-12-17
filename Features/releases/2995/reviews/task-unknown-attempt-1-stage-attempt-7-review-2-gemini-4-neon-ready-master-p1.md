---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 2
timestamp: "2026-12-17T06:01:36Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "4c97d0e261e1b051411780f165afecde7c03ceb0cf4e8409a5f26d433bee0e5d"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-7-review-2-gemini-4-neon-ready-master-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified Fabric snapshot isolation design end-to-end across `project/ReleaseVersion.scala`, `pipeline.yaml`, `build.sbt`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `project/CodegenPlugin.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricOperations.scala`, and `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`: `SYNAPSEML_RELEASE_TAG` precedence, fail-closed regex validation on `SYNAPSEML_FABRIC_SNAPSHOT_ID`, PEP 440/R/Maven compatibility, job-local scoping to `FabricE2E`, and contract tests in `scripts/release/test_release_version.py` and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Verified release-automation and Docusaurus version contracts across `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `website/versions.json`, `scripts/bump-version.py`, `scripts/release/bootstrap_release.py`, `pipeline.yaml` (line 1774), and `tools/helm/zeppelin/zeppelin-env.sh`: literal version fields match automation regexes, footer API links use external `href:` with `${version}`, and the unanchored Spark `1.2.1` comment is removed.
- [x] Verified documentation component and example conventions across `docs/Overview.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `website/src/theme/DocumentationTable/index.js`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`, `docs/Use with MLFlow/Overview.md`, and `website/test/guideExamples.test.js`: relative Markdown CTA resolution, `<DocTable>` default `customFields.version` inheritance, valid SAR `"jaccard"` parameter, and Node test conventions match sibling suites.
- [x] Verified multi-runtime install heading consistency across `README.md`, `docs/Get Started/Install SynapseML.md`, `website/src/pages/index.js`, `docs/Explore Algorithms/Deep Learning/Getting Started.md`, and `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md`, identifying a stale retained-release label on Spark 4.0 in `Getting Started.md`.

## Issues

### Issue 1: Stale retained-release label on Spark 4.0 install heading
- **Severity**: Low
- **File**: docs/Explore Algorithms/Deep Learning/Getting Started.md
- **Line(s)**: 30-33
- **Description**: `docs/Explore Algorithms/Deep Learning/Getting Started.md` labels the Spark 4.0 Python install command as `Spark 4.0 / Python 3.12, using its retained published release:` directly above `python -m pip install "synapseml==1.2.1" "pyspark>=4.0.1,<4.1"`. This PR bumps Spark 4.0 to `1.2.1`, so `1.2.1` is not a retained older release. All other multi-runtime install pages (`README.md`, `docs/Get Started/Install SynapseML.md`, and `website/src/pages/index.js`) use version-neutral per-runtime headings (`Spark 4.0 / Python 3.12`). Version-neutral headings keep `scripts/bump-version.py` output accurate for both full and Spark 4.0-retained releases. The same contradictory label also appears at lines 30-33 of `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md`.
- **Risk**: Users reading the `1.2.1` deep-learning guide see prose that contradicts the `synapseml==1.2.1` pin directly below it. Snapshot generation copies this text into `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md`, which freezes the contradiction in the published `1.2.1` docs. Future `scripts/bump-version.py` runs repeat this drift whenever Spark 4.0 ships with a release.
- **Suggested Fix**: Change line 30 in `docs/Explore Algorithms/Deep Learning/Getting Started.md` to `Spark 4.0 / Python 3.12:` to match lines 24 and 36 and the version-neutral heading convention in `README.md`, `docs/Get Started/Install SynapseML.md`, and `website/src/pages/index.js`. Regenerate `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md` so the `1.2.1` snapshot stays in sync.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending