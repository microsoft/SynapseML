---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 2
timestamp: "2026-12-18T18:46:06Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "aa45435af56f0c2df1f5693f87d22443cb1a5ceec320e6a07d348ad3f0a66f1a"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-2-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Inspected Spark 4.1 launcher and Docker version pins (`start`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/docker/demo/README.md`, `tools/docker/minimal/Dockerfile`) against `.github/skills/synapseml-branches/references/branch-spark4-common.md` and `scripts/bump-version.py` `SELF_ANCHORED` patterns; all preserve Spark `4.1.1`, Java 17, `synapseml_2.13`, and bump `SYNAPSEML_VERSION` to `1.2.1-spark4.1`.
- [x] Verified zero production JVM source changes; the sole Scala edit is test-only (`core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`) updating `version`, `pythonizedVersion`, and `rVersion` to `"1.2.1"` per `scripts/bump-version.py` `FILE_ANCHORED` rules.
- [x] Audited the opt-in Spark 4.0 release update across all six files specified in `scripts/release/README.md` (`README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Explore Algorithms/Deep Learning/Getting Started.md`, `docs/Explore Algorithms/Deep Learning/ONNX.md`, `docs/Reference/R Setup.md`, `website/src/installArtifacts.js`) plus the remaining Part 1/3 `docs/` guides and `.ipynb` notebooks; confirmed `1.2.1` / `1.2.1-spark4.0` / `1.2.1-spark4.1` consistency, removal of stale `(using its retained published release)` wording, and zero remaining `1.2.0`, `1.1.3`, or non-`1.2.1` API doc URLs.
- [x] Audited Docusaurus configuration, metadata, lock policy, and test refactoring (`website/docusaurus.config.js`, `website/src/pages/index.js`, `website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/test/published-spark-ports.lock`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`); confirmed anchored dual literals in `docusaurus.config.js`, intentional pre-publish lock retention, landing-page Docker link switch from `docs/next/` to versioned `docs/Reference/Docker%20Setup`, and clean dual-root (`docs/` and `website/versioned_docs/version-1.2.1/`) test parameterization.
- [x] Inspected `tools/helm/zeppelin/zeppelin-env.sh` against `scripts/bump-version.py` and `scripts/test_bump_version.py` (`TestSnapshotRegression.test_no_unexpected_unanchored`); confirmed replacing the obsolete `# Pyspark (supported with Spark 1.2.1 and above)` comment prevents an unanchored `1.2.1` regression without expanding script denylists or altering runtime behavior.
- [x] Verified Part 1/3 `website/versioned_docs/version-1.2.1/` snapshot structure and parity (127 `.md` files matching `version-1.2.0`, `version-1.2.1-sidebars.json` matching `website/sidebars.js`, finalized `Install SynapseML.md` omitting `## Latest master snapshot`, and ONNX Runtime `1.17.3` matching `project/OnnxRuntimeDependency.scala`); no commands or tests were executed during this read-only review.