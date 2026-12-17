---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 7
round: 1
timestamp: "2026-12-17T06:01:03Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "2349c9b22c7b3584d9d8462480391903848840507dc32edbd1ed3f11b4bdadb2"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-7-review-1-gemini-4-neon-ready-master-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `build.sbt`, `pipeline.yaml`, `templates/publish.yml`, `templates/sbt_cache.yml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` enforces `[1-9][0-9]*-[1-9][0-9]*`, yields PEP 440 local versions via `BuildUtils.pythonizedVersion`, preserves `SYNAPSEML_RELEASE_TAG` precedence, restricts overwrite permission to `-SNAPSHOT`, scopes isolation to `FabricE2E`, and records `fabric_snapshot_id` safely in `run-metadata.txt`.
- [x] Inspected `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and `.github/workflows/website-deploy.yml`: version pins update cleanly to `1.2.1` (including `spark40Version`), footer API doc links use external `href` with `${version}`, landing-page language lists align with `docs/Overview.md`, and `guideExamples.test.js` uses `execFileSync` with fixed arguments without shell interpolation.
- [x] Verified Scala and Python symbols for updated API links and guide fixes across `docs/Explore Algorithms/AI Services/Overview.ipynb`, `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, and `docs/Use with MLFlow/Overview.md` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/`, `core/src/main/scala/com/microsoft/azure/synapse/ml/recommendation/SAR.scala`, and `cognitive/src/main/python/synapse/ml/services/search/AzureSearchWriter.py`.
- [x] Audited `README.md`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `start`, `tools/docker/**`, `tools/helm/zeppelin/zeppelin-env.sh`, modified `docs/**` files, and Part 1/3 `website/versioned_docs/version-1.2.1/**` directories for stale `1.2.0`/`1.1.3`/`1.0.15` coordinates and version-mismatch prose; found one stale retained-release label at line 30 of `docs/Explore Algorithms/Deep Learning/Getting Started.md` and its `version-1.2.1` snapshot.
- [x] Reviewed supplied local validation evidence (60 Node 24 PR-preview tests, full Git tree regeneration check of the 127-page snapshot, and 111 pipeline/SBT checks on unchanged CI source); no commands were executed during this read-only review.

## Issues

### Issue 1: Stale retained-release label for Spark 4.0 in Deep Learning guide
- **Severity**: Low
- **File**: docs/Explore Algorithms/Deep Learning/Getting Started.md; website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md
- **Line(s)**: 30
- **Description**: Line 30 labels the Spark 4.0 Python installation block as `Spark 4.0 / Python 3.12, using its retained published release:` directly above the updated `python -m pip install "synapseml==1.2.1" "pyspark>=4.0.1,<4.1"` command. In `1.2.0`, Spark 4.0 retained `synapseml==1.1.3`. In this `1.2.1` release candidate, Spark 4.0 publishes at `1.2.1` alongside Spark 3.5 and Spark 4.1, and the stale label now appears in both `docs/` and the `version-1.2.1` snapshot.
- **Risk**: Readers see contradictory version guidance in the published `1.2.1` Deep Learning setup page and lose confidence in whether `1.2.1` includes a matching Spark 4.0 build.
- **Suggested Fix**: Replace line 30 with `Spark 4.0 / Python 3.12:` in `docs/Explore Algorithms/Deep Learning/Getting Started.md` and `website/versioned_docs/version-1.2.1/Explore Algorithms/Deep Learning/Getting Started.md` to match the Spark 3.5 and Spark 4.1 labels and the installation guides.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver Decision

Medium precommit review. SynapseML 1.2.1 release candidate for master, including optional Spark 4.0 and Spark 4.1, corrected examples, versioned docs and Fabric job snapshot isolation. Source 6dd5a36dfa6ebfba499c52cd7a86cad8bfe5198c, target/merge base d82160b56577fa20fc662099a101d08c324f10b0, staged tree d4873d6938297395731fde89831df2235987f884, manifest bb89b8ba6e599dcf71a6c6d9d061688ca8292c5722ba917660964170eb823e70.
Repository six-theme requirement and human parallelism; one authorized additional full pass, stage attempt 7, 3 disjoint file-boundary parts under one manifest, six independent lenses per part. All must be clean on this exact tree. The user allows the release feature evidence folder; no ADO task ID.
Driver estimate: broad generated documentation or port sync, bounded version selection and multi-job artifact interactions, no new publisher or runtime architecture. Primary gpt-6.3-astra. Human-selected complementary gemini-4-neon, supported live reasoning levels low,medium,high,xhigh, highest xhigh. Google Choosing a Model guidance for repository engineering and large diffs. Authenticated enterprise GitHub Copilot CLI only, public OSS input; no direct third-party endpoints, private logs, or credentials. No model substitution or retry. Local evidence only; not CI or publication clearance.