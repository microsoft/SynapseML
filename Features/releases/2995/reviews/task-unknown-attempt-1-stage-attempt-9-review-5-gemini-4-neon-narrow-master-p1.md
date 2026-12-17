---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 9
round: 5
timestamp: "2026-12-17T08:51:46Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "7deb9c088fc8158a5ab25f6ab95d7ce2b96980f75989ba2ad0b37150112cba53"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-9-review-5-gemini-4-neon-narrow-master-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala` and `scripts/release/test_release_version.py` (lines 95-116): verified assertions for valid `SYNAPSEML_FABRIC_SNAPSHOT_ID` formats, 17 malformed inputs, `SYNAPSEML_RELEASE_TAG` precedence, `BuildUtils.pythonizedVersion`, and `ReleaseVersion.mayOverwrite` (12 offline release tests reported passing in supplied validation evidence).
- [x] Inspected `pipeline.yaml` (lines 585-765) and `tools/ci/tests/test_pipeline_yaml.py` (lines 485-499, 719-724, 961-1064): verified `SYNAPSEML_FABRIC_SNAPSHOT_ID` job-level scoping, absence from `templates/`, and Bash execution tests of `Collect Fabric E2E evidence` across set, empty, and unset snapshot IDs and all exit-code combinations (111 pipeline/SBT checks reported passing in supplied validation evidence).
- [x] Inspected `website/test/installDocs.test.js` (lines 34-49), `website/src/pages/index.js`, `docs/Reference/Docker Setup.md`, and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`: verified Docker tab route checks, negative checks for legacy registry links, and coverage of both `docs/` and `website/versioned_docs/version-1.2.1/`.
- [x] Inspected `website/test/guideExamples.test.js` (lines 1-148) against `docs/` and `website/versioned_docs/version-1.2.1/`: verified dual-tree coverage for `Overview.md` and the five API-link guides, and found missing `releaseDocs` coverage in four new guide tests (62 Node 24 PR-preview tests reported passing in supplied validation evidence).
- [x] Inspected `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` (lines 23-25), `website/test/sarDocs.test.js`, `website/sidebars.js`, and `website/versioned_sidebars/version-1.2.1-sidebars.json`: verified version fixture updates and confirmed no other test suite covers the four omitted `version-1.2.1` pages.

## Issues

### Issue 1: Four guide regression tests omit the published releaseDocs snapshot
- **Severity**: Medium
- **File**: website/test/guideExamples.test.js
- **Line(s)**: 78-109, 139-147
- **Description**: Four new tests in `website/test/guideExamples.test.js` read only source files under `docs/` and omit the published release tree `releaseDocs` (`website/versioned_docs/version-${version}/`). The untested release files are `Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md` (lines 78-90), `Quick Examples/estimators/core/_Recommendation.md` (lines 92-99), `Use with MLFlow/Overview.md` (lines 101-109), and `Quick Examples/transformers/cognitive/_ContentUnderstanding.md` (lines 139-147). In contrast, the `Overview.md` test (lines 43-65), `checkApiGuides` (lines 111-137), and the Docker guide test in `website/test/installDocs.test.js` (lines 34-49) verify both `docs/` and `releaseDocs`. No other test in `website/test/` inspects these four published files.
- **Risk**: Docusaurus serves `website/versioned_docs/version-${version}/` as the default site version. When the published snapshot diverges from `docs/` during docgen export, a version bump, or a partial cherry-pick, these four tests pass while the default site publishes wrong Spark coordinates, the broken SAR similarity string, non-compiling MLflow code blocks, or a snapshot-pinned `DocTable`.
- **Suggested Fix**: Parameterize `read(file, root = docs)` and add a helper that reads `.ipynb` in `docs/` and `.md` in `releaseDocs`, matching `checkApiGuides` (lines 112-114). Run the anomalous access, SAR, MLflow, and Content Understanding tests against both `docs` and `releaseDocs`, and resolve the anomalous access install link against each root directory.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending