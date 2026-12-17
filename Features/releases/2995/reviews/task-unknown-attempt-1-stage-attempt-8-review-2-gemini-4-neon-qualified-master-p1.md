---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 2
timestamp: "2026-12-17T08:06:26Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "3bdb387bf93d326979828140980ea1c2183330ef386f2ddbce8fddf3c9c6c5fd"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-2-gemini-4-neon-qualified-master-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited Fabric E2E snapshot isolation across `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `project/BlobMavenPlugin.scala`, `pipeline.yaml`, `templates/publish.yml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`; confirmed fail-closed `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation, `SYNAPSEML_RELEASE_TAG` precedence, PEP 440/R/Maven compatibility, and job-local scoping to `FabricE2E`.
- [x] Audited notebook Markdown and HTML style stripping across `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`; confirmed clean separation of `strip_notebook_html_styles`, CommonMark block/fence/inline-code handling, JSX `style={{...}}` preservation, and nbconvert-aligned raw cell filtering.
- [x] Audited release version configuration and automation contracts across `README.md`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/versions.json`, `scripts/bump-version.py`, `scripts/release/bootstrap_release.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `start`, `tools/docker/**`, and `tools/helm/zeppelin/zeppelin-env.sh`; confirmed consistent `1.2.1` coordinates and preserved `bump-version.py`/`bootstrap_release.py` anchors in `website/docusaurus.config.js`.
- [x] Audited landing-page routing, documentation fixes, and test suites across `website/src/pages/index.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `docs/Quick Examples/estimators/core/_Recommendation.md`, `docs/Use with MLFlow/Overview.md`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and Part 1/3 `website/versioned_docs/version-1.2.1/` pages; identified the Docker tab `docs/next/` routing deviation.

## Issues

### Issue 1: Docker installation tab routes to unreleased next docs instead of release docs
- **Severity**: Low
- **File**: website/src/pages/index.js
- **Line(s)**: 448 (and website/test/installDocs.test.js lines 41-45)
- **Description**: The Docker tab in the release installation section of `website/src/pages/index.js` links to `useBaseUrl("docs/next/Reference/Docker%20Setup")` instead of `useBaseUrl("docs/Reference/Docker%20Setup")`. All other release links on the landing page, navbar, footer, and versioned `Install SynapseML` guide target the default release docs (`/docs/...`). Only the explicit `master` snapshot notice on line 303 targets `docs/next/`. In this release candidate, `website/versions.json` sets `1.2.1` as the default docs version, `website/versioned_sidebars/version-1.2.1-sidebars.json` registers `Reference/Docker Setup`, and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` matches `docs/Reference/Docker Setup.md`. The new test in `website/test/installDocs.test.js` (lines 41-45) also locks the tab to `docs/next/` and reads only `docs/` instead of also checking `website/versioned_docs/version-${currentVersion}/` like the sibling install-doc tests.
- **Risk**: Users who click the Docker link from the release installation tabs enter the unreleased `Next` documentation tree. Docusaurus displays the unreleased-version warning banner and keeps follow-up relative links under `/docs/next/`. Future edits to `docs/Reference/Docker Setup.md` on `master` also expose unreleased instructions through the landing page while sibling tabs display the published release.
- **Suggested Fix**: Change line 448 in `website/src/pages/index.js` to `useBaseUrl("docs/Reference/Docker%20Setup")`. Update the Docker tab test in `website/test/installDocs.test.js` (lines 36-46) to match `useBaseUrl("docs/...")` without `next/` and assert the local build and `--pull=never` instructions in both `docs/Reference/Docker Setup.md` and `website/versioned_docs/version-${currentVersion}/Reference/Docker Setup.md`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending