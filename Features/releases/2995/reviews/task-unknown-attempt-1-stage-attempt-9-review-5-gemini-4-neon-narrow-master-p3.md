---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 9
round: 5
timestamp: "2026-12-17T09:00:56Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "73b1752110591a36ea85e3ea3dcbad4b4e95c7bec5dc6fbe2598eb5cebe24b63"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-9-review-5-gemini-4-neon-narrow-master-p3.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Part 3/3 release snapshot files (`website/versions.json`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, and 52 pages under `website/versioned_docs/version-1.2.1/`) alongside `docs/` sources and `website/versioned_docs/version-1.2.0/` baselines.
- [x] Verified all 127 `.md` files in `website/versioned_docs/version-1.2.1/` correspond to the 127 `.md`/`.ipynb` sources in `docs/`, and confirmed code/markdown preservation on the 5 Part 3/3 notebook exports against `tools/docgen/docgen/channels.py` and `website_markdown.py`.
- [x] Audited all 9 Node test suites in `website/test/` (`installDocs.test.js`, `guideExamples.test.js`, `rSetupDocs.test.js`, `notebookCode.test.js`, `quantileRegressionScalaDocs.test.js`, `sarDocs.test.js`, `documentationTable.test.js`, `legacyMarkdownPreprocessor.test.js`, `dependencySecurity.test.js`) and `website/test/published-spark-ports.lock` against the supplied 62-test PR-preview validation evidence.
- [x] Confirmed `website/test/installDocs.test.js` and `website/test/rSetupDocs.test.js` cover `website/versions.json`, `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`, `website/versioned_docs/version-1.2.1/Reference/R Setup.md`, and the `docker build`/`docker run --pull=never` commands in `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`.
- [x] Verified via `website/versioned_docs/version-1.2.0/` comparison that `_Recommendation.md` (`jaccard`), `Use with MLFlow/Overview.md` (removed `\u00a0`), `_ContentUnderstanding.md` (removed snapshot `docsVersion` and commit-pinned `sourceLink`), `Reference/Dotnet Setup.md`, and `Reference/Quickstart - LightGBM in Dotnet.md` all changed in `version-1.2.1` without release-snapshot coverage in `website/test/`.
- [x] Verified `website/test/notebookCode.test.js` intentionally targets generated `website/docs` (`next`) rather than frozen `website/versioned_docs/version-${version}` to avoid false post-release drift failures when `docs/**/*.ipynb` evolves on `master`.

## Issues

### Issue 1: Release snapshot skips regression tests for three corrected guides
- **Severity**: Medium
- **File**: website/test/guideExamples.test.js
- **Line(s)**: 89-108, 139-146
- **Description**: `website/test/guideExamples.test.js` defines `releaseDocs` for `website/versioned_docs/version-${version}` (line 21) and validates both `docs` and `releaseDocs` for `Overview.md` links (lines 43-65) and API links (lines 136-137). However, the SAR similarity test (lines 89-97), the MLflow Python compilation test (lines 99-108), and the Content Understanding `DocTable` test (lines 139-146) call `read(...)` (lines 32-34), which reads only `docs/`. These three tests skip the new `website/versioned_docs/version-1.2.1/` snapshot even though Part 3/3 ships all three fixes relative to `version-1.2.0` (`jaccard` in `Quick Examples/estimators/core/_Recommendation.md`, removed non-breaking spaces in `Use with MLFlow/Overview.md`, and removed `docsVersion="1.1.3-328-9964d523-SNAPSHOT"` plus commit-pinned `sourceLink` in `Quick Examples/transformers/cognitive/_ContentUnderstanding.md`).
- **Risk**: `website/versions.json` promotes `1.2.1` to the default documentation release. A regression or stale re-snapshot in `website/versioned_docs/version-1.2.1/` or a future release snapshot delivers invalid SAR parameters, non-compiling MLflow Python snippets, or snapshot/commit-pinned Content Understanding API links to default `/docs/` readers while `website/test/guideExamples.test.js` passes.
- **Suggested Fix**: Run the SAR similarity test, the MLflow Python compilation test, and the Content Understanding `DocTable` test against both `docs` and `releaseDocs` in `website/test/guideExamples.test.js`.

### Issue 2: Rewritten historical .NET pages and versioned Docker guide lack release-version and regression tests
- **Severity**: Low
- **File**: website/test/installDocs.test.js
- **Line(s)**: 34-50, 302-389
- **Description**: Part 3/3 publishes `website/versioned_docs/version-1.2.1/Reference/Dotnet Setup.md` (line 11) and `website/versioned_docs/version-1.2.1/Reference/Quickstart - LightGBM in Dotnet.md` (line 8) as rewritten historical caution pages that replace the `1.2.0` NuGet guides and embed `SynapseML 1.2.1`. No test in `website/test/` reads either file. In addition, the Docker test in `website/test/installDocs.test.js` (lines 34-50) checks `docker build` and `docker run --pull=never` in `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, but omits assertions for its embedded `SynapseML 1.2.1` string (line 14) and for the absence of `mcr.microsoft.com/mmlspark/release` inside the guide itself.
- **Risk**: Both `.NET` pages remain reachable through redirects in `website/docusaurus.config.js`. Future edits or release bumps leave stale version strings, reintroduce unpublished `dotnet add package SynapseML.*` or `synapsemlnuget` commands, or reintroduce legacy registry instructions in `Reference/Docker Setup.md` without failing `website/test/installDocs.test.js`.
- **Suggested Fix**: Add assertions in `website/test/installDocs.test.js` for `docs/` and `website/versioned_docs/version-${currentVersion}/` that verify `SynapseML ${currentVersion}` and reject `dotnet add package SynapseML` and `synapsemlnuget` in both historical `.NET` guides. Extend the Docker guide check to verify `SynapseML ${currentVersion}` and reject `mcr.microsoft.com/mmlspark/release` in `Reference/Docker Setup.md`.

### Issue 3: Versioned release sidebar has no unit test coverage
- **Severity**: Low
- **File**: website/test/guideExamples.test.js
- **Line(s)**: 43-45
- **Description**: Part 3/3 introduces `website/versioned_sidebars/version-1.2.1-sidebars.json` for the default published release. In `website/test/guideExamples.test.js`, the test `the overview button and text link resolve within each docs version` checks `Get Started/Install SynapseML` only in `website/sidebars.js` (`next`), not in `website/versioned_sidebars/version-${version}-sidebars.json`. No test in `website/test/` loads `website/versioned_sidebars/version-${version}-sidebars.json`.
- **Risk**: Omitting or misnaming a required navigation item in `website/versioned_sidebars/version-${version}-sidebars.json` passes the Node test suite and degrades navigation for default `/docs/` visitors unless a separate full Docusaurus build detects an invalid document ID.
- **Suggested Fix**: Load `website/versioned_sidebars/version-${version}-sidebars.json` in `website/test/guideExamples.test.js` and assert that it includes `Get Started/Install SynapseML` and that every listed document ID resolves to a Markdown file in `releaseDocs`.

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

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending