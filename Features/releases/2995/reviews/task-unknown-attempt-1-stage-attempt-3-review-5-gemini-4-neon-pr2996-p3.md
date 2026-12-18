---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 5
timestamp: "2026-12-18T21:17:11Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "f6a593ae1ac8bc5f33de7d29719d5b5e673fe5d06ea5c30103a82abbd6b1dd38"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-5-gemini-4-neon-pr2996-p3.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `website/versions.json` and `website/versioned_sidebars/version-1.2.1-sidebars.json` against `website/test/installDocs.test.js` (lines 97-101, 103-122, 198-246) and `website/test/guideExamples.test.js` (lines 48-60); confirmed version head, publication-lock preview/deploy negative tests, and sidebar doc-ID existence checks cover all sidebar entries.
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, `Dotnet Setup.md`, `Quickstart - LightGBM in Dotnet.md`, and `R Setup.md` against `website/test/installDocs.test.js` (lines 33-57, 69-77, 88-91, 318-373) and `website/test/rSetupDocs.test.js`; confirmed assertions cover `linux/amd64` Docker build/run and ARM64 emulation, historical `.NET` cautions, source-built `R` setup, and all three runtime Maven coordinates.
- [x] Inspected `website/versioned_docs/version-1.2.1/Use with MLFlow/Overview.md`, `Autologging.md`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala` against `website/test/guideExamples.test.js` (`checkMlflow`, lines 118-137); confirmed credential-free LightGBM persistence checks, in-memory `AnalyzeText` scoring assertions, and Python syntax compilation coverage.
- [x] Inspected `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` against `docs/Reference/Developer Setup.md`, `website/versioned_docs/version-1.2.0/Reference/Developer Setup.md`, `website/test/installDocs.test.js` (lines 59-67), and `tools/ci/tests/test_pipeline_yaml.py`; confirmed local Ivy/Maven assertions exist while the shared Fabric E2E policy on lines 80-83 lacks test coverage.
- [x] Inspected all 17 `website/versioned_docs/version-1.2.1/Quick Examples/transformers/` files against `docs/` and `website/versioned_docs/version-1.2.0/`, plus `website/test/documentationTable.test.js`, `website/doctest.py`, and `tools/ci/tests/test_website_doctest.py`; confirmed all imported partials exist and remaining differences match pre-existing `docs/` content (`sys.env(...)` Scala fixes).

## Issues

### Issue 1: Shared 1.2.1 Developer Setup Fabric E2E policy lacks test coverage
- **Severity**: Low
- **File**: website/versioned_docs/version-1.2.1/Reference/Developer Setup.md
- **Line(s)**: 80-83
- **Description**: `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` diverges from the Spark 4.0 `docs/Reference/Developer Setup.md` in two shared sections: local PySpark publishing (lines 185-193) and Fabric E2E policy (lines 80-83). The test in `website/test/installDocs.test.js` (lines 59-67) verifies only the local PySpark Ivy and Maven instructions. No test verifies the shared Fabric E2E wording on lines 80-83 or rejects the Spark 4.0 branch-local wording `"Fabric E2E is disabled on this branch"`.
- **Risk**: A future snapshot refresh or merge from `docs/Reference/Developer Setup.md` overwrites lines 80-83 without failing the website test suite. Readers on `master` and `spark4.1` then receive branch-local Spark 4.0 wording, or Spark 4.0 readers lose the Fabric E2E exclusion note.
- **Suggested Fix**: Extract the `"### Fabric test workspace cleanup"` section in `website/test/installDocs.test.js` (lines 59-67) or add a companion test for `website/versioned_docs/version-${currentVersion}/Reference/Developer Setup.md`. Assert that the section matches `/Spark 4\.0 disables Fabric E2E/` and references both `` `master` `` and `` `spark4.1` ``. Assert that the section does not match `/disabled on this branch/i`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `dc51419e546ef6bfc4a0c5de1d2413d2365707d9`

Fixed in `website/test/installDocs.test.js`. The test scopes its checks
to the shared Developer Setup guide's Fabric cleanup section. It requires
the Spark 4.0 exclusion and both `master` and `spark4.1`, and rejects the
branch-local phrase 'disabled on this branch'. The preview suite passed
77 tests with no failures, cancellations or skips (`guide-fabric-site.log`).
