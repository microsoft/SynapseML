---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 5
timestamp: "2026-12-18T20:14:16Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "9f360588fdfd831497e1122623f0ceb3397ad3df51f833959671d69b5a98ec5c"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-5-gemini-4-neon-pr2997-p2.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected all 58 Part 2/3 files under `website/versioned_docs/version-1.2.1/` (from `Explore Algorithms/OpenAI/Durable AI results.md` through `Quick Examples/transformers/cognitive/_ContentUnderstanding.md`) and verified consistency with `docs/` sources, `website/versioned_docs/version-1.2.0/` baselines, and `website/versioned_sidebars/version-1.2.1-sidebars.json`.
- [x] Audited all 9 suites in `website/test/` (76 test cases across `dependencySecurity.test.js`, `documentationTable.test.js`, `guideExamples.test.js`, `installDocs.test.js`, `legacyMarkdownPreprocessor.test.js`, `notebookCode.test.js`, `quantileRegressionScalaDocs.test.js`, `rSetupDocs.test.js`, and `sarDocs.test.js`), `website/package.json`, `website/src/installArtifacts.js`, and `.github/workflows/website-deploy.yml`.
- [x] Audited Part 2/3 source-bound assertions in `website/test/guideExamples.test.js` (lines 49-201) against `website/versioned_docs/version-1.2.1/Overview.md`, `Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.md`, `Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md`, `Explore Algorithms/Regression/Quickstart - Data Cleaning.md` (lines 108-125), `Quick Examples/estimators/core/_Recommendation.md`, and `Quick Examples/transformers/cognitive/_ContentUnderstanding.md`.
- [x] Audited `website/test/installDocs.test.js` (lines 36-80, 287-354) and `scripts/release/test_*.py` against `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md` (lines 286-295), `website/versioned_docs/version-1.2.0/Get Started/Install SynapseML.md`, `website/versioned_docs/version-1.2.0/Reference/Docker Setup.md`, and `README.md` (lines 375-395).
- [x] Verified that observed pre-existing items (for example `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md` line 290 `../../Reference/R%20Setup` and `website/test/installDocs.test.js` line 322 `/SynapseMLExamplesv[0-9.]+\.dbc/`) match `version-1.2.0` baselines rather than newly introduced defects.

## Issues

### Issue 1: `checkFlightCategories` omits assertions for multi-column indexing, column drop, and transformed split usage
- **Severity**: Low
- **File**: `website/test/guideExamples.test.js`
- **Line(s)**: 169-178
- **Description**: `checkFlightCategories` verifies only `StringIndexer(...).fit(train)`, `handleInvalid="keep"`, `indexer.transform(train)`, `indexer.transform(test)`, and the absence of `.fit(test)` or `convertTo="toCategorical"`. It omits three contracts in `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` (lines 108-125): multi-column `inputCols` and `outputCols` arguments, `.drop(*categoricalCols)` on both transformed splits, and passing `trainCat` and `testCat` to `TrainRegressor(...).fit(trainCat)` and `model.transform(testCat)`.
- **Risk**: A regression removes `.drop(*categoricalCols)`, replaces multi-column `inputCols`/`outputCols` with one column, or fits and scores raw `train` and `test`, and the test still passes. Raw string columns then remain in `TrainRegressor` input or `TrainRegressor` ignores the fitted indexer.
- **Suggested Fix**: Assert `inputCols` and `outputCols` inside `fit[2]`, capture the transformed training and test variable names with `.drop(*categoricalCols)`, and assert that `TrainRegressor(...).fit(...)` and `model.transform(...)` use those transformed variables.

### Issue 2: `installDocs.test.js` omits Docker registry removal and reference-link assertions for `Get Started/Install SynapseML.md`
- **Severity**: Low
- **File**: `website/test/installDocs.test.js`
- **Line(s)**: 36-59, 308-354
- **Description**: The new Docker test (lines 36-59) checks `website/src/pages/index.js` and `Reference/Docker Setup.md`, but omits `Get Started/Install SynapseML.md` and `README.md`. The `installGuides` loop (lines 308-354) tests `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md`, but omits checks for removing `mcr.microsoft.com/mmlspark/release` and resolving the updated `../Reference/Docker%20Setup.md` and `../Reference/Developer%20Setup.md` links (lines 286-295 of that guide).
- **Risk**: A regression restores the retired `mcr.microsoft.com/mmlspark/release` command or breaks the `## Docker` and `## Building from source` relative links in `Install SynapseML.md`, and `installDocs.test.js` passes without failure.
- **Suggested Fix**: Add `assert.doesNotMatch(markdown, /mcr\.microsoft\.com\/mmlspark\/release/)` inside the `installGuides` loop (lines 308-354), and verify that the `## Docker` and `## Building from source` Markdown links in `docs/Get Started/Install SynapseML.md` and `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md` resolve to existing files.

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

## Driver resolution on `4a8d079cd33fc4579f1ade336fd37d27e2c4b85b`

The table test now renders the preview, archive and default links with
the same component and site configuration. It checks both languages.
The flight example test checks both indexer column lists, removal of the
original strings, and the encoded splits used for training and prediction.
The serving check rejects the removed forwarding options with either quote
style. The full preview suite passed all 77 tests without skips.

The installation test checks the source and archived Install
SynapseML pages for the removed Docker registry reference and verifies
the link to the Docker Setup guide. All 77 preview tests passed.
