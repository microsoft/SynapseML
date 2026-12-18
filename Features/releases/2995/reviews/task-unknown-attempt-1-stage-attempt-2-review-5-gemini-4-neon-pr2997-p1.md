---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 5
timestamp: "2026-12-18T19:55:13Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "d30eaa47462f0c7a6fa7e2fafcaa551ddcd5da703074d492725c83aa39f36805"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-5-gemini-4-neon-pr2997-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `website/src/theme/DocumentationTable/index.js` and `website/test/documentationTable.test.js` (lines 1-76) for archive version link selection, mock adequacy, and sibling table isolation.
- [x] Inspected `website/test/installDocs.test.js` (lines 1-95), `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md` (lines 1-46), `tools/docker/demo/Dockerfile`, and `README.md` for Docker, `.NET`, and Binder test coverage.
- [x] Inspected `website/test/guideExamples.test.js` (lines 1-210), `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` (lines 95-115) for training-only category mapping coverage.
- [x] Inspected `docs/Use with MLFlow/Overview.md`, `docs/Deploy Models/Overview.md`, `docs/Explore Algorithms/AI Services/Overview.ipynb`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala` against `checkMlflow`, `checkApiGuides`, `checkContentUnderstanding`, and the Spark Serving test in `website/test/guideExamples.test.js`.
- [x] Inspected `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` (lines 15-35) for version update consistency (`1.2.1`).
- [ ] Local test execution was not run in this read-only review lens; relied on source inspection and supplied validation evidence (76 website tests, 6 release tests, and category mapping checks on Spark 3.5/4.0/4.1; current-head CI and owner acceptance remain required).

## Issues

### Issue 1: Docker setup test omits `tools/docker/demo/README.md`
- **Severity**: Medium
- **File**: `website/test/installDocs.test.js`
- **Line(s)**: 44-57 (and `tools/docker/demo/README.md`: 17-39)
- **Description**: `website/test/installDocs.test.js` checks `--platform linux/amd64` on `docker build` and `docker run` and an ARM64 emulation note only in `docs/Reference/Docker Setup.md` and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`. This diff also updates `tools/docker/demo/README.md` to `1.2.1`, but the test loop excludes that file. `tools/docker/demo/README.md` omits `--platform linux/amd64` from both Docker commands and omits the ARM64 emulation note for `tools/docker/demo/Dockerfile`, which installs `Miniconda3-latest-Linux-x86_64.sh` and sets `JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-amd64`.
- **Risk**: ARM64 users follow `tools/docker/demo/README.md`, run native-architecture builds or containers against x86-64 binaries, and fail while the website tests pass.
- **Suggested Fix**: Add `read("tools", "docker", "demo", "README.md")` to the Docker guide loop in `website/test/installDocs.test.js`. Add `--platform linux/amd64` to the `docker build` and `docker run` commands and document the ARM64 emulation requirement in `tools/docker/demo/README.md`.

### Issue 2: `documentationTable.test.js` isolates each render in a fresh VM context
- **Severity**: Low
- **File**: `website/test/documentationTable.test.js`
- **Line(s)**: 32-51, 68-76
- **Description**: `links()` calls `vm.runInNewContext(code, ...)` on every invocation. In `"a preview API table overrides both language links without changing other tables"`, the second `links()` call on line 75 loads a brand-new module instance instead of reusing the `DocTable` module from line 70. Line 75 also omits `{name: "1.2.0"}` and checks only the unversioned `1.1.3` fallback instead of a second table on the same `1.2.0` archive page.
- **Risk**: The test misses module-level state mutation across renders and does not verify version isolation between sibling tables on an archive page.
- **Suggested Fix**: Call `vm.runInNewContext(code, ...)` once at module load with a mutable `currentActiveVersion` variable that `useActiveVersion` returns. Update `links()` to set `currentActiveVersion` before rendering. On line 75, assert that `links({}, {name: "1.2.0"})` returns `/docs/1.2.0/pyspark/` and `/docs/1.2.0/scala/` links.

### Issue 3: `checkFlightCategories` omits multi-column, column-drop, and model-input assertions
- **Severity**: Low
- **File**: `website/test/guideExamples.test.js`
- **Line(s)**: 169-178
- **Description**: `checkFlightCategories` checks `StringIndexer(...).fit(train)` with `handleInvalid="keep"` and checks that `${fit[1]}.transform(train)` and `${fit[1]}.transform(test)` appear in code. It does not check `inputCols` or `outputCols` in `fit[2]`, although line 172 claims to verify a multi-column indexer. It does not check `.drop(*categoricalCols)` on the transformed splits or check that `TrainRegressor(...).fit(...)` and `model.transform(...)` use the transformed DataFrames instead of raw `train` and `test`. Line 177 also checks `convertTo=["']toCategorical["']` without allowing whitespace around `=`.
- **Risk**: Removing `.drop(*categoricalCols)` or passing raw `train` and `test` causes `TrainRegressor` (`core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala`, lines 98-107) to featurize raw string columns directly while `checkFlightCategories` still passes.
- **Suggested Fix**: Assert `inputCols` and `outputCols` inside `fit[2]`. Match the variables that receive `${fit[1]}.transform(train).drop(` and `${fit[1]}.transform(test).drop(`, and assert that `TrainRegressor(...).fit(...)` and `model.transform(...)` use those variables. Replace `convertTo=` on line 177 with `convertTo\s*=\s*`.

### Issue 4: Binder test slices `README.md` without validating `indexOf` bounds
- **Severity**: Low
- **File**: `website/test/installDocs.test.js`
- **Line(s)**: 70-81
- **Description**: Line 72 slices `README.md` with `readme.slice(readme.indexOf("| Binder"), readme.indexOf("<details"))` and never validates either index. When `<details` is absent from `README.md`, `indexOf("<details")` returns `-1`, and `slice(start, -1)` captures almost the entire file instead of the Binder section.
- **Risk**: Deleting or moving the Binder note causes a false pass when `%pip install` and `LightGBMRegressor` appear later in `README.md`.
- **Suggested Fix**: Store `start = readme.indexOf("| Binder")` and `end = readme.indexOf("<details", start)`. Assert `start !== -1` and `end > start` before calling `readme.slice(start, end)`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution on `4a8d079cd33fc4579f1ade336fd37d27e2c4b85b`

The demo image needs the x86-64 Miniconda installer and Java directory.
`tools/docker/demo/README.md` now specifies `--platform linux/amd64` for
both commands and explains ARM64 emulation. The additional README check in
`website/test/installDocs.test.js` failed before the change.
The full preview suite passed all 77 tests without skips.

The table test now renders the preview, archive and default links with
the same component and site configuration. It checks both languages.
The flight example test checks both indexer column lists, removal of the
original strings, and the encoded splits used for training and prediction.
The serving check rejects the removed forwarding options with either quote
style. The full preview suite passed all 77 tests without skips.

The Binder test now checks that the heading exists and that the next
details section follows it before checking the installation instructions.
