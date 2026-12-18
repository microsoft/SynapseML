---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 5
timestamp: "2026-12-18T19:54:02Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "ae930fc95424d89fb52acdbaa81d17e454df0275f41febac0f7eec35161ee2b0"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-2-review-5-gemini-4-neon-pr2996-p1.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `website/src/theme/DocumentationTable/index.js` (lines 1-13) and `website/test/documentationTable.test.js` (lines 32-67) for archive link version selection, mock fidelity, and state-isolation assertions.
- [x] Inspected `website/test/guideExamples.test.js` (lines 35-200) against `docs/` and `website/versioned_docs/version-1.2.1/` for sidebar integrity, MLflow credential-free persistence (`checkMlflow`), retired `RecognizeText` removal (`checkApiGuides`), training-only category mapping (`checkFlightCategories`), and Spark Serving SSH removal.
- [x] Verified runtime API compatibility of documented examples in `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` (lines 96-108), `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/language/AnalyzeText.scala` (lines 156-220), `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/vision/ComputerVision.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`.
- [x] Inspected `website/test/installDocs.test.js` (lines 35-81) against `README.md`, `docs/Reference/Docker Setup.md`, `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/minimal/Dockerfile`, `tools/docker/demo/init_notebook.py`, `start`, and historical `.NET` guides.
- [x] Inspected `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala` (lines 20-26) for 1.2.1 test fixture updates; noted supplied validation evidence (76 website tests passed with zero skips, six release tests passed, category mapping ran on 3.5/4.0/4.1; no tests were executed during this read-only review).

## Issues

### Issue 1: `checkFlightCategories` does not verify dropped string columns or wired splits
- **Severity**: Medium
- **File**: `website/test/guideExamples.test.js`
- **Line(s)**: 169-178
- **Description**: `checkFlightCategories` checks `StringIndexer(...).fit(train)`, `handleInvalid="keep"`, and `.transform(train)` / `.transform(test)` calls in `Quickstart - Data Cleaning`. It does not assert multi-column `inputCols` and `outputCols` arguments on `StringIndexer`. It does not assert `.drop(*categoricalCols)` on both transformed splits. It does not assert that `TrainRegressor(...).fit(...)` and `model.transform(...)` receive the transformed splits instead of raw `train` and `test`. Its negative regex `convertTo=["']toCategorical["']` misses whitespace around `=` and `setConvertTo("toCategorical")`.
- **Risk**: A notebook regression that discards `indexer.transform(...)` or keeps raw string columns passes this test. In `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` (lines 97-107), `TrainRegressor` without `inputCols` featurizes every non-label column, so retaining raw string columns re-featurizes unmapped strings alongside the indices.
- **Suggested Fix**: Assert `inputCols` and `outputCols` inside `fit[2]`. Capture the assigned variables from `${indexer}.transform(train).drop(...)` and `${indexer}.transform(test).drop(...)`. Assert that `TrainRegressor(...).fit(...)` uses the transformed training variable and that `.transform(...)` uses the transformed test variable. Expand the negative regex to `convertTo\s*=\s*["']toCategorical["']|setConvertTo\(\s*["']toCategorical["']\s*\)`.

### Issue 2: Docker platform assertions omit `tools/docker/demo/README.md`, which lacks `--platform linux/amd64`
- **Severity**: Medium
- **File**: `website/test/installDocs.test.js`
- **Line(s)**: 35-58
- **Description**: The Docker test checks `--platform linux/amd64` on `docker build` and `docker run` and checks the ARM64 emulation note only in `docs/Reference/Docker Setup.md` and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md`. It omits `tools/docker/demo/README.md`, which this diff updates to `1.2.1` and which documents `docker build` (lines 19-22) and `docker run` (lines 30-35) for the same amd64-only `tools/docker/demo/Dockerfile` (hardcoding `openjdk-amd64` at line 10 and `Miniconda3-latest-Linux-x86_64.sh` at line 26). Because `tools/docker/demo/README.md` is untested, its commands still omit `--platform linux/amd64` and the ARM64 emulation note.
- **Risk**: Users who follow `tools/docker/demo/README.md` on ARM64 hosts run `docker build` and `docker run` without `--platform linux/amd64` and hit amd64 binary failures. Future Docker instruction drift in `tools/docker/demo/README.md` passes CI undetected.
- **Suggested Fix**: Add `--platform linux/amd64` to the `docker build` and `docker run` commands and add the ARM64 emulation note in `tools/docker/demo/README.md`. Include `read("tools", "docker", "demo", "README.md")` in the `installDocs.test.js` Docker command assertion loop.

### Issue 3: Recreating the VM sandbox per `links()` call disables `DocTable` isolation testing
- **Severity**: Low
- **File**: `website/test/documentationTable.test.js`
- **Line(s)**: 32-67
- **Description**: This diff moves `vm.runInNewContext(code, ...)` inside `links(extraProps = {}, activeVersion)`. Every `links()` call loads a new `DocTable` module instance in a separate sandbox. In `"a preview API table overrides both language links without changing other tables"` (lines 59-67), the second assertion on line 66 calls `links()` in a brand-new sandbox with `activeVersion = undefined` and inspects only `links()[0]`.
- **Risk**: The isolation test passes even if `DocTable` stores `docsVersion` in module-level state or mutates shared `siteConfig` data across renders. It also does not verify that a second table on the same `{name: "1.2.0"}` page retains `1.2.0` for both Python and Scala links.
- **Suggested Fix**: Load `DocumentationTable/index.js` once via `vm.runInNewContext` at module scope with a shared `siteConfig` object and a mutable `currentActiveVersion` variable read by the `useActiveVersion` mock. Update `currentActiveVersion` inside `links()`. In the isolation test, assert both Python and Scala links on a subsequent `links({}, {name: "1.2.0"})` call and an unversioned `links()` call against that same module instance.

### Issue 4: Spark Serving SSH regression test misses single-quoted options and five removed `forwarding.*` parameters
- **Severity**: Low
- **File**: `website/test/guideExamples.test.js`
- **Line(s)**: 194-197
- **Description**: The new Spark Serving test asserts `assert.doesNotMatch(guide, /forwarding\.keySas|GatewayPorts yes|\.option\("forwarding\.enabled"/i)`. This diff removes all six `forwarding.*` parameters (`forwarding.enabled`, `forwarding.username`, `forwarding.sshport`, `forwarding.sshHost`, `forwarding.keySas`, `forwarding.keyDir`) from the Parameters table and Databricks instructions in `docs/Deploy Models/Overview.md` (lines 176-189). The regex allows single-quoted `.option('forwarding.enabled'` and allows restoring five of the six deleted `forwarding.*` table rows.
- **Risk**: A documentation edit that reintroduces `forwarding.enabled` with single quotes or restores the removed `forwarding.enabled`, `forwarding.username`, `forwarding.sshport`, `forwarding.sshHost`, or `forwarding.keyDir` parameter rows passes this test.
- **Suggested Fix**: Replace the regex on line 196 with `/forwarding\.(?:enabled|username|sshport|sshHost|keySas|keyDir)|GatewayPorts\s+yes/i`.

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

## Driver resolution on `564addbc7ffd94eda151d7a3650926e4f5cfeeaf`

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
