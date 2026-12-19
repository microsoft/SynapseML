---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 17
round: 5
timestamp: "2026-12-18T20:54:08Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "9c4084172e15a523391f862ed5f9c93f522e352f1ef62b0898040396e7236aa8"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-17-review-5-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited UID default codegen and runtime test coverage across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala` (line 50), `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala` (lines 16-22), `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 112-185, 342-353, 506-532), `core/src/main/python/synapse/ml/core/schema/Utils.py` (lines 190-227), `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` (lines 20-36), and `core/src/test/python/synapsemltest/featurize/test_featurize.py` (lines 20-72); verified positive, negative, stub, copy, `setParams`, `clear`, `fit`, `_from_java`, and save/load assertions.
- [x] Audited Fabric snapshot isolation and `InternalCompat` Python wheel tests in `project/ReleaseVersion.scala` (lines 11-21), `scripts/release/test_release_version.py` (lines 95-114), `pipeline.yaml`, and `tools/ci/tests/test_pipeline_yaml.py` (lines 487-501, 955-1065, 1091-1169, 1203-1267); verified live bash/Python execution tests cover empty/invalid IDs, 0/1/2/directory wheel cases, version-format parsing, stale-version rejection, and `Utils.py` byte verification.
- [x] Audited Markdown HTML style-stripping coverage in `tools/docgen/docgen/website_markdown.py` (lines 1-109), `tools/ci/tests/test_website_doctest.py` (lines 20-133), and `website/test/notebookCode.test.js` (lines 28-68); verified fence, list, blockquote, escape, inline code, multiline raw HTML/comment/`<style>`, unquoted/quoted/uppercase attribute, `markdown=False`, and `WebsiteChannel.process` end-to-end assertions.
- [x] Audited Docusaurus component and documentation test suites in `website/src/theme/DocumentationTable/index.js`, `website/test/documentationTable.test.js` (lines 1-85), `website/test/guideExamples.test.js` (lines 1-207), `website/test/installDocs.test.js` (lines 34-92, 298-385, 425-512), `docs/Reference/Developer Setup.md` (lines 170-260), and `website/versioned_docs/version-1.2.1/Reference/Developer Setup.md` (lines 170-260); identified one missing source-copy check in `website/test/installDocs.test.js`.
- [ ] Local test execution skipped (read-only review mode; verified via source/test inspection and supplied validation evidence only).

## Issues

### Issue 1: Developer Setup test omits source docs/ copy
- **Severity**: Low
- **File**: website/test/installDocs.test.js
- **Line(s)**: 57-66
- **Description**: The test `"the shared PySpark build guide covers local Ivy and Maven artifacts"` reads only `website/versioned_docs/version-${currentVersion}/Reference/Developer Setup.md`. It omits `docs/Reference/Developer Setup.md`, which this change also updates. Every other guide test in `website/test/installDocs.test.js` and `website/test/guideExamples.test.js` validates both `docs/` and `website/versioned_docs/version-${currentVersion}/`.
- **Risk**: Docusaurus publishes `docs/Reference/Developer Setup.md` under `/docs/next/` and copies it into future release snapshots. Also, `docs/Get Started/Install SynapseML.md` links directly to `../Reference/Developer%20Setup.md`. Regressions in `docs/Reference/Developer Setup.md`, such as removed `publishM2` or Maven steps, pass the test suite without detection.
- **Suggested Fix**: Loop over `["docs", \`website/versioned_docs/version-${currentVersion}\`]` in `website/test/installDocs.test.js` lines 57-66 and run the PySpark build assertions against both copies of `Reference/Developer Setup.md`. Include the guide path in assertion failure messages.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution on `0dea611eaf89c09d4d1ddcb0aec650aee5f15da7`

The developer setup tests now cover both the source and the versioned guides. They check the Ivy and Maven commands and the Fabric policy for each runtime. All 78 website tests passed without skips.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
