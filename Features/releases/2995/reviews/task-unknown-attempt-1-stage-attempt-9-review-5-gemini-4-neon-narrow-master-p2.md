---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 9
round: 5
timestamp: "2026-12-17T08:52:45Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "9a4c83cdc0932cbe7e8084f5ae76dcb82a7fd80941cdccb8d089f299e126221b"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-9-review-5-gemini-4-neon-narrow-master-p2.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified all 37 Part 2/3 files under `website/versioned_docs/version-1.2.1/Explore Algorithms/` (`LightGBM`, `OpenAI`, `OpenCV`, `Other Algorithms`, `Regression`, `Responsible AI`, `Vowpal Wabbit`) against `docs/Explore Algorithms/`: all 9 Markdown guides match their sources, and all 28 notebook exports have valid frontmatter and 1:1 code-cell to code-fence counts.
- [x] Audited `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, `website/test/sarDocs.test.js`, `website/test/installDocs.test.js`, `website/test/legacyMarkdownPreprocessor.test.js`, and `tools/ci/tests/test_aiprompt_notebook.py` for coverage of the 37 Part 2/3 files.
- [x] Confirmed `website/test/guideExamples.test.js` (`checkApiGuides`, lines 115-144) tests both `docs` and `releaseDocs` (`version-1.2.1`) for `OpenAI/Quickstart - Understand and Search Forms.md`, `Regression/Quickstart - Data Cleaning.md`, `Regression/Quickstart - Train Regressor.md`, and `Other Algorithms/Cyber ML.md`, and verified `1.2.1` API URLs and zero stale `1.2.0`/`1.1.0`/`1.0.15`/`azureedge` references across Part 2/3.
- [x] Confirmed `website/test/guideExamples.test.js` (lines 80-92) omits `releaseDocs` verification for `website/versioned_docs/version-1.2.1/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md` (lines 30-31), and verified via search across `website/test/` and `tools/` that no other test asserts its coordinate or link.
- [x] Verified `tools/docgen/docgen/website_markdown.py` (`strip_html_styles`) output preservation on `Responsible AI/Quickstart - Snow Leopard Detection.md` (Python `<style>` literal preserved; `<img>` inline `style` attributes stripped), `Responsible AI/Explanation Dashboard.md`, `Responsible AI/Tabular Explainers.md`, and `Regression/Quickstart - Vowpal Wabbit and LightGBM.md`, plus `website/legacyMarkdownPreprocessor.js` coverage for `LightGBM/Overview.md` and `Responsible AI/PDP and ICE Explainers.md`.
- [x] Reviewed supplied validation evidence (62 Node 24 PR-preview tests passed with 0 skips; 127-page notebook export confirmed on unchanged upstream docgen; 111 pipeline/SBT checks and 12 offline release tests passed); no commands were executed in this read-only review.

## Issues

### Issue 1: Published anomalous-access guide lacks `releaseDocs` test coverage
- **Severity**: Low
- **File**: website/test/guideExamples.test.js
- **Line(s)**: 80-92
- **Description**: The test `anomalous access uses the matching Spark artifact and links to other runtimes` reads only the source notebook at `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`. It does not inspect the published snapshot at `website/versioned_docs/version-1.2.1/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md` (lines 30-31). By contrast, `checkApiGuides` (lines 115-144) and the overview link test (lines 44-66) in the same file verify both `docs` and `releaseDocs`.
- **Risk**: The test suite passes even when the published versioned snapshot contains a stale Maven coordinate (as happened with `1.1.0` in `version-1.2.0`), a mismatched Spark or Scala runtime label, or a broken relative link to `Install SynapseML.md`. A Docusaurus build does not detect stale Maven coordinates in prose.
- **Suggested Fix**: Run the anomalous-access assertions against both `docs` and `releaseDocs`, following the `checkApiGuides` pattern. Read the exported Markdown file from `releaseDocs` and verify that its Maven coordinate matches `spark35.coordinate`, its runtime matches `spark35`, and its relative link resolves to an existing `${installId}.md` file under each root.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending