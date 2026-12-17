---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 5
timestamp: "2026-12-17T08:07:30Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "2e6c0707f4e7da1aa6b59d10a83c51f65d55d0d2691144ef235c0becf790ed0d"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-5-gemini-4-neon-qualified-master-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `project/ReleaseVersion.scala`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `templates/publish.yml`, and `scripts/release/test_release_version.py`; verified valid, invalid, precedence, `pythonizedVersion`, and `mayOverwrite("maven", ...)` coverage for `SYNAPSEML_FABRIC_SNAPSHOT_ID`.
- [x] Inspected `pipeline.yaml` (lines 590-770, 1755-1800) and `tools/ci/tests/test_pipeline_yaml.py` (lines 487-501, 710-730, 958-1052, 1715-1755); verified job-variable isolation checks, template scans, and parametrized Bash metadata collection across `"123-2"`, `""`, and unset `SYNAPSEML_FABRIC_SNAPSHOT_ID`.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`; mapped every branch of `_strip_markdown_html_styles`, `_strip_field`, `strip_notebook_html_styles`, and `WebsiteChannel.process` against the unit and end-to-end tests.
- [x] Inspected `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, and updated source and `website/versioned_docs/version-1.2.1/` guides.
- [x] Reviewed caller-supplied local validation evidence (61 Node 24 PR-preview tests, 111 pipeline/SBT checks, 12 offline release tests, 41 docgen tests); no commands or tests were executed during this read-only review.

## Issues

### Issue 1: Untested raw_html blockquote-exit path omits flush() and corrupts HTML
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`
- **Line(s)**: `170-173` (`website_markdown.py`), `196-239` (`test_website_doctest.py`)
- **Description**: `_strip_markdown_html_styles` sets `raw_html = None` on `q_depth < html_q` without calling `flush()` or setting `can_start_indented = True`. No test in `tools/ci/tests/test_website_doctest.py` executes this branch. When a blockquoted `<style>` or `<!--` block ends at a blockquote exit and a matching `</style>` or `-->` appears later in the document, `_MARKDOWN_INLINE` matches across the un-flushed `pending` buffer.
- **Risk**: The sanitizer deletes rendered Markdown between the blockquote exit and a later `</style>` tag. For `<!--`, the sanitizer leaves raw `style` attributes on intervening HTML tags and breaks MDX compilation. The sanitizer also misclassifies an indented code block immediately after the blockquote exit as prose HTML when a paragraph precedes the blockquoted raw HTML block.
- **Suggested Fix**: Call `flush()`, set `raw_html = None`, and set `can_start_indented = True` inside the `if q_depth < html_q:` branch in `tools/docgen/docgen/website_markdown.py`. Add regression tests in `tools/ci/tests/test_website_doctest.py` covering blockquoted `<style>` and `<!--` blocks that exit the blockquote before a later closing tag or an indented code block.

### Issue 2: New CommonMark block-state branches in website_markdown.py lack test coverage
- **Severity**: Low
- **File**: `tools/ci/tests/test_website_doctest.py`, `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: `101-351` (`test_website_doctest.py`), `148-150, 208-209, 214-221, 226-241, 248-257, 268-293, 309-316` (`website_markdown.py`)
- **Description**: `tools/docgen/docgen/website_markdown.py` adds dedicated CommonMark block-state branches that no test in `tools/ci/tests/test_website_doctest.py` exercises. Untested paths include blank lines inside list-indented fences (lines 148-150), thematic breaks and ATX headings (lines 208-209 and 268-272), ordered-list paragraph interruption (lines 214-221), empty list items (lines 226-232 and 248-251), list items starting with five or more spaces (lines 233-241 and 253-257), and single-line or unclosed `<style>`/`<!--` blocks in Markdown mode (lines 276-293). In addition, `test_strip_notebook_html_styles_sanitizes_supported_cells_and_outputs` passes list-form `source` only to `text/html` (`markdown=False`) and skips list-form `source` for Markdown cells and `text/markdown` outputs (`markdown=True`).
- **Risk**: Regressions in these block-state transitions or list-form Markdown cells pass the test suite without failure. Broken transitions strip `style=` inside code samples or leave raw HTML styles in generated website pages.
- **Suggested Fix**: Add test cases in `tools/ci/tests/test_website_doctest.py` covering a blank line inside a list-indented fence, a thematic break (`- - -`) and ATX heading before indented code, `1.` versus `2.` interrupting a paragraph, an empty list item (`-`) before indented HTML and code, a list item with five leading spaces (`-     <img style="width: 50%"/>`), single-line `<style>...</style>` and unclosed `<style>`/`<!--` in Markdown mode, and a list-form `source` in a Markdown cell.

### Issue 3: guideExamples.test.js skips committed versioned_docs pages and two updated API-link guides
- **Severity**: Medium
- **File**: `website/test/guideExamples.test.js`
- **Line(s)**: `43-66, 79-145`
- **Description**: Every file-based test in `website/test/guideExamples.test.js` reads only under `docs/` and skips the committed snapshot under `website/versioned_docs/version-${version}/`. Docusaurus serves `website/versioned_docs/version-1.2.1/` as the default published version. The test `'the overview button and text link resolve within each docs version'` (lines 43-66) loops over `versioned_docs/version-${version}` using `button.url` from `docs/Overview.md` and a synthetic `sourceToPermalink` map. It never reads `website/versioned_docs/version-${version}/Overview.md` or verifies that `website/versioned_docs/version-${version}/Get Started/Install SynapseML.md` exists. In addition, `'guide API links use the release and point to the corresponding Python symbols'` (lines 114-135) omits `docs/Explore Algorithms/Regression/Quickstart - Train Regressor.ipynb` and `docs/Explore Algorithms/Other Algorithms/Cyber ML.md`, which both update versioned API documentation URLs in this PR.
- **Risk**: Broken `Overview.md` links, wrong SAR similarity strings, non-breaking spaces in MLflow Python blocks, stale `DocTable` snapshot overrides, and outdated API links in the committed `website/versioned_docs/version-${version}/` snapshot pass `website/test/guideExamples.test.js`. Outdated API URLs in `Quickstart - Train Regressor.ipynb` and `Cyber ML.md` also bypass release-version verification.
- **Suggested Fix**: Update `website/test/guideExamples.test.js` to read and validate the matching committed Markdown files under `website/versioned_docs/version-${version}/` alongside `docs/`, including parsing `website/versioned_docs/version-${version}/Overview.md` and verifying that its `Install SynapseML.md` target exists. Add `Regression/Quickstart - Train Regressor` and `Other Algorithms/Cyber ML.md` to the API-link check.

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