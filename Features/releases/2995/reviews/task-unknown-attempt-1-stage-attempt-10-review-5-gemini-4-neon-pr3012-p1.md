---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 5
timestamp: "2026-12-18T19:42:40Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "280e3c7da8169527693373b7ce8424461764ac76459f645f63cc90664da0efb1"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-5-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js` line-by-line for branch coverage, escape handling, fence rules, and skip conditions.
- [x] Inspected `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `docs/Reference/Docker Setup.md`, and `README.md` to verify new Docker and Binder documentation assertions against branch content.
- [x] Inspected `scripts/release/release_ops.py`, `scripts/release/test_release_ops.py`, `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `project/ReleaseVersion.scala`, and `scripts/release/test_release_version.py` for legacy OSS Maven ledger migration/rejection, omitted `repository.name` validation, JSON depth/encoding limits, and release version rules.
- [x] Inspected `pipeline.yaml`, `.github/workflows/pr-validation.yml`, `.github/workflows/website-deploy.yml`, and `tools/ci/tests/test_pipeline_yaml.py` for `FabricE2E` snapshot isolation, `Release` ESRP/Node 24 scoping, and `InternalCompat` wheel installation and `check_oss_python` coverage.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `deep-learning/src/test/python/synapsemltest/hf/test_hugging_face_sentence_embedder_params.py`.

## Issues

### Issue 1: Untested Markdown scanner branches and adjacent-escape defect in `strip_html_styles`
- **Severity**: Medium
- **File**: tools/ci/tests/test_website_doctest.py
- **Line(s)**: 42-104 (covering `tools/docgen/docgen/website_markdown.py:20-23, 48-52, 60-61`)
- **Description**: `test_website_doctest.py` leaves three branches in `tools/docgen/docgen/website_markdown.py` untested. First, no test exercises the false branch of `close[1].startswith(fence)` (`website_markdown.py:50`) when `_CLOSE.fullmatch(content)` matches: the suite omits mismatched closing markers (`~~~` inside ```` ``` ```` or ```` ``` ```` inside `~~~`), shorter closing fences (```` ``` ```` inside ````` ```` `````), and fenced lines with trailing info text (```` ```html ```` inside ```` ``` ````). Removing `and close[1].startswith(fence)` leaves every test in `test_website_doctest.py` green. Second, `test_rendered_html_outside_markdown_code` (`test_website_doctest.py:97`) tests only `r"Escaped \` "` and omits the `\\` and `\<` alternatives in `_INLINE`'s `\\[\\`<]` pattern (`website_markdown.py:21`), as well as an escaped backtick directly before an inline code span (`` \``<b style="color: red">` ``). On `` \``<b style="color: red">` ``, `\\[\\`<]` consumes `\``, then the negative lookbehind `(?<!`)` sees the consumed backtick and blocks the inline code span match, so `strip_html_styles` strips `style="color: red"` inside the code span. Third, no test covers an indented code block inside a list item (`- Item\n\n      <img style="width: 50%">`), which exercises list `indent` stripping before `content.startswith("    ")` (`website_markdown.py:39, 61`).
- **Risk**: Regressions in closing-fence rules, `\\` or `\<` escapes, or list-nested indented code pass `test_website_doctest.py` without failure. Inline code spans directly following an escaped backtick lose `style` attributes during website conversion.
- **Suggested Fix**: Add test cases to `tools/ci/tests/test_website_doctest.py` for mismatched closing fence characters, shorter closing fences, closing-like lines with trailing text, `\\` before inline code and rendered HTML, `\<` before HTML, `\`` directly before an inline code span, and indented code blocks nested inside list items. Update `_INLINE` in `tools/docgen/docgen/website_markdown.py` to replace the opening `(?<!`)` lookbehind with a trailing `` `+ `` fallback alternative (`r"\\[\\`<]|(?P<ticks>`+)(?!`)(?:(?!\r?\n[ \t]*\r?\n).)*?(?<!`)(?P=ticks)(?!`)|`+"`) so unmatched backtick runs consume atomically and escaped backticks do not block adjacent inline code spans.

### Issue 2: Self-contained `WebsiteChannel.process` test skips when `website/docs` is absent
- **Severity**: Low
- **File**: website/test/notebookCode.test.js
- **Line(s)**: 10, 28
- **Description**: `test('website conversion removes only rendered styles from cells and outputs', {skip}, ...)` writes a synthetic notebook in a temporary directory and does not read `website/docs`. It is the only test in the repository that executes `WebsiteChannel.process` in `tools/docgen/docgen/channels.py:39-48`, because `tools/ci/tests/test_website_doctest.py` calls `strip_html_styles` directly. Reusing `skip = !fs.existsSync(generated)` skips this test whenever `website/docs` is absent, even when Python and `docgen` dependencies are available, and does not verify `docgen` availability when a stale `website/docs` directory exists.
- **Risk**: Local `npm test` runs silently skip the only test for `WebsiteChannel.process` unless full notebook generation ran first. Regressions in `tools/docgen/docgen/channels.py` remain undetected until the website deployment workflow runs.
- **Suggested Fix**: Gate the synthetic `WebsiteChannel.process` test on a Python check that imports `docgen.channels` instead of `!fs.existsSync(generated)`, or add a `WebsiteChannel.process` test to `tools/ci/tests/test_website_doctest.py`.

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

## Driver resolution on `0ec4bf2f62a7a8f5023952055c4d82c3b2a7da54`

The filter in `tools/docgen/docgen/website_markdown.py` separates
paragraphs and retains multiline style blocks and comments. The scanner
checks list width, quotes, headings, breaks, and matching fence markers.
It preserves code after an escaped backtick and handles unquoted styles.
Sixteen new cases failed before this change. All 54 website doctests and
nine real exports passed. Output stayed identical for all 643 existing
Markdown cells across 63 notebooks.

The standalone notebook conversion test ran without generated pages.
The full site test still requires the generated pages for the corpus check.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
