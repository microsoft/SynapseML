---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 9
round: 4
timestamp: "2026-12-18T19:20:02Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "abac00ec44c7245233385ad53f35a11cb950dc0bd0eac0dd05a5eba1c8071b22"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-9-review-4-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified UID propagation and Python wrapper generation across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala` (lines 153-173), `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 169-191, 342-357, 495-535), and `core/src/main/python/synapse/ml/core/schema/Utils.py` (lines 191-235), plus `WrappableTests.scala`, `test_featurize.py`, and `test_ServiceParamPythonBridge.py`.
- [x] Verified Python/Scala type conversions and validators in `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `project/ReleaseVersion.scala` (lines 11-21), and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala` (lines 20-26).
- [x] Verified linear JSON depth scanning, byte decoding, legacy command migration, and optional `build.repository.name` handling in `scripts/release/release_config.py` (lines 29-73) and `scripts/release/release_ops.py` (`_operation`, `_accepted_operation`, `_validate_state`, `_validate_build`, `_adopt`, `_retry`, `_evidence_build`).
- [x] Verified `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/test_bump_version.py`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, and all modified docs and notebooks (`Geospatial Services.ipynb`, `Quickstart - Flooding Risk.ipynb`, `Quickstart - Analyze Celebrity Quotes.ipynb`, `Quickstart - Anomalous Access Detection.ipynb`, `AI Services/Overview.ipynb`, `Quickstart - Understand and Search Forms.ipynb`, `Quickstart - Data Cleaning.ipynb`, `Set up Cognitive Services.ipynb`, and `docs/Quick Examples/transformers/cognitive/_*.md`).
- [x] Traced regex matching and CommonMark container indentation rules line by line in `tools/docgen/docgen/website_markdown.py` (lines 7-47) and `tools/docgen/docgen/channels.py` (lines 38-48).

## Issues

### Issue 1: Off-by-one container indentation and missing quoted blank lines in Markdown style stripping
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 15-20
- **Description**: `_QUOTES` omits the optional space after `>` and `_CONTAINERS` uses the zero-width lookahead `(?=[ \t])` instead of consuming the container separator character. This causes three logic defects in `_MARKDOWN`. First, `_INDENTED` counts the blockquote marker space as one of the four code-indent spaces, so `>    <p style="color: red">Example</p>` (three content spaces after `> `) matches `_INDENTED` and keeps its `style` attribute. Second, `^{_CONTAINERS} {0,3}` rejects valid three-space-indented or tab-separated container fences such as `-    ~~~html`, `-\t~~~html`, and `>    ~~~html`, so `strip_html_styles` removes `style` attributes inside those fenced blocks. Third, `_INDENTED` uses `(?:\A|^[ \t]*\r?\n)` without `{_QUOTES}`, so an indented code block after a quoted blank line (`> Example:\n>\n>     <b style="color: red">code</b>`) does not match `_INDENTED` and loses its `style` attribute.
- **Risk**: Rendered HTML inside a blockquote with three content spaces retains a raw `style="..."` attribute, which breaks Docusaurus MDX compilation. Indented code blocks after quoted blank lines and three-space-indented or tab-separated container fences lose `style="..."` attributes, which silently corrupts code examples during website export.
- **Suggested Fix**: Consume each container marker's separator deterministically without backtracking overlap, and allow `{_QUOTES}` on the blank line preceding `_INDENTED`:
  ```python
  _CONTAINERS = r"(?:[ \t]*(?:>(?! )|>[ ]|(?:[-+*]|\d{1,9}[.)])[ \t]))*"
  _QUOTES = r"(?:[ \t]*(?:>(?! )|>[ ]))*"
  _INDENTED = (
      rf"(?:\A|^{_QUOTES}[ \t]*\r?\n)"
      rf"(?:^{_QUOTES}(?: {{4}}| {{0,3}}\t)[^\n]*(?:\n|\Z))+"
  )
  ```
  Add regression tests in `tools/ci/tests/test_website_doctest.py` for quoted 3-space rendered HTML, quoted indented code after `>\n`, and 3-space-indented and tab-separated container fences.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Intermediate experiment only

The original findings refer to `fd02fddec9d6d36b0c8d27fe1e0f88e4b428d5e1`.
The Markdown filter tracks list indentation and quote depth per line.
It only closes fences in the active container. It preserves code after
quoted blank lines. Escaped or unmatched backticks no longer hide HTML
in a later paragraph. Twelve additional cases failed before this change.
All 33 tests in `tools/ci/tests/test_website_doctest.py` passed after it.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
