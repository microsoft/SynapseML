---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 4
timestamp: "2026-12-18T18:48:18Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "405213baca130c008895cd523af67c06d90eaa4ef752586caf065f6c6ee3c662"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-4-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/website_markdown.py` (lines 1-46), `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`; found two concrete `_MARKDOWN` fence-matching defects on lines 18-21.
- [x] Verified UID-derived Python default codegen and runtime synchronization across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, and all `setDefault(...uid...)` call sites.
- [x] Verified Scala and Python API changes and tests in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, and their test suites.
- [x] Verified release tooling, build version logic, and CI definitions in `scripts/release/release_config.py`, `scripts/release/release_ops.py` (including legacy OSS Maven operation migration, adoption, producer evidence validation, and Maven retry guard), `project/ReleaseVersion.scala`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, and `scripts/release/test_release_{config,ops,version}.py`.
- [x] Verified workflow action pins (`.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`), branch skill docs (`.github/skills/synapseml-branches/`), `website/` tests and config, and modified `docs/` guides and notebooks; no commands were executed in this read-only review.

## Issues

### Issue 1: Closing code fences fail on CRLF line endings in `_MARKDOWN`
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-20
- **Description**: In `_MARKDOWN`, line 19 matches an opening fence line ending in `\r\n` because `[^\n]*\n` consumes `\r`. Line 20 matches a closing fence line with `[ \t]*$`. With `re.MULTILINE`, Python `re` matches `$` only before `\n` or at end of string, and `[ \t]` excludes `\r`. A closing fence line ending in `\r\n` never matches. Because `_HTML.flags` enables `re.DOTALL`, `.*?` advances to `\Z` and treats the rest of the Markdown cell as code. `WebsiteChannel.process` in `tools/docgen/docgen/channels.py` passes `cell.source` to `strip_html_styles` without normalizing `\r\n`.
- **Risk**: In a notebook Markdown cell with CRLF line endings, the first fenced code block disables `<style>` and inline `style` attribute removal for the rest of the cell. Remaining raw `<style>` blocks or string `style="..."` attributes break Docusaurus MDX compilation.
- **Suggested Fix**: Allow an optional carriage return before `$` in the closing fence pattern (`[ \t]*\r?$`). Add a CRLF regression test in `tools/ci/tests/test_website_doctest.py`.

### Issue 2: `_MARKDOWN` parses indented fence lines and 3+-backtick inline spans as unclosed code fences
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18-21
- **Description**: `_MARKDOWN` has two opening-fence errors on lines 18-21. First, line 19 uses `[^\n]*\n`, which permits backticks in a backtick fence info string. Under CommonMark 4.5, a line such as ```` ```<b style="color: red">x</b>``` ```` followed by `\n` is an inline code span, not a code fence. Line 19 captures the opening ```` ``` ```` as a fence instead of letting line 22 match the inline span. Second, line 18 uses `^{_CONTAINERS}[ \t]*` before the indented-code branch on line 21. When `_CONTAINERS` matches no list marker, a 4-space- or tab-indented code line such as `    ```html` matches line 18 as a fence instead of line 21. In both cases, line 20 finds no closing fence and consumes the rest of the cell up to `\Z`.
- **Risk**: Any rendered HTML `<style>` tag or `style="..."` attribute after a line-initial 3+-backtick inline code span or an indented code line starting with ```` ``` ```` or `~~~` remains unstripped. Unstripped HTML styles break Docusaurus MDX builds.
- **Suggested Fix**: Split backtick and tilde fences in `_MARKDOWN` so a backtick fence info string rejects backticks (``[^\n`]*\n``). Restrict non-list opening fence indentation to at most three leading spaces (` {0,3}` after blockquote prefixes) so 4-space and tab-indented lines fall through to the indented-code branch on line 21. Add regression tests for both inputs in `tools/ci/tests/test_website_doctest.py`.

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

## Intermediate experiment only

The original findings refer to `24d8612cbc5fd0a57c24d3bafb076fff631a3ec8`.
`tools/docgen/docgen/website_markdown.py` now distinguishes indented code
from HTML in a block. It recognizes CRLF closing fences and inline spans
with three backticks. Five new cases failed before the fix.
All 19 tests in `tools/ci/tests/test_website_doctest.py` passed after it.
Five notebook exports passed, and all 643 existing Markdown cells in 63
notebooks retained the same output.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
