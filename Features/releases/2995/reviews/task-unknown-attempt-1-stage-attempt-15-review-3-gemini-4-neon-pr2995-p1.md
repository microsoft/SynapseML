---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 15
round: 3
timestamp: "2026-12-18T19:14:47Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "c4e5d4eaf870574247071a29d0272ea3dc23fb5a835edbbc8fed251aa7eba85f"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-15-review-3-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `tools/docgen/docgen/website_markdown.py` (lines 7-46), `tools/docgen/docgen/channels.py` (lines 25-60), `tools/ci/tests/test_website_doctest.py` (lines 1-85), and `website/test/notebookCode.test.js` (lines 1-58); traced CommonMark container, tab, indentation, CRLF, and blockquote edge cases in `_CONTAINERS`, `_QUOTES`, `_INDENTED`, and `_MARKDOWN`.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 88-260, 495-565), `core/src/main/python/synapse/ml/core/schema/Utils.py` (lines 185-275), `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py` (lines 1-60), `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`; verified UID-default initialization, `java_obj` UID reset, `copy()`, `_fit`/`_create_model`, and `save`/`load` round-trips.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala` (lines 45-64), `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala` (lines 1-25), and grepped Scala `override val uid: String` subclasses across all six modules to verify no other subclass drops `uid` from its superclass constructor.
- [x] Inspected `project/ReleaseVersion.scala`, `build.sbt`, `sonatype.sbt`, `pipeline.yaml` (`FabricE2E` lines 595-745 and `InternalCompat` lines 1870-1915, 2030-2095), `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, and `tools/ci/tests/test_pipeline_yaml.py` (lines 800-1005); verified snapshot ID validation, wheel-count fail-closed guards, and `check_oss_python` version and content verification.
- [x] Inspected `README.md`, `website/src/installArtifacts.js`, and supplied validation notes (no commands or tests were executed in this read-only review).

## Issues

### Issue 1: Container separator whitespace breaks list/blockquote fences and misclassifies 4-space blockquote HTML
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 14-19
- **Description**: `_CONTAINERS` uses a lookahead `(?=[ \t])` after list markers and consumes no optional space after `>`. Line 19 allows only ` {0,3}` (up to three ASCII spaces) between `_CONTAINERS` and the fence marker. `_QUOTES` also consumes no optional space after `>`, and `_INDENTED` runs before the fence branch. As a result, three valid CommonMark forms fail:
  1. Tab-separated list or blockquote fences (`-\t~~~html\n\t<b style="color: red">text</b>\n\t~~~` or `> Intro\n>\t~~~html\n> <b style="color: red">text</b>\n> ~~~`) fail to match as fenced code because ` {0,3}` rejects `\t`.
  2. Fences with one separator space and three indentation spaces (`-    ~~~html\n     <b style="color: red">text</b>\n     ~~~` or `>    ~~~html\n> <b style="color: red">text</b>\n> ~~~`) fail to match as fenced code. In lists, ` {0,3}` consumes only three of four spaces. In blockquotes, `_INDENTED` consumes only the opening fence line (exposing body lines to `_HTML`), or ` {0,3}` rejects the fourth space when no blank line precedes it.
  3. Rendered HTML in a blockquote with four spaces after `>` (`>    <p style="color: red">text</p>`) matches `_INDENTED` instead of `_HTML`. In CommonMark, `>` consumes one optional space and leaves three spaces of indentation, which renders as HTML rather than code.
- **Risk**: `strip_html_styles` corrupts valid Markdown code blocks by removing `style` attributes and `<style>` elements inside list or blockquote fences. It also leaves `style` attributes unstripped on rendered blockquote HTML with four spaces after `>`, which breaks Docusaurus MDX builds.
- **Suggested Fix**: Consume the required `[ \t]` separator after list markers and the optional `[ \t]` separator after `>` in `_CONTAINERS`. Consume the optional single space after `>` in `_QUOTES`, and account for CommonMark tab expansion after `>` in `_INDENTED` so four spaces or a single tab after `>` do not match as an indented code block. Add regression tests for tab-separated fences, four-space separator-plus-indent fences, and four-space blockquote HTML in `tools/ci/tests/test_website_doctest.py`.

### Issue 2: Indented code blocks after quoted blank lines inside blockquotes lose style attributes
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 16-17
- **Description**: `_INDENTED` matches a preceding blank line only with `^[ \t]*\r?\n`. It does not match blockquote-prefixed blank lines such as `>\n` or `> \n`. In a blockquote such as `> Example:\n>\n>     <img style="width: 50%">`, `_INDENTED` does not match the indented code line after `>\n`, so `_MARKDOWN` falls through to `_HTML`.
- **Risk**: `strip_html_styles` corrupts indented code blocks inside blockquotes after a quoted blank line by removing `style` attributes and `<style>` elements from code examples.
- **Suggested Fix**: Change the leading separator in `_INDENTED` from `(?:\A|^[ \t]*\r?\n)` to `(?:\A|^{_QUOTES}[ \t]*\r?\n)` so quoted blank lines start indented code blocks inside blockquotes. Add a regression test for a blockquote indented code block after a `>` blank line in `tools/ci/tests/test_website_doctest.py`.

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

## Driver resolution on `9d9bf472de918eb1b8a35fc840d1ed1b62f245c4`

The new block scanner tracks list padding and quote depth before
detecting a code block. A closing fence must match the open fence and
container. The regression suite covers tabs, spaces, quoted blank lines
and lazy paragraph continuations. All 54 website doctests passed.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
