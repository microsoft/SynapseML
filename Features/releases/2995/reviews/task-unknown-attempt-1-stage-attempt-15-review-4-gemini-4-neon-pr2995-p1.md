---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 15
round: 4
timestamp: "2026-12-18T19:14:02Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "1e7b842eaa877fc5a853c96fdce57fffa65e5a09125eaf1f6080772a61e76a77"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-15-review-4-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited UID-derived default codegen and runtime refresh across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (`isUidDefault`, `pyStaticDefault`, `pyParamArg`, `pyParamDefault`, `pyStubParamArgs`, `pyInitFunc`, `pySetParamsFunc`), `core/src/main/python/synapse/ml/core/schema/Utils.py` (`_set_uid_default`, `_transfer_params_from_java`, `from_java`), `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, and all `setDefault` calls referencing `uid` across all six Scala modules.
- [x] Verified Fabric snapshot version isolation and InternalCompat wheel installation/guard logic in `project/ReleaseVersion.scala`, `project/build.scala` (`pythonizedVersion`), `build.sbt` (`packageSynapseML`), `pipeline.yaml` (`FabricE2E`, `Install OSS wheel for Internal Python`, `check_oss_python`), `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Performed character-by-character regex and CommonMark edge-case analysis of `tools/docgen/docgen/website_markdown.py` (`_CONTAINERS`, `_QUOTES`, `_INDENTED`, `_MARKDOWN`, `strip_html_styles`), `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`, identifying two introduced regressions.
- [x] Verified 1.2.1 version coordinates, publication lock rules, and test assertions across `README.md`, `docs/Get Started/Install SynapseML.md`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/theme/DocumentationTable/index.js`, `website/versions.json`, `website/test/published-spark-ports.lock`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `start`, and `tools/docker/*/Dockerfile`.

## Issues

### Issue 1: Container fence regex fails on tab separators and 4-space container-indented fences
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 15, 20
- **Description**: `_CONTAINERS` uses the zero-width lookahead `(?=[ \t])` after list markers and does not consume the optional separator space after `>`. Changing the fence prefix on line 20 from `^{_CONTAINERS}[ \t]*` to `^{_CONTAINERS} {0,3}` forces ` {0,3}` to match both the container separator and the 0-3 space fence indentation. This causes two regressions on valid CommonMark fenced code blocks: (1) tab-separated list fences such as `-\t~~~html\n\t<b style="color: red">text</b>\n\t~~~` fail because ` {0,3}` rejects `\t`; (2) fences with 1 separator space plus 3 indentation spaces (4 spaces total) after a list or blockquote marker, such as `-    ~~~html\n     <b style="color: red">text</b>\n     ~~~` or `> Example:\n>    ~~~html\n>    <b style="color: red">text</b>\n>    ~~~`, fail by an off-by-one space count. Because line 1 is not blank, `_INDENTED` also skips the code lines, and `_HTML` matches them.
- **Risk**: `strip_html_styles` silently deletes `style` attributes and `<style>` blocks inside valid CommonMark fenced code examples nested in list items or blockquotes.
- **Suggested Fix**: Consume each container marker's single separator inside `_CONTAINERS` by changing line 15 to `_CONTAINERS = r"(?:[ \t]*(?:>[ \t]?|(?:[-+*]|\d{1,9}[.)])[ \t]))*"`, keeping ` {0,3}` on line 20 strictly for the 0-3 space fence indentation. Add regression test cases for tab-separated list fences and 4-space list/blockquote fences in `tools/ci/tests/test_website_doctest.py`.

### Issue 2: Indented code regex rejects blockquote blank lines (`>\n`)
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18
- **Description**: `_INDENTED` allows blockquote prefixes `{_QUOTES}` on indented code lines, but omits `{_QUOTES}` from the preceding blank-line check `^[ \t]*\r?\n`. Inside a blockquote, a blank line contains `>` markers (for example `>\n`). Consequently, `strip_html_styles` fails to match indented code blocks after a blank line inside a blockquote, such as `> Example:\n>\n>     <b style="color: red">code</b>`, and fails on subsequent segments of a blockquoted indented code block separated by `>\n`. Before this change, `^{_QUOTES}(?: {4}| {0,3}\t)[^\n]*` preserved those lines.
- **Risk**: `strip_html_styles` silently deletes `style` attributes and `<style>` elements inside valid blockquoted indented code blocks that follow a `>` blank line.
- **Suggested Fix**: Include `{_QUOTES}` in the blank-line branch on line 18: `_INDENTED = rf"(?:\A|^{_QUOTES}[ \t]*\r?\n)(?:^{_QUOTES}(?: {{4}}| {{0,3}}\t)[^\n]*(?:\n|\Z))+"`. Add a regression test for blockquoted indented code following `>\n` in `tools/ci/tests/test_website_doctest.py`.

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
