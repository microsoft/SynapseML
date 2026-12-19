---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 15
round: 1
timestamp: "2026-12-18T19:13:29Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "a1487d505133b85e9fdbcc36c7331a636776863b94936fcabff2f52a95d755ef"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-15-review-1-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python UID default codegen and runtime handling in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 112–190, 346–359, 511–535), `core/src/main/python/synapse/ml/core/schema/Utils.py` (lines 190–232), `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala` (line 50), and overrides in `OpenAIPromptPythonOverrides.scala`, `AIPromptPython.scala`, and `ContentUnderstandingParams.scala`.
- [x] Inspected UID default test coverage in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Inspected Fabric snapshot isolation and Internal Python candidate wheel verification in `pipeline.yaml` (`FabricE2E` and `InternalCompat`), `project/ReleaseVersion.scala`, `project/build.scala`, `build.sbt`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected Markdown HTML style stripping and tests in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`; identified two CommonMark regex defects in `website_markdown.py`.
- [x] Inspected 1.2.1 version references, publication lock behavior, and install docs in `README.md`, `start`, `tools/docker/demo/{Dockerfile,README.md,init_notebook.py}`, `tools/docker/minimal/Dockerfile`, `tools/helm/zeppelin/zeppelin-env.sh`, `website/{docusaurus.config.js,versions.json,src/installArtifacts.js,src/pages/index.js}`, `website/test/{installDocs.test.js,guideExamples.test.js,published-spark-ports.lock}`, `docs/`, and `website/versioned_docs/version-1.2.1/`.

## Issues

### Issue 1: Fenced code regex rejects valid list and blockquote fences with tab or four-space padding
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 15, 20
- **Description**: `_CONTAINERS` checks the list-marker separator with a zero-width lookahead `(?=[ \t])` and does not consume the optional space after `>` or the mandatory space or tab after a list marker. Line 20 changes the subsequent pattern from `[ \t]*` to ` {0,3}`. As a result, `_MARKDOWN` fails to match valid CommonMark fenced code blocks such as `-\t~~~html`, `-    ~~~html`, `>    ~~~html` (following a blockquote line), and `-    ```html` closed by four backticks. `_HTML` then matches inside those code blocks and strips `style` attributes and `<style>` elements.
- **Risk**: `strip_html_styles` corrupts valid code examples in exported website Markdown pages for list and blockquote fences that previously stayed intact.
- **Suggested Fix**: Consume the container separator inside `_CONTAINERS` (optional single space after `>` and mandatory `[ \t]` after list markers) before applying ` {0,3}`, or parse Markdown blocks with a CommonMark parser. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `-\t~~~html`, `-    ~~~html`, and `>    ~~~html`.

### Issue 2: Indented code regex skips CSS stripping on rendered list-continuation and blockquote HTML
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 16, 18
- **Description**: `_INDENTED` treats every line starting with four spaces after a blank line as an indented code block without tracking list-item indentation. In CommonMark, a four-space-indented continuation block after a blank line inside a list item (for example `10. Intro\n\n    <p style="color: red">text</p>` or `- Intro\n\n    <p style="color: red">text</p>`) is rendered HTML, not a code block. `_QUOTES` also omits the optional space after `>`, so `_INDENTED` misclassifies `>    <p style="color: red">text</p>` (three spaces of blockquote content) as indented code and misses genuine indented code after a quoted blank line (`>\n>     <img style="width: 50%">`).
- **Risk**: `strip_html_styles` leaves raw `<style>` tags and string `style="..."` attributes in rendered HTML inside list continuations and padded blockquotes, which breaks Docusaurus MDX compilation and page styling. It also strips `style` attributes from indented code blocks after quoted blank lines.
- **Suggested Fix**: Parse Markdown with a CommonMark parser (such as `mistletoe`, already present in `environment.yml`) to locate rendered HTML nodes accurately, or track list-item content columns and consume the optional space after `>` plus quoted blank lines in `_INDENTED`. Add regression tests in `tools/ci/tests/test_website_doctest.py` for four-space list continuations, `>    <p style="...">`, and `>\n>     <img style="...">`.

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

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#2995. Head 9766b2033d577489dd929a58ca0114c1682e45a3, integrated target d82160b56577fa20fc662099a101d08c324f10b0, tree d9343158b1fe6c567791fc984bf8705628f16149, manifest 910868cf917c869f0468945a4f767782e9be6d89baea666def91588f35f16fc7.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 15, 3 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking.

## Driver resolution on `9d9bf472de918eb1b8a35fc840d1ed1b62f245c4`

The new block scanner tracks list padding and quote depth before
detecting a code block. A closing fence must match the open fence and
container. The regression suite covers tabs, spaces, quoted blank lines
and lazy paragraph continuations. All 54 website doctests passed.


## Final scope

The release excludes the experimental parser changes from the intermediate revisions. It uses the master exporter. The shared Markdown edge cases remain separate from this release. All 127 snapshot files reproduced from the final source.
