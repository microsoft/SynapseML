---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 4
timestamp: "2026-12-17T06:18:29Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "55092fcd01f708585af393c43fdc0874d84682bb400b37017d6db8206cf1e44b"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-4-gemini-4-neon-ready-41-p1.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified version resolution, snapshot isolation regex, PEP 440 conversion, and overwrite policy across `project/ReleaseVersion.scala`, `project/build.scala`, `project/BlobMavenPlugin.scala`, `build.sbt`, `pipeline.yaml`, `templates/publish.yml`, `src/test/scala/com/microsoft/azure/synapse/ml/nbtest/FabricNativeTests.scala`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Audited regex branches, line-ending handling, indentation rules, and cell/output data flow in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`, and checked all `<style` and `style=` occurrences in `docs/**/*.ipynb`.
- [x] Verified geospatial batching, field paths, and retirement notices in `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb` and `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/Geocoders.scala`, `AzMapsSearchSchemas.scala`, `CheckPointInPolygon.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/MiniBatchTransformer.scala`.
- [x] Verified UDF return schema in `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb` against `deep-learning/src/main/python/synapse/ml/hf/HuggingFaceCausalLMTransform.py`, secret-lookup behavior in `docs/Get Started/Set up Cognitive Services.ipynb` against `core/src/main/python/synapse/ml/core/platform/Platform.py`, and `FormOntologyLearner` type in `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb` against `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/form/FormOntologyLearner.scala`.
- [x] Verified Scala `sys.env(...)` type safety across all 38 changed calls in `docs/Quick Examples/transformers/cognitive/*.md`, `DocTable` fallback in `_ContentUnderstanding.md`, SAR `"jaccard"` spelling in `docs/Quick Examples/estimators/core/_Recommendation.md`, and MLflow Python syntax in `docs/Use with MLFlow/Overview.md`.
- [x] Verified Docker commands, links, Binder tags, Docusaurus footer links, workflow SHA pins, and Node test logic in `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/ci/get_python_version.sh`, `README.md`, `docs/Overview.md`, `website/docusaurus.config.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`.

## Issues

### Issue 1: Closing fence regex fails on CRLF line endings
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-20
- **Description**: `_MARKDOWN` matches `\r\n` on the opening fence line (`[^\n]*\n`, line 19) because `[^\n]` consumes `\r`. Line 20 closes the fence with `[ \t]*$`. In Python `re` with `re.MULTILINE`, `$` matches only before `\n` or at the end of the string, not before `\r`. On input with CRLF line endings, the closing fence fails to match, `.*?` falls through to `\Z`, and `strip_html_styles` returns the rest of the cell unchanged.
- **Risk**: Any Markdown cell with CRLF line endings keeps `<style>` elements and `style="..."` attributes after its first fenced code block. Docusaurus MDX rejects string `style` attributes during site builds.
- **Suggested Fix**: Change `[ \t]*$` on line 20 to `[ \t]*\r?$`. Add a CRLF regression test in `tools/ci/tests/test_website_doctest.py`.

### Issue 2: Backtick fence regex consumes line-start inline code spans
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18-20
- **Description**: `_MARKDOWN` allows backticks in a backtick fence info string (`[^\n]*\n`, line 19). CommonMark section 4.5 forbids backticks in backtick fence info strings so a line starting with ```` ```code``` ```` parses as an inline code span. Because the fenced-block branch runs before inline backtick matching (line 22), it treats a line-start triple-backtick inline span (such as ```` ```code``` ```` or ```` - ```code``` ````) as an unclosed fenced block, matches through `\Z`, and skips all remaining HTML in the cell.
- **Risk**: Any Markdown cell that starts a line, list item, or blockquote with a three-or-more-backtick inline code span skips HTML style stripping for the remainder of the cell. Remaining `style="..."` attributes fail Docusaurus MDX compilation.
- **Suggested Fix**: Reject backticks in backtick fence info strings and prevent partial fence backtracking, for example `(?P<fence>(?P<marker>[`~])(?P=marker){2,})(?!(?P=marker))(?:(?<=`)[^`\n]*|(?<=~)[^\n]*)\n`. Add a regression test in `tools/ci/tests/test_website_doctest.py`.

### Issue 3: Indentation rules skip multi-line HTML blocks and misclassify indented bare fences
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 18-21
- **Description**: `_MARKDOWN` contains two indentation mismatches. First, line 21 (`^{_QUOTES}(?: {4}| {0,3}\t)[^\n]*`) treats every 4-space- or tab-indented line as code, including indented tags inside multi-line HTML blocks (such as `<table>\n    <tr><td style="color: red">x</td></tr>\n</table>`) and paragraph or list continuations (`1. Step\n    <img style="width: 50%"/>`). In CommonMark section 4.4, indented code blocks do not interrupt paragraphs or HTML blocks and start only at the start of the cell or after a blank line. Second, line 18 (`^{_CONTAINERS}[ \t]*`) allows four or more leading spaces before an opening fence with no list marker, so an indented code line such as `    ```python` matches as an unclosed fenced code block and swallows the rest of the cell to `\Z`.
- **Risk**: Multi-line indented HTML in Markdown cells retains `<style>` tags and `style="..."` attributes that break Docusaurus MDX compilation. An indented code block showing a bare opening fence disables style stripping for the rest of the cell.
- **Suggested Fix**: Limit top-level fenced code blocks to 0 to 3 leading spaces when no list marker precedes the fence. Match indented code blocks only at the start of the text or after a blank line (continuing across consecutive indented lines). Add regression tests for indented HTML blocks and indented bare fences in `tools/ci/tests/test_website_doctest.py`.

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