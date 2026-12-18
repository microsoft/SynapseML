---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 10
round: 1
timestamp: "2026-12-18T19:40:04Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "10edcd520833ef06d0e63b3497102f2fb9db7e0b411527db1fcdf50855041653"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-10-review-1-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `tools/docgen/docgen/website_markdown.py` (lines 1-88), `tools/docgen/docgen/channels.py` (lines 1-65), `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js` against CommonMark block/inline rules and MDX JSX constraints; identified 5 concrete introduced defects in `website_markdown.py`.
- [x] Audited Scala/Python codegen and stage changes in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/text/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, and associated test suites; verified UID-default refresh, `skip_none` constructor semantics, `DocumentTranslator.setServiceName` validation/sync, and `UnicodeNormalize` form validation preserve behavior without introduced defects.
- [x] Audited release tooling and CI changes in `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `pipeline.yaml`, `project/ReleaseVersion.scala`, `templates/publish.yml`, `templates/conda.yml`, `tools/ci/get_python_version.sh`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, and `.github/workflows/{codeql,scorecards}.yml`; verified Fabric CI runtime stays pinned to `2.1`, `strict_json` depth checking is linear-time without ReDoS, `EsrpRelease@14` / `AGENT_USE_NODE24` stays scoped to `Release`, and `InternalCompat` wheel verification matches PEP 440 normalization.
- [x] Audited branch skills, installation docs, website tests, Quick Examples, and modified notebooks (`README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Overview.md`, `website/src/installArtifacts.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `docs/Quick Examples/transformers/cognitive/{_ContentUnderstanding,_Translator}.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Get Started/Set up Cognitive Services.ipynb`, `docs/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.ipynb`, `docs/Explore Algorithms/AI Services/{Overview,Quickstart - Analyze Celebrity Quotes}.ipynb`, and `docs/Explore Algorithms/OpenAI/Quickstart - Understand and Search Forms.ipynb`); verified runtime coordinates, Binder tags, and API links are consistent.

## Issues

### Issue 1: Raw HTML blocks split on blank lines with indented lines or fences
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 30-68, 84-87
- **Description**: `_code_lines` does not track CommonMark Type 1 (`<style>`, `<script>`, `<pre>`, `<textarea>`) or Type 2 (`<!--`) HTML blocks. A blank line inside `<style>...</style>` or `<!-- ... -->` sets `can_indent = True` at line 67. A following 4-space indented line then yields `code=True` at lines 64-65, and `groupby` at line 85 splits the HTML block across separate chunks. In addition, a line containing ```` ``` ```` or `~~~` inside an HTML comment or `<style>` block matches `_FENCE.fullmatch` at line 60 and sets `fence`.
- **Risk**: `_INLINE.sub` fails to match `<style>...</style>` across split chunks, so the raw `<style>` block and its CSS braces survive unstripped and break Docusaurus MDX compilation. Split HTML comments lose their `<!--` prefix on later chunks, causing `_INLINE.sub` to strip `style=` inside comments. A fence marker inside a comment keeps `fence` open past `-->` and leaves subsequent rendered HTML styles unstripped.
- **Suggested Fix**: Track open CommonMark Type 1 and Type 2 raw HTML blocks inside `_code_lines` until their closing delimiter (`</style>`, `</script>`, `</pre>`, `</textarea>`, or `-->`) appears. Yield every line inside an active raw HTML block with `code=False` without updating `fence`, `containers`, or indented-code state. Add regression tests in `tools/ci/tests/test_website_doctest.py` for multiline `<style>` blocks and HTML comments with blank lines, 4-space indentation, and fence markers.

### Issue 2: Container exit enables indented code on lazy paragraph continuations
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 37-46, 64-65
- **Description**: When a line fails to match an active container (`>` blockquote or a list item wider than 4 columns such as `100. `), line 45 unconditionally sets `can_indent = True`. This overwrites `can_indent = False` from a preceding non-blank paragraph line inside the container. A following 4-space indented line such as `> Intro\n    <p style="color: red">Example</p>` or `100. Intro\n    <p style="color: red">Example</p>` then matches line 64 and yields `code=True`, violating CommonMark lazy paragraph continuation rules.
- **Risk**: `strip_html_styles` skips rendered HTML on lazy paragraph continuation lines and leaves inline `style="..."` attributes intact. Docusaurus MDX rejects string `style` JSX attributes and fails the documentation build.
- **Suggested Fix**: Update line 45 to set `can_indent = True` only when closing an active fence (`if fence: can_indent = True`). Preserve `can_indent` when exiting a container without an open fence. Add regression tests for 4-space lazy continuation lines after blockquotes and wide numbered list items (`100. `).

### Issue 3: Unmatched backticks pair across non-blank block boundaries
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-23, 66-68, 84-87
- **Description**: `strip_html_styles` merges all adjacent `code=False` lines into one string at lines 85-86, and `_INLINE` at line 20 stops a backtick code span only at a blank line (`\r?\n[ \t]*\r?\n`). CommonMark starts new blocks without blank lines at sibling tight list items (`- Item with \`\n- <p style="color: red">Text</p> \`code\``), ATX headings, thematic breaks, and blockquote exits (`> Unmatched \`\n<p style="color: red">Text</p> \`code\``). `_INLINE` pairs the unmatched backtick in the first block with the opening backtick in the next block.
- **Risk**: An unmatched backtick in one block conceals rendered HTML in subsequent blocks until the next blank line. Inline `style=` attributes and `<style>` tags in those blocks remain unstripped and break MDX compilation.
- **Suggested Fix**: Emit a block-boundary marker or increment a block counter from `_code_lines` whenever a non-code line starts or exits a container, begins a new list item, or matches an ATX heading or thematic break. Group non-code lines by block identifier in `strip_html_styles` so `_INLINE` runs per block. Add regression tests for unmatched backticks across tight list items, headings, and blockquote exits.

### Issue 4: Thematic breaks, ATX headings, and empty list items misclassify indented code
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 16, 55-58, 64-68
- **Description**: `_code_lines` has three CommonMark block-indent mismatches:
  1. Spaced thematic breaks (`- - -`, `* * *`) match `_LIST` repeatedly in lines 55-58 and push fake nested list indents (`[2, 2, 1]`). A following 4-space indented code block loses all 4 spaces in line 39 even after a blank line, so line 64 yields `code=False`.
  2. ATX headings (`# Heading`) and thematic breaks (`---`) set `can_indent = False` at line 67, blocking a valid indented code block on the immediately following line.
  3. Empty list items use `marker.end()` directly: a bare `-` pushes indent `1` instead of `2` (misclassifying a 5-space rendered HTML line `-\n     <p style="color: red">` as indented code), while trailing spaces (`-   `) match ` {1,4}(?! )` and push indent `4` instead of `2` (misclassifying a 6-space indented code line as rendered HTML).
- **Risk**: Indented code examples after spaced thematic breaks, ATX headings, or empty list items with trailing spaces lose their `style=` text, and rendered HTML indented 5 spaces under a bare `-` item retains unstripped `style=` attributes.
- **Suggested Fix**: Detect CommonMark thematic breaks (` {0,3}(?:([-*_])(?:[ \t]*\1){2,})[ \t]*`) before `_LIST` matching, and set `can_indent = True` after thematic breaks and ATX headings (` {0,3}#{1,6}(?:[ \t].*|$)`). Update `_LIST` to use ` {1,4}(?=\S)` and compute required indent as `len(marker_token) + 1` when the remainder of the list-marker line is blank. Add regression tests covering each case.

### Issue 5: Unquoted HTML `style` attributes bypass `_ATTRIBUTE`
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 24-27
- **Description**: `_ATTRIBUTE` matches `style` attributes only when the value uses double or single quotes (`style\s*=\s*{_QUOTED}`). Valid HTML5 tags with unquoted style values such as `<p style=color:red>` or `<img style=width:50%/>` match `_HTML` as `tag` but pass through `_ATTRIBUTE.sub` unchanged in both Markdown cells and `text/html` notebook outputs.
- **Risk**: Unquoted `style=` attributes survive in exported website Markdown and fail Docusaurus MDX JSX parsing.
- **Suggested Fix**: Extend `_ATTRIBUTE` to match unquoted HTML5 attribute values while preserving self-closing `/>` delimiters, for example `rf"(?P<style>(?<=\s)style\s*=\s*(?:{_QUOTED}|(?:[^\s\"'=<>`/]|/(?!>))+))|{_QUOTED}"`. Add a regression test for unquoted `style=` attributes on normal and self-closing tags.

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

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 5
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#3012. Head dad1e502e7844e7f87cc8b4ab979a4bfd1db5643, integrated target 8ba117abc4cc18484628feccbfb56dca3d719a8c, tree 2647b12b638b39e84d6b782009ca254d33f5397d, manifest 90f797f1d50386a9614ba88540f05be8284f07a425e87fd25d44fbbe244f5d75.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 10, 1 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking.

## Driver resolution on `0ec4bf2f62a7a8f5023952055c4d82c3b2a7da54`

The filter in `tools/docgen/docgen/website_markdown.py` separates
paragraphs and retains multiline style blocks and comments. The scanner
checks list width, quotes, headings, breaks, and matching fence markers.
It preserves code after an escaped backtick and handles unquoted styles.
Sixteen new cases failed before this change. All 54 website doctests and
nine real exports passed. Output stayed identical for all 643 existing
Markdown cells across 63 notebooks.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
