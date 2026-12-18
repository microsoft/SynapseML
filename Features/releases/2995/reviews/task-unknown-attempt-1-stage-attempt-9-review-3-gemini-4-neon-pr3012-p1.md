---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 9
round: 3
timestamp: "2026-12-18T19:19:28Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "2a3713978544d682cc405a606fbfe3dee029705f44195d26bffdd274fa3d0e9d"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-9-review-3-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read-only source and test inspection completed; no commands or tests were executed.
- [x] Inspected Python wrapper UID-default handling, parameter setters, and persistence/copy round trips in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, and hand-written Python overrides (`AIPromptPython.scala`, `OpenAIPromptPythonOverrides.scala`, `ContentUnderstandingParams.scala`).
- [x] Inspected validation and runtime boundary checks in `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/text/UnicodeNormalize.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/causal/BaseDiffInDiffEstimator.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`.
- [x] Inspected CI and build-version failure modes in `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, `project/CodegenPlugin.scala`, `build.sbt`, `sonatype.sbt`, `tools/ci/get_python_version.sh`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected release state validation, legacy OSS Maven migration, JSON depth checks, and optional `repository.name` handling in `scripts/release/release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py`.
- [x] Inspected website Markdown style stripping, notebook exports, and updated notebook cells in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, and `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`.

## Issues

### Issue 1: Inline backtick regex skips HTML styles across paragraphs and unclosed runs
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-28
- **Description**: Line 25 matches inline code spans with `(?P<ticks>`+)(?!`).*?(?<!`)(?P=ticks)(?!`)` while `_MARKDOWN` inherits `re.DOTALL` from `_HTML.flags`. Three boundary conditions fail. First, the pattern omits `(?<!`)` before the opening backtick group. When an unclosed run of two or more backticks fails to match, the engine retries shorter suffixes inside the same run and pairs the final backtick with a later code span. Second, `.*?` under `re.DOTALL` crosses blank lines, so one unmatched backtick in an earlier paragraph pairs with a backtick in a later paragraph. Third, the pattern has no backslash-escape branch, so paired escaped backticks (`` \` ``) act as code-span delimiters.
- **Risk**: In each case, the false code span swallows rendered HTML between the two backticks and leaves raw `style` attributes or `<style>` elements in the exported Markdown. Docusaurus MDX rejects string HTML `style` attributes and fails the website build. An unclosed run of `N` backticks also scans the remaining `L` characters `N` times in `O(N * L)` time.
- **Suggested Fix**: Add a `\\[^\r\n]` escape branch before the inline code-span branch. Add `(?<!`)` before `(?P<ticks>`+)` so backtick runs stay atomic. Replace `.*?` with `(?:(?!\r?\n[ \t]*\r?\n).)*?` so inline code spans stop at blank lines. Add regression tests in `tools/ci/tests/test_website_doctest.py` for unclosed multi-backtick runs, unmatched single backticks across blank lines, and escaped backticks around styled HTML.

### Issue 2: Closing fence regex accepts arbitrary indentation and ignores blockquote end
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 19-24
- **Description**: Line 24 matches closing code fences with `^{_QUOTES}[ \t]*(?P=fence)(?P=marker)*[ \t]*\r?$`. Because `[ \t]*` accepts four or more leading spaces regardless of the opening container indent, an indented fence line (such as four spaces followed by three backticks) inside a top-level fenced code block closes the block early. In addition, `.*?` does not check blockquote prefixes on subsequent lines, so an unclosed fence inside a blockquote consumes content after the blockquote ends until end of input.
- **Risk**: Early closure exposes lines inside the fenced block to HTML style stripping and mutates code examples. The actual closing fence then opens a new unclosed fence to end of input, leaving all later rendered HTML `style` attributes in the cell unstripped and breaking MDX compilation. An unclosed blockquote fence leaves rendered HTML styles unstripped for the remainder of the cell.
- **Suggested Fix**: Track the opening fence marker, length, container indent, and blockquote depth in a line-based scanner, or constrain the closing fence indentation to at most three spaces beyond the opening container width and terminate blockquote fences when the blockquote prefix drops. Add regression tests in `tools/ci/tests/test_website_doctest.py` for a top-level fenced block containing a four-space indented fence line and an unclosed fence inside a blockquote followed by styled HTML.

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

The original findings refer to `fd02fddec9d6d36b0c8d27fe1e0f88e4b428d5e1`.
The Markdown filter tracks list indentation and quote depth per line.
It only closes fences in the active container. It preserves code after
quoted blank lines. Escaped or unmatched backticks no longer hide HTML
in a later paragraph. Twelve additional cases failed before this change.
All 33 tests in `tools/ci/tests/test_website_doctest.py` passed after it.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
