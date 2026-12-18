---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 15
round: 2
timestamp: "2026-12-18T19:12:41Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "598eac87c84c68dc27980351f4d0dbad18f2058e138271517cf6739e110dc122"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-15-review-2-gemini-4-neon-pr2995-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited UID-derived default codegen and runtime lifecycle across `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`; confirmed `AIFoundryChatCompletion` was the only concrete subclass omitting `(uid)` forwarding and all non-`ServiceParam` UID-derived defaults across the six Scala modules use `uid + "_"`.
- [x] Inspected release versioning, Fabric snapshot isolation, and OSS wheel verification across `project/ReleaseVersion.scala`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `pipeline.yaml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`; confirmed `CondaPlugin.createCondaEnvTask` reuses the pre-created minimal `synapseml` conda environment in `InternalCompat` without overwriting it.
- [x] Audited Markdown HTML style stripping design and regex block-structure grammar in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/docgen/setup.py`, and `tools/ci/tests/test_website_doctest.py`; identified two concrete CommonMark grammar defects in `_MARKDOWN`, `_CONTAINERS`, and `_QUOTES`.
- [x] Checked version centralization, Docker definitions, and docs/website consistency across `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`, `docs/Reference/Docker Setup.md`, `docs/Reference/R Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `docs/Explore Algorithms/Deep Learning/Getting Started.md`, `docs/Explore Algorithms/Deep Learning/ONNX.md`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/theme/DocumentationTable/index.js`, `website/sidebars.js`, and `website/versioned_sidebars/version-1.2.1-sidebars.json`; found no stale `1.2.0` or `1.1.3-spark4.0` references in the updated docs.
- [ ] Local test execution was not performed (read-only code review; validation evidence reviewed from the supplied plan).

## Issues

### Issue 1: Single-regex fence matcher accepts unconstrained indentation and quote prefixes on closing fences
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 15-26
- **Description**: `_MARKDOWN` conflates top-level, blockquote-nested, and list-nested closing fences in one pattern: `^{_QUOTES}[ \t]*(?P=fence)(?P=marker)*[ \t]*\r?$`. The closing pattern does not match the opening container's blockquote depth or indentation limit. Any line inside a top-level fenced code block with 4 or more leading spaces before the fence characters (for example, `    ``` `) or with a blockquote prefix (for example, `> ``` `) ends the fenced block early. This violates CommonMark Section 4.5, which restricts a closing code fence to 0-3 spaces within the active container.
- **Risk**: `strip_html_styles` strips `style` attributes from code lines after an indented or quoted fence marker inside a fenced code block. The real closing fence then opens a new unclosed fence through `\Z`, which skips style removal for all rendered HTML after the code block. Unstripped `<style>` tags and `style="..."` string attributes break Docusaurus MDX compilation.
- **Suggested Fix**: Replace the single fence regex in `tools/docgen/docgen/website_markdown.py` with a small stdlib line-based CommonMark block scanner (or separate top-level, quote-nested, and list-nested fence rules). Record the active blockquote prefix, container indentation, fence character, and fence length when a fence opens. Accept a closing fence only when the line repeats the active blockquote prefix and adds at most 0-3 spaces beyond the container indentation. Add regression tests in `tools/ci/tests/test_website_doctest.py` for a top-level fenced block containing `    ``` ` and `> ``` ` followed by rendered styled HTML.

### Issue 2: `_QUOTES` and `_CONTAINERS` omit CommonMark marker separator whitespace
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 15-20
- **Description**: `_QUOTES` (`(?:[ \t]*>)*`) does not consume the optional single space after `>` defined in CommonMark Section 5.1. `_CONTAINERS` (`(?:[ \t]*(?:>|(?:[-+*]|\d{1,9}[.)])(?=[ \t])))*`) checks the list separator with a zero-width lookahead instead of consuming the required space or tab defined in CommonMark Section 5.2. `_MARKDOWN` then permits only ` {0,3}` after `_CONTAINERS`, and `_INDENTED` counts `(?: {4}| {0,3}\t)` directly after `_QUOTES`.
- **Risk**: Inside a blockquote, rendered HTML indented by 3 spaces after `> ` (4 spaces after `>`, such as `>    <p style="color: red">x</p>`) matches `_INDENTED` as code and retains `style="color: red"`, breaking Docusaurus MDX compilation. Inside a list item, a valid fenced code block after a tab (`-\t```html`) or 4 spaces (`-    ```html`) fails to match `_MARKDOWN` as a fence, so `strip_html_styles` mutates HTML styles inside the code block.
- **Suggested Fix**: Consume the optional single space in `_QUOTES` (`(?:[ \t]*> ?)*`) and consume the required single separator in `_CONTAINERS` (`(?:[ \t]*(?:> ?|(?:[-+*]|\d{1,9}[.)])[ \t]))*`), or parse container markers in the line-based block scanner from Issue 1. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `>    <p style="color: red">x</p>`, `-\t```html`, and `-    ```html`.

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
