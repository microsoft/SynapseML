---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 9
round: 1
timestamp: "2026-12-18T19:16:21Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "18a6d74a032172ed3ae57448af02985581e373b97260975420e8125975f2c91e"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-9-review-1-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python codegen and runtime parameter transfer in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/python/synapsemltest/featurize/test_featurize.py`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`.
- [x] Inspected `DocumentTranslator.pyParamSetter`, `UnicodeNormalize` form validation, `DiffInDiffModel` list conversion, and `FabricWorkspaceRuntime` Spark 4.3 (`2.1`) alignment across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, and their corresponding test suites.
- [x] Inspected release automation, JSON depth validation, and CI pipeline wiring in `scripts/release/release_ops.py`, `scripts/release/release_config.py`, `project/ReleaseVersion.scala`, `pipeline.yaml`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/test_release_version.py`, and `.github/workflows/{codeql,scorecards,website-deploy}.yml`.
- [x] Inspected HTML style stripping, website install checks, branch skills, and updated docs/notebooks in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/test/installDocs.test.js`, `website/src/pages/index.js`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, `README.md`, and `.github/skills/synapseml-branches/`.

## Issues

### Issue 1: Inline code regex in `strip_html_styles` skips HTML style stripping after escaped or unmatched backticks
- **Severity**: Medium
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 24
- **Description**: `_MARKDOWN` uses `r"|(?P<ticks>`+)(?!`).*?(?<!`)(?P=ticks)(?!`)"` with `re.DOTALL` to skip inline code spans. This pattern has three defects. First, it does not skip backslash-escaped backticks (`\``), so a literal escaped backtick opens a false code span. Second, it omits `(?<!`)` before `(?P<ticks>`+)`, so an unmatched multi-backtick sequence splits at its trailing backtick and pairs with a later single backtick. Third, `.*?` under `re.DOTALL` crosses blank lines, so an escaped or unmatched backtick in one paragraph consumes rendered HTML in later paragraphs up to the next matching backtick.
- **Risk**: `WebsiteChannel.process` in `tools/docgen/docgen/channels.py` relies on `strip_html_styles` to remove `<style>` elements and HTML `style` attributes from notebook Markdown cells. When an escaped or unmatched backtick precedes rendered HTML and a later code span, `<style>` blocks and `style="..."` attributes remain in the exported Markdown. Surviving CSS braces and string `style` attributes break Docusaurus MDX compilation and rendering.
- **Suggested Fix**: Add a branch before the inline code-span rule to consume escaped backslashes and escaped backticks (`r"|\\[`\\]"`). Anchor the opening backtick run with `(?<!`)` so an unmatched multi-backtick sequence does not split. Restrict the inline code body so it does not cross blank lines (`(?:(?!\r?\n[ \t]*\r?\n).)*?`). Add regression tests in `tools/ci/tests/test_website_doctest.py` for escaped backticks, unmatched multi-backtick runs, and unmatched backticks separated from rendered HTML by a blank line.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#3012. Head dad1e502e7844e7f87cc8b4ab979a4bfd1db5643, integrated target 8ba117abc4cc18484628feccbfb56dca3d719a8c, tree fd02fddec9d6d36b0c8d27fe1e0f88e4b428d5e1, manifest c63e1c6d990a4329173a747448fa789ffd4ebd2c7ea77c7a68204652a3283e3f.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 9, 1 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking.

## Intermediate experiment only

The original findings refer to `fd02fddec9d6d36b0c8d27fe1e0f88e4b428d5e1`.
The Markdown filter tracks list indentation and quote depth per line.
It only closes fences in the active container. It preserves code after
quoted blank lines. Escaped or unmatched backticks no longer hide HTML
in a later paragraph. Twelve additional cases failed before this change.
All 33 tests in `tools/ci/tests/test_website_doctest.py` passed after it.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
