---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 11
round: 1
timestamp: "2026-12-18T20:53:49Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "856306deabce76035e02a84d206d284512020480d361a630b8a9a67877b25d80"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-11-review-1-gemini-4-neon-pr3012-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `docs/Overview.md`, `README.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/*.md`, `docs/Explore Algorithms/**`, `docs/Quick Examples/**`, `website/src/installArtifacts.js`, `.github/workflows/website-deploy.yml`, and `website/test/*.test.js`; confirmed a failing test assertion in `website/test/installDocs.test.js:425`.
- [x] Audited `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, and `tools/ci/tests/test_website_doctest.py`; confirmed raw HTML block-splitting defects in `_blocks()` at `tools/docgen/docgen/website_markdown.py:38-45` and `97-103`.
- [x] Audited Python wrapper generation and UID default handling in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/DefaultParamInfo.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, and their test suites.
- [x] Audited CI, build, Fabric runtime, Docker, and release tooling changes in `pipeline.yaml`, `templates/conda.yml`, `templates/publish.yml`, `project/ReleaseVersion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, `tools/ci/tests/test_pipeline_yaml.py`, `tools/docker/demo/Dockerfile`, `scripts/bump-version.py`, `scripts/test_bump_version.py`, `scripts/release/release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py`.

## Issues

### Issue 1: Overview document breaks website installation test
- **Severity**: High
- **File**: `docs/Overview.md`
- **Line(s)**: 14 (breaks `website/test/installDocs.test.js` line 425)
- **Description**: `docs/Overview.md` line 14 changes the Scala 2.13 sentence to `Spark 3.5 uses Scala 2.12, while Spark 4.0, 4.1, and 4.3 use Scala 2.13.`. `website/test/installDocs.test.js` line 425 asserts `assert.match(overview, /Spark 4\.0 and 4\.1 use Scala 2\.13/)`. The updated text does not match that regular expression.
- **Risk**: `.github/workflows/website-deploy.yml` runs `npm test` on every pull request that modifies `docs/**`, `website/**`, or `tools/docgen/**`. This mismatch fails the Website Deploy workflow on `microsoft/SynapseML#3012`.
- **Suggested Fix**: Update `website/test/installDocs.test.js` line 425 to match `Spark 4.0, 4.1, and 4.3 use Scala 2.13`. Run `npm test` in `website/` to verify the test suite passes.

### Issue 2: Markdown block splitter drops raw HTML state when another construct opens on the same line
- **Severity**: Medium
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 38-45, 97-103
- **Description**: `_blocks()` matches `_RAW` only at the start of a line and exits raw HTML mode on the first `-->` or `</style>` match. On lines 97-103, a line that opens and closes a raw block yields immediately as one chunk, even when a second multiline `<style>`, `<!--`, or HTML tag starts later on that line (for example, `<!-- note --><style>\ntd { color: red; }\n</style>` or `<!-- a --><!--\n<img style="float: left"/>\n-->`). On lines 38-45, a closing line in `if raw_end:` yields `paragraph` and sets `raw_end = None` without scanning the rest of that line for a new `<style>` or `<!--` opener (for example, `</style><style>\nb { color: blue; }\n</style>`). `strip_html_styles()` runs `_INLINE.sub(clean, block)` on each chunk separately, so split openers and closers do not match.
- **Risk**: Multiline `<style>` blocks that open after a closing `-->` or `</style>` on the same line remain unstripped in generated MDX and break Docusaurus builds. Multiline HTML comments split across chunks lose `style=` attributes inside the comment body. Multiline HTML tags opened after `-->` or `</style>` on the same line keep unstripped `style=` attributes.
- **Suggested Fix**: Scan the remainder of each line after every `-->` or `</style>` match in `_blocks()` for any subsequent unclosed `<!--`, `<style`, or multiline HTML tag opener, and keep accumulating lines into `paragraph` until all raw constructs close. Add regression tests in `tools/ci/tests/test_website_doctest.py` for `<!-- note --><style>...</style>`, `</style><style>...</style>`, `<!-- a --><!-- ... -->`, and `<!-- note --><img\n  style="..."/>`.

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

## Driver Decision

Medium direct precommit review for microsoft/SynapseML#3012. Head dad1e502e7844e7f87cc8b4ab979a4bfd1db5643, integrated target 8ba117abc4cc18484628feccbfb56dca3d719a8c, tree 0ec4bf2f62a7a8f5023952055c4d82c3b2a7da54, manifest 76d3cc76fe37a8a36cff8cb5056b8a4335d00e8b0e5c211052c8b6e0940b1318.
Repository requires six independent themes. Driver estimates a broad but bounded sync or version/docs diff, mostly generated text and static version selection; no new release engine. Primary gpt-6.3-astra. Prior user selection for this release: gemini-4-neon (complementary Google coding reviewer), live levels low,medium,high,xhigh, highest xhigh. Authenticated enterprise GitHub Copilot CLI for public OSS changes only; no third-party endpoints or credentials. Prior maintainer placement exception: release feature folder. No work item ID. User authorized further review cycles and parallel work. Stage 11, 1 complete file-boundary parts, six parallel lenses per part, capacity queue. One pass on this snapshot; require all clean, no model substitution. Local proof only, no tag or publishing authority. Human-selected Gemini 4 Neon for complex software engineering overrides default ranking. The maintainer authorized more review cycles. One additional precommit review on this exact candidate after stage 10; no automatic repeats, reset of earlier usage, or additional CI retries. Human-selected Gemini 4 Neon overrides default ranking. Only public code and review text. Do not infer publication approval. Retain earlier rounds separately.

## Driver resolution on `8f3780819b672a80470a38ae1c5371806cb3578c`

The Scala 2.13 assertion now includes Spark 4.3, matching the updated overview. All 61 website tests passed without skips.

The exporter now keeps tags within their boundaries, masks active quote markers, tracks adjacent multiline style blocks and comments, and ends raw blocks on container exit. Lazy paragraph continuations retain their inline code. The 18 regression cases failed before the change. All 72 tests and nine notebook exports passed. Output stayed identical for 643 Markdown cells across 63 notebooks.


## Final sync scope

The experimental Markdown changes described above are not in this sync. The exporter matches master d82160b56577. The shared parser limitations remain for a master follow-up. All 63 notebooks exported. None of the 643 Markdown cells retained a style attribute or style block. The 61 site tests passed without skips.
