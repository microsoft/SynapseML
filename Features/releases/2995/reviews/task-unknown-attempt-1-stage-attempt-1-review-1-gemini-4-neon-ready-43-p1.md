---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 1
round: 1
timestamp: "2026-12-17T06:29:53Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "05e8b3e661112165c9a520d439226b9769f015eb93947417deb64ff03291228d"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-1-review-1-gemini-4-neon-ready-43-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified Spark 4.3 port runtime, version pins, and absence of premature version bumps in `build.sbt`, `environment.yml`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `tools/ci/get_python_version.sh`, `scripts/bump-version.py`, and `scripts/test_bump_version.py`.
- [x] Verified Fabric Runtime alias `2.2`, workspace isolation, and CI snapshot isolation across `core/src/main/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `pipeline.yaml`, `templates/publish.yml`, `project/ReleaseVersion.scala`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/test_release_version.py`, and `.github/skills/synapseml-branches/references/branch-spark4p3.md`.
- [x] Audited release tooling security and legacy ledger migration in `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py` (strict JSON depth/encoding limits, legacy OSS Maven variable migration, and optional `repository.name` validation).
- [x] Audited Scala/Python runtime and codegen changes in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/AzureMapsTraits.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, and `deep-learning/src/test/python/synapsemltest/hf/test_hugging_face_sentence_embedder_params.py`.
- [x] Audited documentation style stripping, website preview code, workflow pins, and guide/notebook syncs in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/legacyMarkdownPreprocessor.js`, `website/src/installArtifacts.js`, `website/test/installDocs.test.js`, `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`, `README.md`, `docs/Overview.md`, and `docs/Quick Examples/transformers/cognitive/_Translator.md`.
- [x] Noted supplied local validation evidence (59 Node 24 PR-preview tests passed; 115 pipeline/SBT checks passed on unchanged CI source); no commands were executed during this read-only review.

## Issues

### Issue 1: Duplicate `setServiceName` emitted in generated `DocumentTranslator.py` and `DocumentTranslator.pyi`
- **Severity**: Medium
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala
- **Line(s)**: 162-176
- **Description**: `DocumentTranslator` inherits `serviceName` as a Spark `Param[String]` from `HasServiceName` (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/search/AzureSearch.scala`). Adding `def setServiceName(self, value):` to `pyAdditionalMethods` duplicates the setter that `Wrappable.pyParamSetter` generates. `Wrappable.pythonClass` writes two `def setServiceName` methods into `DocumentTranslator.py`. `Wrappable.pythonStubClass` also writes two un-overloaded `def setServiceName(self: _T, value: str) -> _T: ...` declarations into `DocumentTranslator.pyi` because `pyStubAdditionalMethods` does not deduplicate against `paramSetters`.
- **Risk**: Static type checkers reject the duplicate un-overloaded `setServiceName` declaration in `DocumentTranslator.pyi` (`mypy` `no-redef` and `pyright` `reportRedeclaration`) for typed Python consumers importing `DocumentTranslator` or `synapse.ml.services`. Python linters flag the shadowed `setServiceName` definition in `DocumentTranslator.py` (`F811`).
- **Suggested Fix**: Import `org.apache.spark.ml.param.Param` in `DocumentTranslator.scala`. Replace `override def pyAdditionalMethods` with `override protected def pyParamSetter(p: Param[_]): String` that returns the custom `setServiceName` method when `p.name == serviceName.name` and delegates to `super.pyParamSetter(p)` otherwise (matching `OpenAIPrompt.scala` and `ContentUnderstandingParams.scala`). Add a codegen test asserting that `DocumentTranslator.py` and `DocumentTranslator.pyi` each declare `def setServiceName(` once.

### Issue 2: `strip_html_styles` skips indented HTML blocks and misparses indented code lines with fence markers
- **Severity**: Low
- **File**: tools/docgen/docgen/website_markdown.py
- **Line(s)**: 17-25
- **Description**: `_MARKDOWN` treats every line with four leading spaces or a tab as an indented code block. This skips HTML style attributes inside multi-line HTML blocks (such as `<div>\n    <img style="float: left;"/>\n</div>`) and nested list items. In addition, the fenced-code branch allows arbitrary `[ \t]*` indentation before the fence and precedes the indented-code branch. A four-space-indented code line containing an unclosed fence marker (for example, `    ```html`) matches as an open fence and consumes text to the end of the cell.
- **Risk**: Rendered HTML inside indented multi-line HTML blocks, nested lists, or content following an indented code block with a lone fence marker retains raw `style="..."` attributes and `<style>` blocks. Docusaurus MDX rejects string `style` attributes on JSX elements and breaks website builds.
- **Suggested Fix**: Restrict standalone fenced-code opening markers to zero through three leading spaces (` {0,3}`). Track blank lines, active HTML blocks, and list indentation line-by-line so `strip_html_styles` skips only CommonMark code blocks. Add unit tests in `tools/ci/tests/test_website_doctest.py` covering indented HTML inside `<div>`, nested list HTML, and an indented code block containing a lone fence marker.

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

Medium precommit review. Merge current master to Spark 4.3 before the release version change. Keep the port runtime, current published references, Fabric policy, CI isolation, guide fixes and updated action pins. Do not bump versions in this sync.. Source 8ba117abc4cc18484628feccbfb56dca3d719a8c, target/merge base 8ba117abc4cc18484628feccbfb56dca3d719a8c, staged tree 09ab52d164e7f97ee52f6ddd38743f0886bb568e, manifest 385fa4e0a40af51d8d6cc5880121de15470eb4c9596efd753c9288a9b5996bc7.
Repository six-theme requirement and human parallelism; one authorized additional full pass, stage attempt 1, 1 disjoint file-boundary parts under one manifest, six independent lenses per part. All must be clean on this exact tree. The user allows the release feature evidence folder; no ADO task ID.
Driver estimate: broad generated documentation or port sync, bounded version selection and multi-job artifact interactions, no new publisher or runtime architecture. Primary gpt-6.3-astra. Human-selected complementary gemini-4-neon, supported live reasoning levels low,medium,high,xhigh, highest xhigh. Google Choosing a Model guidance for repository engineering and large diffs. Authenticated enterprise GitHub Copilot CLI only, public OSS input; no direct third-party endpoints, private logs, or credentials. No model substitution or retry. Local evidence only; not CI or publication clearance.