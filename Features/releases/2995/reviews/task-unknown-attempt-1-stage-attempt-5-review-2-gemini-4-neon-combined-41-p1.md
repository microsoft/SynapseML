---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 2
timestamp: "2026-12-17T10:40:40Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "2d0639cfcaf140c5be8f19d8630f5635588dcc39276b6c9e1202d63ba4c67c69"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-5-review-2-gemini-4-neon-combined-41-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python codegen, runtime wrapper defaults, stub generation, and inheritance changes in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/main/python/synapse/ml/stages/UDFTransformer.pyi`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Verified compatibility of `_set_uid_default` and `_transfer_params_from_java` against stage-specific Python overrides in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPython.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptPythonOverrides.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingParams.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSuite.scala`.
- [x] Inspected Fabric snapshot isolation, InternalCompat wheel installation, and PEP 440 version verification in `project/ReleaseVersion.scala`, `project/build.scala`, `build.sbt`, `pipeline.yaml`, `templates/publish.yml`, `tools/ci/get_python_version.sh`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Inspected Markdown-aware HTML style stripping and website integration in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, and `website/test/notebookCode.test.js`, confirming preservation of code cells and the upstream `MarkdownExporter` flow.
- [x] Inspected Spark 4.1 branch policy compliance, workflow action pins, and documentation/website updates across `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`, `README.md`, `docs/Overview.md`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `docs/Reference/Developer Setup.md`, `docs/Reference/Dotnet Setup.md`, `docs/Reference/Quickstart - LightGBM in Dotnet.md`, `tools/docker/demo/README.md`, `tools/docker/demo/Dockerfile`, `tools/docker/demo/init_notebook.py`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/src/installArtifacts.js`, `website/test/published-spark-ports.lock`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, and modified notebooks and quick examples.
- [x] Reviewed supplied local validation evidence without executing commands in this read-only review.

## Issues

### Issue 1: Generated Python type stubs omit Optional for UID-defaulted parameters
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala
- **Line(s)**: 171-184, 339-351
- **Description**: `PythonWrappable.pyParamArg` now emits `=None` for parameters whose Scala default matches `isUidDefault`. `PythonWrappable.pyStubParamArgs` omits the `isUidDefault` branch and still emits a non-optional type such as `outputCol: str = ...`. Every other `=None` branch in `PythonWrappable` (`ServiceParam`, `ComplexParam`, `None` default, and `pyStubAdditionalArgument`) emits `Optional[...]`.
- **Risk**: Generated `.pyi` stubs disagree with generated `.py` signatures on stages with UID-derived column defaults. Static type checkers such as mypy and pyright reject calls that pass `None` or `Optional[str]` to these parameters. At runtime, `__init__` accepts `None` as the literal parameter default.
- **Suggested Fix**: Add `case (_, Some(v)) if isUidDefault(v) => Seq(s"${p.name}: ${pyStubOptionalType(pyiType)} = ...")` to `pyStubParamArgs` in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`. Add a stub assertion in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` or `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`. Verify that the generated `.pyi` file declares `outputCol: Optional[str] = ...` for a UID-defaulted stage such as `ValueIndexerModel`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution: bounded revision

The original verdict applies to tree `30afff0f6306dd893a8dca5483bde4c044c5d1d2`. The follow-up is `11b1817c98308aab195d676ea9758bddd4d0cbd4`.

This is local evidence, not CI or release approval.

- `Wrappable.scala` uses the same static-default rule for runtime and stub signatures and takes
  the UID from an existing JVM stage. `WrappableTests.scala` checks both generated files, including
  the UID hook, constructor and setParams defaults, optional input and unchanged getter types.
- `test_featurize.py` covers constructor None, copy, set/clear, persistence and fit/transform.
  The fitted model UID differed after reload before the change. All three UID regressions passed
  with one locally built wheel on Spark 3.5, 4.0 and 4.1; 4.3 is not a wheel consumer in this matrix.
- `tools/ci/tests/test_pipeline_yaml.py` retains environment isolation but allows user-installed
  packaging. The disabled user site reproduced the import failure. All Linux helper tests passed.
