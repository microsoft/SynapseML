---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 2
timestamp: "2026-12-17T10:39:21Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "5d2dab16cfdf516c0d320de58271dd951779d5aa041654c2fb65d163f87d0ec6"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-2-gemini-4-neon-combined-43-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python codegen, stub generation, and runtime UID-default wiring in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Inspected stage convention adherence across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, and `deep-learning/src/test/python/synapsemltest/hf/test_hugging_face_sentence_embedder_params.py`.
- [x] Inspected CI, version isolation, and Spark 4.3 port preservation in `pipeline.yaml`, `project/ReleaseVersion.scala`, `project/build.scala`, `environment.yml`, `tools/ci/get_python_version.sh`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `tools/ci/tests/test_pipeline_yaml.py`, `scripts/release/test_release_version.py`, and `scripts/test_bump_version.py`.
- [x] Inspected release orchestration state validation, legacy migration, and JSON depth parsing in `scripts/release/release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py`.
- [x] Inspected branch policy docs, docgen integration, and website/guide sync consistency in `.github/skills/synapseml-branches/`, `tools/docgen/docgen/channels.py`, `tools/docgen/docgen/website_markdown.py`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/test/notebookCode.test.js`, `tools/ci/tests/test_website_doctest.py`, `README.md`, `tools/docker/demo/README.md`, `docs/Reference/Docker Setup.md`, `docs/Reference/Developer Setup.md`, and `docs/Get Started/Install SynapseML.md`.

## Issues

### Issue 1: Generated Python stubs omit Optional for UID-defaulted parameters
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala
- **Line(s)**: 171-177, 339-351
- **Description**: `pyParamArg` adds a `case (_, Some(v)) if isUidDefault(v)` branch that emits `${p.name}=None` in `__init__` and `setParams` for UID-derived column defaults. `pyStubParamArgs` does not include that branch. Generated `.py` wrappers declare `=None` defaults for UID-derived parameters (such as `outputCol` and `errorCol` on `ValueIndexerModel`, `AIFoundryChatCompletion`, `OpenAIChatCompletion`, and `CognitiveServicesBaseNoHandler` subclasses), while the corresponding `.pyi` stubs still declare non-optional types such as `outputCol: str = ...`. This breaks the `Wrappable` convention that every generated `=None` parameter uses `pyStubOptionalType` (as `pyParamArg`, `pyStubParamArgs`, and `pyStubAdditionalArgument` enforce).
- **Risk**: Generated PEP 561 `.pyi` stubs contradict the generated `.py` signatures on every stage with a UID-derived default. Static type checkers (`mypy`, `pyright`) reject valid calls that pass `None` or an `Optional[str]` value to `__init__` or `setParams`, and stub-to-runtime signature checks (`stubtest`) fail on the default mismatch.
- **Suggested Fix**: Add `case (_, Some(v)) if isUidDefault(v) => Seq(s"${p.name}: ${pyStubOptionalType(pyiType)} = ...")` to `pyStubParamArgs` in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`. Add a regression assertion in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` or `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala` that verifies the generated `.pyi` stub emits `Optional[str] = ...` for UID-defaulted parameters.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution: bounded revision

The original verdict applies to tree `6de1ddb66ddc3c0c9b9d40362dd54eb4f107dbae`. The follow-up is `f8cc8bc5f48b8eef1d9efc212c876e9c2163cc5c`.

This is local evidence, not CI or release approval.

- `Wrappable.scala` uses the same static-default rule for runtime and stub signatures and takes
  the UID from an existing JVM stage. `WrappableTests.scala` checks both generated files, including
  the UID hook, constructor and setParams defaults, optional input and unchanged getter types.
- `test_featurize.py` covers constructor None, copy, set/clear, persistence and fit/transform.
  The fitted model UID differed after reload before the change. All three UID regressions passed
  with one locally built wheel on Spark 3.5, 4.0 and 4.1; 4.3 is not a wheel consumer in this matrix.
- `tools/ci/tests/test_pipeline_yaml.py` retains environment isolation but allows user-installed
  packaging. The disabled user site reproduced the import failure. All Linux helper tests passed.
