---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 4
timestamp: "2026-12-17T10:42:24Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "37807aa917a187f7ac0c4fb01b8a896de7b5cf53d897eb5068b6898760c576dc"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-4-gemini-4-neon-combined-43-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited Python codegen and runtime UID-default logic in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 165-186, 343-377, 610-645), `core/src/main/python/synapse/ml/core/schema/Utils.py` (lines 190-235), `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`; verified all 17 non-`ServiceParam` UID-derived `setDefault` call sites across the six Scala modules match `thisStage.uid + "_"`, and identified the missing `isUidDefault(v)` arm in `Wrappable.pyStubParamArgs`.
- [x] Verified `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala` (lines 157-182), `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py` for parameter type conversion, JVM/Python synchronization, and constructor UID inheritance.
- [x] Verified `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `FabricWorkspaceRuntimeSuite.scala`, and `FabricTestConstants.scala` preserve the Spark 4.3 workspace alias (`2.2`) and isolated `spark4.3-scala2.13` workspace policy.
- [x] Audited CI and build integration across `build.sbt`, `project/CodegenPlugin.scala`, `project/CondaPlugin.scala`, `templates/publish.yml`, `pipeline.yaml` (`FabricE2E`, `Release`, `InternalCompat`), `tools/ci/get_python_version.sh`, `tools/ci/tests/test_python_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`, confirming `SYNAPSEML_FABRIC_SNAPSHOT_ID` isolation, `EsrpRelease@14` / `AGENT_USE_NODE24` scoping, and PEP 440 wheel-version checks.
- [x] Audited release tooling (`scripts/release/release_config.py`, `scripts/release/release_ops.py`, `scripts/release/release_guard.py`, `scripts/bump-version.py`) and docgen/website integration (`tools/docgen/docgen/channels.py`, `tools/docgen/docgen/website_markdown.py`, `tools/ci/tests/test_website_doctest.py`, `website/docusaurus.config.js`, `website/sidebars.js`, `website/test/*.test.js`), confirming exact upstream master exporter integration, preserved `1.2.0` pre-bump versions, and valid relative links in `.github/skills/synapseml-branches/**` and `.github/workflows/*.yml`.
- [x] No commands or tests were executed during this read-only review; supplied local validation evidence was inspected without inferring Python wheel qualification for Spark 4.3.

## Issues

### Issue 1: Missing Optional type in generated .pyi stubs for UID-default parameters
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala
- **Line(s)**: 171-177, 343-354
- **Description**: `pyParamArg` (lines 171-177) changes UID-derived string defaults such as `outputCol` and `errorCol` to `=None` in generated `.py` files. `pyStubParamArgs` (lines 343-354) does not add the matching `isUidDefault(v)` case. Generated `.pyi` stubs therefore emit `str = ...` instead of `Optional[str] = ...` for these parameters. Every other `=None` parameter in `Wrappable.scala` (`ServiceParam`, `ComplexParam`, and `None` defaults) uses `pyStubOptionalType(pyiType)`.
- **Risk**: Static type checkers (`mypy`, `pyright`) reject valid `None` or `Optional[str]` arguments to `__init__` (for example, `ValueIndexerModel(outputCol=None)`). Stub-consistency tools (`mypy.stubtest`) fail because the runtime default `None` conflicts with the `str` stub annotation on every UID-default stage.
- **Suggested Fix**: Add `case (_, Some(v)) if isUidDefault(v) => Seq(s"${p.name}: ${pyStubOptionalType(pyiType)} = ...")` to `pyStubParamArgs` in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, or combine it with the `ComplexParam` / `None` branch. Add a Scala unit test in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` or `PyCodegenSuite.scala` that asserts `outputCol: Optional[str] = ...` in the generated `.pyi` stub for `ValueIndexerModel`.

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
