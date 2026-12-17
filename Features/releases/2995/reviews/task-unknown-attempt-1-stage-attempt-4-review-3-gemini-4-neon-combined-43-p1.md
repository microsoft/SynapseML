---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 3
timestamp: "2026-12-17T10:45:25Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "fe19879500d84f867681accdd69a947e2116640d7ed7d90f521db463a32c98fa"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-3-gemini-4-neon-combined-43-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py` for UID-derived default initialization, `from_java`/`_create_model` refresh, `clear`/`copy`, and `.py`/`.pyi` stub parity.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, and their test suites for invalid-input rejection, state preservation on failure, Py4J conversion, and Spark 4.3 Fabric alias `2.2` isolation.
- [x] Inspected `project/ReleaseVersion.scala`, `pipeline.yaml`, `templates/publish.yml`, `build.sbt`, `environment.yml`, `tools/ci/get_python_version.sh`, `tools/ci/tests/test_pipeline_yaml.py`, and `scripts/release/test_release_version.py` for `SYNAPSEML_FABRIC_SNAPSHOT_ID` validation and concurrent job isolation, `EsrpRelease@14` / `AGENT_USE_NODE24` scoping, `InternalCompat` wheel version/content guards, and preserved Spark 4.3 unbumped runtime versions.
- [x] Inspected `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py` for `strict_json` multi-encoding/depth-limit guards, escaped-string boundary handling, legacy OSS Maven operation acceptance and state migration, and omitted `repository.name` normalization.
- [x] Inspected `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `.github/workflows/website-deploy.yml`, `.github/workflows/codeql.yml`, `.github/workflows/scorecards.yml`, `tools/ci/tests/test_website_doctest.py`, `website/src/pages/index.js`, `website/docusaurus.config.js`, `website/test/{notebookCode,installDocs,guideExamples}.test.js`, and modified notebooks/docs against the branch-sync and upstream-exporter scope.
- [x] Confirmed supplied validation evidence notes Spark 4.3 passed focused Scala checks and is outside the primary Python wheel consumer matrix; no tests were executed during this read-only review.

## Issues

### Issue 1: Generated .pyi stubs omit Optional for UID-derived parameter defaults
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala
- **Line(s)**: 171-177, 339-351
- **Description**: `pyParamArg` emits `=None` in generated `.py` `__init__` and `setParams` signatures for parameters whose default matches `isUidDefault(v)`. `pyStubParamArgs` does not handle `isUidDefault(v)`. Generated `.pyi` stubs therefore declare non-optional types such as `outputCol: str = ...` while the runtime wrapper defaults to `None`.
- **Risk**: Static type checkers (`mypy` and `pyright`) reject valid `None` and `Optional[str]` arguments for UID-default parameters in `__init__` and `setParams`. Stub verification tools (`mypy.stubtest`) fail because the runtime `None` default conflicts with the non-optional `.pyi` type.
- **Suggested Fix**: Add `case (_, Some(v)) if isUidDefault(v) => Seq(s"${p.name}: ${pyStubOptionalType(pyiType)} = ...")` to `pyStubParamArgs` before `case _`. Add a test in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` or `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala` that asserts `Optional[str] = ...` in the generated `.pyi` stub.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver resolution: bounded revision

The original verdict applies to tree `6de1ddb66ddc3c0c9b9d40362dd54eb4f107dbae`. The follow-up is `f8cc8bc5f48b8eef1d9efc212c876e9c2163cc5c`.
This report was exposed to prior feedback and is excluded from independent coverage.
This is local evidence, not CI or release approval.

- `Wrappable.scala` uses the same static-default rule for runtime and stub signatures and takes
  the UID from an existing JVM stage. `WrappableTests.scala` checks both generated files, including
  the UID hook, constructor and setParams defaults, optional input and unchanged getter types.
- `test_featurize.py` covers constructor None, copy, set/clear, persistence and fit/transform.
  The fitted model UID differed after reload before the change. All three UID regressions passed
  with one locally built wheel on Spark 3.5, 4.0 and 4.1; 4.3 is not a wheel consumer in this matrix.
- `tools/ci/tests/test_pipeline_yaml.py` retains environment isolation but allows user-installed
  packaging. The disabled user site reproduced the import failure. All Linux helper tests passed.
