---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 4
round: 6
timestamp: "2026-12-17T10:42:48Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "f680dbc66897e6fda5f7083c13c6b942e735199c6de3d0a33186b951cb493963"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-4-review-6-gemini-4-neon-combined-43-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala` for runtime wrapper and `.pyi` stub parity on UID-derived defaults.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, and `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py` for parameter validation, naming clarity, and setter synchronization.
- [x] Inspected `pipeline.yaml`, `project/build.scala`, `environment.yml`, `tools/ci/get_python_version.sh`, and `tools/ci/tests/test_pipeline_yaml.py` for `FabricE2E` snapshot isolation, `Release` Node 24/ESRP pinning, and `InternalCompat` wheel installation and import checks.
- [x] Inspected `scripts/release/release_config.py`, `scripts/release/release_ops.py`, `scripts/release/test_release_ops.py`, and `scripts/release/test_release_version.py` for O(N) JSON depth checking, omitted repository-name handling, and legacy OSS Maven ledger migration.
- [x] Inspected `.github/skills/synapseml-branches/SKILL.md`, `.github/skills/synapseml-branches/references/branch-*.md`, `docs/`, `website/docusaurus.config.js`, `website/src/pages/index.js`, `website/test/notebookCode.test.js`, and `tools/ci/tests/test_website_doctest.py` for documentation link accuracy and Spark 4.3 port preservation.
- [x] Verified caller-supplied validation evidence scope without running commands; did not infer Spark 4.3 Python wheel qualification from the primary-wheel matrix.

## Issues

### Issue 1: Generated `.pyi` stubs omit `Optional` for UID-derived parameter defaults
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala
- **Line(s)**: 339-352
- **Description**: `pyParamArg` (lines 171-177) now emits `${p.name}=None` for UID-derived string defaults matched by `isUidDefault` (lines 166-169). `pyStubParamArgs` (lines 339-352) does not handle `isUidDefault`. It emits `${p.name}: $pyiType = ...` instead of `Optional[$pyiType] = ...` in generated `.pyi` stubs for stages with UID-derived defaults, including `ValueIndexerModel`, `TrainClassifier`, `ImageTransformer`, and `CognitiveServicesBase` subclasses.
- **Risk**: PEP 561 type checkers (Pylance, Pyright, mypy) read the `.pyi` stub before the `.py` implementation. They reject valid calls that pass `None` or an `Optional[str]` variable to UID-defaulted column parameters (for example, `ValueIndexerModel(outputCol=None)`). Stub-to-runtime signature checks also fail because the `.py` parameter defaults to `None` while the `.pyi` annotation excludes `None`.
- **Suggested Fix**: Add `case (_, Some(v)) if isUidDefault(v) => Seq(s"${p.name}: ${pyStubOptionalType(pyiType)} = ...")` to `pyStubParamArgs` in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`. Add a regression test in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala` or `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala` that invokes `makePyFile` on a stage with a UID-derived default and verifies that the generated `.pyi` file declares `Optional[str] = ...` for that parameter.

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
