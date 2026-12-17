---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 11
round: 6
timestamp: "2026-12-17T10:40:28Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "57ecbe5408a56f3bae45edc637af0cbf50ecc18219d0658c17da58d26fce9cb0"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-11-review-6-gemini-4-neon-combined-master-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected Python codegen, stub generation, and runtime UID-default handling in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, `core/src/main/python/synapse/ml/core/serialize/java_params_patch.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Verified Fabric snapshot isolation, error messages, and CI observability across `project/ReleaseVersion.scala`, `pipeline.yaml`, `templates/publish.yml`, `build.sbt`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Audited 1.2.1 documentation, release metadata, Docker/Zeppelin scripts, and Part 1/3 versioned doc preservation across `README.md`, `website/docusaurus.config.js`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `docs/Get Started/Install SynapseML.md`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, modified `docs/` guides and notebooks, and `website/versioned_docs/version-1.2.1/` (no stale `1.2.0`, `1.1.3`, `1.0.13`, or `SNAPSHOT` strings found).
- [ ] Local test execution omitted (read-only review; relied on source inspection and supplied validation evidence).

## Issues

### Issue 1: Generated Python type stubs omit Optional for UID-default parameters
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`
- **Line(s)**: 339-352
- **Description**: `pyParamArg` (lines 171-177) now generates `=None` for parameters whose default value starts with the codegen stage UID. `pyStubParamArgs` (lines 339-352) does not check `isUidDefault(v)` and falls through to `case _`. Generated `.pyi` stubs therefore declare non-optional types (for example, `outputCol: str = ...`) in `__init__` and `setParams` for stages such as `ValueIndexerModel`, `OpenAIChatCompletion`, and `AIFoundryChatCompletion`, while the generated `.py` wrappers default those parameters to `None`.
- **Risk**: Static type checkers (`mypy`, `pyright`, Pylance) reject valid calls that pass `None` or an `Optional[str]` variable to `__init__` or `setParams`. Stub-to-runtime validators (such as `mypy.stubtest`) report a default-type mismatch between the `.py` wrapper and its `.pyi` stub.
- **Suggested Fix**: Add a `case (_, Some(v)) if isUidDefault(v)` branch in `pyStubParamArgs` that emits `s"${p.name}: ${pyStubOptionalType(pyiType)} = ..."` to match `pyParamArg`. Add a codegen test in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyCodegenSuite.scala` that verifies UID-derived defaults emit `Optional[str] = ...` in the generated `.pyi` stub while `get<Param>` and `set<Param>` remain non-optional.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver resolution: bounded revision

The original verdict applies to tree `bc6e1ffe81714bd6bb2bcc3c471fdfa92c7dd087`. The follow-up is `2b6a1656833aed6fd51784b0c4dc431dcaf1c605`.

This is local evidence, not CI or release approval.

- `Wrappable.scala` uses the same static-default rule for runtime and stub signatures and takes
  the UID from an existing JVM stage. `WrappableTests.scala` checks both generated files, including
  the UID hook, constructor and setParams defaults, optional input and unchanged getter types.
- `test_featurize.py` covers constructor None, copy, set/clear, persistence and fit/transform.
  The fitted model UID differed after reload before the change. All three UID regressions passed
  with one locally built wheel on Spark 3.5, 4.0 and 4.1; 4.3 is not a wheel consumer in this matrix.
- `tools/ci/tests/test_pipeline_yaml.py` retains environment isolation but allows user-installed
  packaging. The disabled user site reproduced the import failure. All Linux helper tests passed.
