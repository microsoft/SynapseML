---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 5
round: 5
timestamp: "2026-12-17T10:44:27Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "0c9559e008ef2dd8549a42aa2fa67d1589d9c3dcba94b3c0a8061e9d26a23c7e"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-5-review-5-gemini-4-neon-combined-41-p1.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected runtime UID default codegen and Python mixin changes in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala`, `core/src/main/python/synapse/ml/core/schema/Utils.py`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/aifoundry/AIFoundryChatCompletion.scala` alongside `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIChatCompletionToolsSuite.scala`, and `core/src/test/python/synapsemltest/featurize/test_featurize.py`.
- [x] Inspected Fabric snapshot isolation and `InternalCompat` wheel-install/import-check changes in `project/ReleaseVersion.scala` and `pipeline.yaml` alongside `scripts/release/test_release_version.py` and `tools/ci/tests/test_pipeline_yaml.py`, confirming positive, negative, ordering, version-normalization, and shadowed-file cases.
- [x] Inspected notebook style-stripping changes in `tools/docgen/docgen/website_markdown.py` and `tools/docgen/docgen/channels.py` alongside `tools/ci/tests/test_website_doctest.py`, `website/test/notebookCode.test.js`, `.github/workflows/website-deploy.yml`, and `pipeline.yaml` (`CIHelpers`).
- [x] Inspected documentation and website test coverage in `website/test/guideExamples.test.js`, `website/test/installDocs.test.js`, `website/src/pages/index.js`, `website/docusaurus.config.js`, `README.md`, and referenced guides/notebooks against the supplied local validation summary.

## Issues

### Issue 1: WrappableTests omits positive assertions for generated UID-default code
- **Severity**: Low
- **File**: core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala
- **Line(s)**: 16-21
- **Description**: The test in `WrappableTests` checks output equality between two UIDs, absence of `stage_one_output`, and the static `inputCol` default. It does not assert that `pyParamArg` emits `outputCol=None` or that `pyParamDefault` emits `self._set_uid_default("outputCol")` in `core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/Wrappable.scala` (lines 171-184).
- **Risk**: A regression that replaces `outputCol=None` with a static literal default passes `WrappableTests`, `OpenAIChatCompletionToolsSuite`, and `test_featurize.py` because PySpark `@keyword_only` ignores unpassed signature defaults. The wrong signature leaks into generated Python wrappers and API docs. Dropping `self._set_uid_default("outputCol")` also passes Scala-only unit tests.
- **Suggested Fix**: Add `assert(first.contains("outputCol=None"))` and `assert(first.contains("""self._set_uid_default("outputCol")"""))` to the UID-default test in `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/WrappableTests.scala`.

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
