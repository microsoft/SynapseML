# Spark 4.0 branch context

Use the [shared Spark 4 rules](branch-spark4-common.md) and
[live configuration sources](../SKILL.md#sources-of-truth).
Check portable fixes from Spark 4.1 against this branch's own runtime.

## Preserve these differences

- `LongOffset` is in `...execution.streaming`, not the Spark 4.1
  `...execution.streaming.runtime` package.
- Python `BinaryType` values are `bytearray`, not Spark 4.1's `bytes`.
- Keep the Python 3.12 wheels and NumPy 1 ABI for pandas 2.0.3.
  Do not import Spark 4.1's unpinned NumPy or Python 3.13 wheels.
- Keep the explicit `SAR.ItemAffinity` structure and named affinity fields.
  Reintroducing an untyped `Seq[Row]` UDF can cause `UnboundRowEncoder`.
- Preserve the branch's local `JAVA_HOME` fallback and the shared R generation,
  connection, and nested-stage loading rules.

## Runtime boundaries

- Check both Databricks profiles against DBR 17.3 for Spark 4.0.
- Horovod wheels must match this runtime's Python and PyTorch. A wheel that
  works on Spark 4.1 does not establish compatibility here.
- Fabric has no compatible managed Spark 4.0 runtime.
  Keep `FabricE2E` at `condition: false` even though `testFabricE2E` defaults to true.
  Keep it out of the release `Publish` dependencies and the corresponding test expectations.
  Preserve `succeeded()` and all other enabled gates, including both Databricks jobs.
  A certificate fetch does not mean that Fabric tests ran.
  See [release checks](../SKILL.md#release-checks).
