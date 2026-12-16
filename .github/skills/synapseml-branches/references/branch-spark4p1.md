# Spark 4.1 branch context

Use the [shared Spark 4 rules](branch-spark4-common.md) and
[live configuration sources](../SKILL.md#sources-of-truth).
Treat non-version-specific fixes as candidates for master and Spark 4.0.

## Preserve these differences

- `LongOffset` is in `...execution.streaming.runtime`. The Spark 4.0 import
  does not compile here.
- Python `BinaryType` values are `bytes`, not Spark 4.0's `bytearray`.
  Preserve `ImageTransformer.toNDArray`'s `np.frombuffer` handling;
  `np.asarray(..., dtype=np.uint8)` treats `bytes` as a scalar string.
- Use Python 3.13 wheels for the branch environment. Keep NumPy unpinned.
  Spark 4.0's NumPy pin has no Python 3.13 wheel.
- Petastorm's local and worker-side compatibility paths are shared Spark 4
  requirements, not an interpreter-specific workaround.
- SAR uses `Seq[Row]` affinity pairs here. Spark 4.0's `SAR.ItemAffinity`
  encoder workaround is not automatically required on this branch; validate
  schema and recommendation behavior before changing that representation.

## Fabric and validation

- `FabricE2E` is enabled by default. Preserve the success, `runTests`, parameter,
  test-impact and non-fork guards. If selected, its failures fail the build.
  Keep the conditional `Publish` dependency in the [release checks](../SKILL.md#release-checks).
- Verify Fabric Runtime 2.0 for Spark 4.1 in `FabricWorkspaceRuntime.scala`
  and the actual workspace settings. Neither the workspace name nor the job payload selects the runtime.
- Check both Databricks profiles against DBR 18.0.
- Check streaming-suite scheduling and shared GPU capacity as described in the
  common rules. Replay compilation is not full Spark 4.1 validation.
