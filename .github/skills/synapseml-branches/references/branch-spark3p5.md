# Master branch context

`master` is the canonical Spark 3.5 branch. Land portable fixes here before
the [port sync](branch-spark4-common.md#sync-decisions).
Do not substitute the historical `spark3.5` branch.

## Compatibility boundaries

- Check the [target sources](../SKILL.md#sources-of-truth) for Scala 2.12, Python 3.11 and JDK 11.
  Keep `synapseml_2.12` and the release version without a Spark suffix.
- Check the JDK used by each setup, compilation, publication, and compatibility
  job. A Java setup template does not control every stage. Shared helpers must
  use APIs supported by the oldest JDK that actually builds them.
- Class-loader APIs can differ across JDK generations. A launcher that compiles
  on a newer JDK can still break older build stages.
- Apply the [portable sync lessons](branch-spark4-common.md#portable-sync-lessons)
  to codegen, defaults, package exports, and artifact coordinates here too.
  Validate against master's own runtime and Scala version.

## Runtime and release checks

- Check both Databricks profiles against DBR 14.3.
  For `FabricE2E`, verify that the workspace uses Fabric Runtime 1.3, not the Spark 4.1 default.
  The job payload alone does not select the workspace runtime.
- Apply the [release checks](../SKILL.md#release-checks) to the primary build.
  Master PRs do not automatically replay patches on Spark 4.1.
  Verify the affected suites on each target port after the merge.
