---
name: synapseml-branches
description: Resolve SynapseML runtime, sync and CI rules for the target branch. Use before edits, merges, tests or readiness checks on master, spark4.0, spark4.1, spark4.3 or their PRs.
compatibility: SynapseML repository with git and GitHub CLI.
---

# SynapseML branch context

Use the PR base branch, not the feature branch name, to select the runtime, sync policy and CI.

## Active branches

Only `master`, `spark4.0`, `spark4.1`, and `spark4.3` are active.
Unless the user specifies other targets, use these four for branch work, syncs and SynapseML-Internal compatibility checks.
`master` targets Spark 3.5. Do not include historical refs such as `spark3.5` without an explicit request.

The [release matrix](../../../scripts/release/release_matrix.py) selects only
`master` and `spark4.1` by default. Spark 4.0 requires explicit selection.
After the primary release, use a [separate OSS plan](../../../scripts/release/README.md#release-spark-43-separately)
for the Spark 4.3 Maven artifacts and DBC. Do not add `spark4.3` to the primary workflow.
For release operations, use the [release skill](../synapseml-release/SKILL.md).

## Workflow

1. Read root `AGENTS.md`.
2. Resolve the target:
   - For a PR, read `baseRefName` from GitHub.
   - For direct branch work, use the checked-out shared branch.
3. Read the target reference: [master](references/branch-spark3p5.md),
   [spark4.0](references/branch-spark4p0.md), [spark4.1](references/branch-spark4p1.md)
   or [spark4.3](references/branch-spark4p3.md).
   For other explicit targets, use the [fallback](references/branch-fallback.md).
4. Verify versions, dependencies, triggers, skips and test commands against the target's live sources.
5. Recheck the target before implementation, validation and any push or readiness claim.
   A changed base or target tip invalidates earlier evidence.

## Sources of truth

Read these on the target branch. Do not maintain a separate version matrix.

| Concern | Source |
| --- | --- |
| Spark and Scala versions | [build.sbt](../../../build.sbt) |
| Python and dependency constraints | [environment.yml](../../../environment.yml), plus `environment.dev.yml` where present |
| JDK selection | [pipeline.yaml](../../../pipeline.yaml), [Java templates](../../../templates), workflow jobs, environment files, and Dockerfiles |
| Selected CI suites and branch triggers | [pipeline.yaml](../../../pipeline.yaml) and the Azure definition's trigger settings |
| Databricks runtimes, pools, and notebooks | [DatabricksUtilities.scala](../../../core/src/test/scala/com/microsoft/azure/synapse/ml/nbtest/DatabricksUtilities.scala) |
| Fabric workspace runtime | [FabricWorkspaceRuntime.scala](../../../core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala) |

## Responsibilities

- Rebase ordinary PRs onto their latest target. For authorized updates to a rewritten feature branch, use `--force-with-lease`.
- Merge `master` into shared ports. Never rebase or force-push a shared port.
  After a squash, use the [last integrated master snapshot](references/branch-spark4-common.md#sync-decisions).
- Verify that CI queued the target build. Check test results by suite, not only job status.
- Treat `.github/skills/` as authoritative. `.agents/` can contain stale copies.
- If a reference is missing, state the uncertainty. For a new active target,
  add a reference from the [branch template](references/branch-template.md).

## Release checks

- Release builds require both `publishRelease: true` and `publishArtifacts: true`.
  Check the expanded `Publish` dependencies and `succeeded()` guards.
  On `master`, `spark4.1` and `spark4.3`, `testFabricE2E: true` requires `FabricE2E`.
  On `spark4.0`, exclude only the disabled Fabric job.
- If `Publish` or `Release` has no job log, inspect Azure timeline `Phase` records for skipped dependencies.
  A skipped prerequisite can skip both jobs on a green build.
  A `FabricTestCertificate` warning alone does not explain a skip.
  If the certificate or account is missing, `FabricE2E` fails at preflight when it runs.
- Carry the shared Maven Central fix across syncs: `EsrpRelease@14`, `contenttype: Maven` and `AGENT_USE_NODE24: 'true'` only in `Release`.
  Check the [pipeline tests](../../../tools/ci/tests/test_pipeline_yaml.py) against the target YAML.
- A preview, tag or successful build does not prove publication.
  Verify the upload tasks, `blob-provenance.json` and `release-provenance.json` for the approved commit and attempt.
  Compare public artifacts with their [destination-specific hashes](../../../scripts/release/README.md) separately for the Blob CDN and Maven Central.

## Keep references durable

Keep only branch purpose, compatibility constraints, porting boundaries, and
decision-changing validation rules. Link shared guidance and live sources.
PR numbers, commit IDs, build results, benchmark snapshots, and incident
narratives belong in PR descriptions or review artifacts, not branch references.
Update a reference when a branch contract changes, not after every merge.
