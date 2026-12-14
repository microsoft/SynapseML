---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 3
stage_attempt: 1
round: 1
timestamp: "2026-12-04T20:33:23Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "592830b774415ebf8b53d2820d5edc7123abb5dc486f8bc5125de1ade0aae583"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-3-stage-attempt-1-review-1-gemini-4-carbon.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` for thread-local owner propagation, Spark `TaskContext` fallback, and one-shot periodic `watch` cancellation semantics.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` and `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` for nested bounded-scope attachment, immediate recursive cancellation, shared drain timeout, and interruption/abort-thread invariants.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` for `AsyncClient` owner propagation and deferred iterator cancellation guards.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala`, `ContentUnderstandingLogging.scala`, `ContentUnderstandingBudget.scala`, `ContentUnderstandingThrottling.scala`, `ContentUnderstandingSubmissionSuite.scala`, and `ContentUnderstandingThrottlingSuite.scala` to verify per-operation HTTP clients, separated deadline-expiration vs. cancellation abort tracking, pre-dispatch cancellation checks, and no-replay behavior during `Retry-After` waits.
- [x] Reviewed supplied validation metadata in the review plan without executing commands (`sourceDiffSha256: 6D47DE67DCBA36A7823D1372599CBFC34A9194B353FCC08267716BD2EB925201`).

## Issues

### Issue 1: Concurrent child/parent `Scope.drain` cancels the shared abort `FutureTask`, interrupting in-progress aborts and failing outer `close()`
- **Severity**: High
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 159-186, 199-227
- **Description**: `Scope.drain` intentionally runs outside `cleanupLock` so an outer scope and a child scope's direct caller can both drain the child concurrently, sharing the same `abortWork: Option[FutureTask[Unit]]`. However, `drain` still calls `abort.cancel(true)` whenever `abort.get(remaining, TimeUnit.NANOSECONDS)` throws `InterruptedException` or `TimeoutException` (lines 219-225). In standard nested usage where an outer bounded worker `W_outer` consumes an inner bounded iterator (`child.next()`/`hasNext` wrapped in `guarded`, or `try ... finally child.close()`), calling `outer.close()` runs `outer.cancel()`, which cancels `child` first (line 165, starting `child`'s abort `FutureTask`) and then calls `outer.pool.shutdownNow()` (line 166), interrupting `W_outer`. When `W_outer` enters `child.close()` -> `child.drain` and receives that interrupt during `abort.get(...)`, `W_outer` executes `abort.cancel(true)`. Additionally, if an earlier `child.close()` times out and calls `abort.cancel(true)` on an uninterruptibly stuck `request.abort()`, `FutureTask` transitions immediately to `CANCELLED` while the abort thread is still running.
- **Risk**: (1) `W_outer` calling `abort.cancel(true)` interrupts `child`'s `synapseml-http-abort` thread mid-pass (potentially leaving remaining `activeRequests` unaborted) and marks the shared `FutureTask` `CANCELLED`; when `outer.drain` then calls `abort.get(...)` on the un-interrupted caller of `outer.close()`, `FutureTask.get` immediately throws `CancellationException`, failing `outer.close()` even when all requests and workers stop cleanly within the drain budget. (2) If an abort thread is uninterruptibly stuck after a prior timeout cancelled the `FutureTask`, a concurrent or subsequent `outer.close()` immediately receives `CancellationException` in 0ns instead of waiting up to its shared drain budget and reporting unconfirmed abort quiescence (`IllegalStateException`).
- **Suggested Fix**: Track the abort `Thread` alongside completion state without calling `FutureTask.cancel(true)` (so completion only occurs when the abort thread actually exits), and track active drainers across the scope and its ancestors (incrementing before `cancel()` interrupts workers and decrementing in `drain`'s `finally`). Only interrupt the abort `Thread` when a drainer's budget times out or when `InterruptedException` leaves zero active drainers on the scope and its ancestors.

### Issue 2: Child `Scope.drain` `finally` re-interrupts the caller thread before parent `drain` finishes its own abort and worker waits
- **Severity**: Medium
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 200-237
- **Description**: `Scope.drain` clears `Thread.interrupted()` once on entry (line 202) so subsequent cleanup waits can still run, and restores `if (interrupted) Thread.currentThread().interrupt()` in its `finally` block (line 235). Because `drain` is now recursive (`children.asScala.foreach(child => attempt(child.drain(started)))` at line 214), if the thread calling `outer.close()` is interrupted while inside a child's `drain`, the child's `finally` block re-asserts `Thread.currentThread().interrupt()` before returning to `outer.drain` (and any subsequent sibling child's `drain` clears and re-asserts it again in its own `finally`). `outer.drain`'s `attempt` helper catches `InterruptedException` without clearing the re-asserted thread interrupt flag.
- **Risk**: When `outer.drain` proceeds to `work.foreach(abort.get(remaining, TimeUnit.NANOSECONDS))` and `pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)` (lines 215-231), `Thread.currentThread().isInterrupted` is already `true`. If `outer` has no direct requests (`work.isEmpty`, the common nested case), `outer.pool.awaitTermination` immediately throws `InterruptedException` in 0ns without waiting for `outer`'s workers within the remaining shared drain timeout; if `outer` has direct requests, `abort.get` immediately throws `InterruptedException` without waiting.
- **Suggested Fix**: Clear and fold the thread's interrupt status after each `attempt` (e.g., `interrupted = Thread.interrupted() || interrupted` in a `finally` inside `attempt`), or split `drain` into a non-restoring recursive helper and restore `Thread.currentThread().interrupt()` only once in the outermost `drain` call.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

## Driver Decision

{
  "tier": "Medium",
  "source": "Driver complexity assessment; user requested formal exact-commit review; user exact Carbon preference",
  "changeSize": "Eight Scala source/test files in core and cognitive, including cancellation during retry waits.",
  "cyclomaticComplexity": "Cross-thread ownership, cancellation races, deadline and no-replay invariants with bounded localized scope",
  "rationale": "Six independent specialist lenses, one batch; no automatic fix loop",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": [
    "gemini-4-carbon"
  ],
  "reasoning": "Exact live catalog and CLI capability: low,medium,high; selected high",
  "modelAccess": "Microsoft enterprise-managed session; installed authenticated GitHub Copilot CLI; verified lastLoggedInUser. No vendor API, no yolo.",
  "overrideSource": "User prefers exact gemini-4-carbon for reviews",
  "reviewedCommit": "Local index based on 4164689dc2; source identified by sourceDiffSha256, not the published head.",
  "baseCommit": "c0cbc166433bf46718d7ed8282a5d9de90a7e807",
  "task": 5951865,
  "sourceDiffSha256": "6D47DE67DCBA36A7823D1372599CBFC34A9194B353FCC08267716BD2EB925201",
  "validation": "JDK 11: full compile/test compile, main and test scalastyle, 60 core, 29 submission, 3 deadline, 2 replay and 1 focused throttling test passed. Pinned Black passed on unchanged Python. Nested timeout regression failed on the preceding implementation and passed within one shared drain budget.",
  "gate": "Top-level attempt 3 stage attempt 1; six independent Carbon lenses; preserve prior attempts. No shared wall-clock cutoff or automatic retry."
}
