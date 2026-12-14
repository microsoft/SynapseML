---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 4
timestamp: "2026-12-04T19:12:11Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "33d98dbd085aa1307c65e434ce1831f0b02de1b4d0a95353743eac6f39b1c0c3"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-1-stage-attempt-2-review-4-gemini-4-carbon.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` (lines 1-41) for `ThreadLocal` save/restore invariants, `TaskContext` fallback semantics, and `watch` scheduling behavior.
- [x] Traced cross-thread ownership, request registration, and exception precedence (`InterruptedException` vs `TaskKilledException` vs `CancellationException`) across `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` (lines 43-255), `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala` (lines 50-87), and `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala` (lines 84-90, 129-145, 532-554).
- [x] Verified Content Understanding deadline scheduling, cancellation checks, and task metadata logging in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala` (lines 114-142, 247-253, 340-391) and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingLogging.scala` (lines 38-40).
- [x] Audited unit test logic and before/after behavior in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` (lines 152-180), `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala` (lines 33-47), and `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` against supplied validation evidence (`54 core + 6 CU tests passed; scalastyle and production/test compilation passed`).

## Issues

### Issue 1: `RequestCancellation.watch` repeatedly invokes `onCancel` on every poll interval after cancellation
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`
- **Line(s)**: 18-23
- **Description**: `isCancelled` is monotonic (`task.exists(t => t.isInterrupted() || t.isCompleted())`, and `cancelled.get() || owner.isCancelled` in `CancellableRequests.Scope`). However, `watch` schedules `override def run(): Unit = if (isCancelled) onCancel` via `scheduleWithFixedDelay` without a one-shot guard or self-cancellation once `isCancelled` becomes `true`. Unless the `onCancel` body itself cancels the returned `ScheduledFuture`, `watch` re-executes `onCancel` every `pollMs` milliseconds until external cleanup runs.
- **Risk**: `RequestCancellation.watch` is `private[ml]` with an event-style `onCancel: => Unit` parameter; any caller passing a non-idempotent callback without its own `AtomicBoolean` guard will run `onCancel` repeatedly every `pollMs` ms after cancellation. Even in `ContentUnderstandingProtocol.DeadlineControl.schedule` (which guards `request.abort()` via `fired.compareAndSet(false, true)`), the scheduled task continues waking up on the 4-thread `DeadlineExecutor` every 50 ms until `exchangeBeforeDeadline` unwinds and calls `DeadlineControl.release`.
- **Suggested Fix**: Make `watch` one-shot and self-cancelling once `isCancelled` is observed, handling immediate (`initialDelayMs == 0L`) execution safely without `lazy val` lock inversion:
  ```scala
  def watch(executor: ScheduledExecutorService, initialDelayMs: Long, pollMs: Long)
           (onCancel: => Unit): Option[ScheduledFuture[_]] = {
    if (!canCancel) None else {
      val fired = new AtomicBoolean(false)
      val handle = new AtomicReference[ScheduledFuture[_]]()
      val future = executor.scheduleWithFixedDelay(new Runnable {
        override def run(): Unit = if (isCancelled && fired.compareAndSet(false, true)) {
          try onCancel finally Option(handle.get()).foreach(_.cancel(false))
        }
      }, initialDelayMs, pollMs, TimeUnit.MILLISECONDS)
      handle.set(future)
      if (fired.get()) future.cancel(false)
      Some(future)
    }
  }
  ```

### Issue 2: New `DeadlineControl` test passes without the change and leaves bounded-scope watch propagation untested
- **Severity**: Low
- **File**: `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala`
- **Line(s)**: 33-47
- **Description**: The new test invokes `ContentUnderstandingProtocol.DeadlineControl.schedule` directly on the thread inside `TaskContextTestSupport.withContext(context)`. Prior to this commit, `AsyncClient.currentTaskContext` already resolved `Option(TaskContext.get())` to `Some(context)` and `DeadlineControl.schedule` already polled `owner.isInterrupted() || owner.isCompleted()`, so this test would pass without any of the production changes. Meanwhile, neither of the two new data-flow paths enabled by `RequestCancellation.current.watch` and `Scope.canCancel` is exercised: (1) scheduling `DeadlineControl.schedule` on a `CancellableRequests.map` worker thread (where `TaskContext.get()` is `null` and ownership comes from `RequestCancellation.withOwner`), and (2) aborting a watched request when an unowned `CancellableRequests.map` scope closes (`task = None`, relying on `override private[http] def canCancel: Boolean = true` at `CancellableRequests.scala:83`). Removing `override private[http] def canCancel: Boolean = true` from `CancellableRequests.Scope` would leave all existing and new tests green.
- **Risk**: A regression in `CancellableRequests.Scope.canCancel` or `RequestCancellation` propagation into `DeadlineControl.schedule` on bounded worker threads would not fail any test, allowing in-flight Content Understanding HTTP requests to remain un-aborted until their operation deadline after an enclosing bounded scope closes or its Spark task completes.
- **Suggested Fix**: Extend `ContentUnderstandingSubmissionSuite` to schedule `DeadlineControl.schedule` from inside `CancellableRequests.map` both (a) under `TaskContextTestSupport.withContext(context)` followed by `context.complete()`, and (b) without a `TaskContext` followed by closing the `CancellableRequests.map` iterator, asserting that `request.abort()` fires before the operation deadline in both cases.

### Issue 3: Inaccurate `CancellationException` message when cancelled by a bounded scope without a Spark task
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`
- **Line(s)**: 59
- **Description**: Previously, `AsyncClient.isTaskCancelled` and `ContentUnderstandingProtocol.checkInterrupted()` (`ContentUnderstandingProtocol.scala:248-249`) could only observe `true` when an owning Spark `TaskContext` existed and was interrupted or completed. After generalizing `RequestCancellation.isCancelled` to include `CancellableRequests.Scope` closure when `task` is `None` (as exercised in `VerifyClients.scala:172-180`), both sites still unconditionally throw `new CancellationException("The owning Spark task has ended.")` even when `owner.task` is `None` and no Spark task exists.
- **Risk**: Driver-side or non-Spark callers using bounded `CancellableRequests` scopes receive a misleading exception message attributing scope closure to a non-existent Spark task ending, complicating failure diagnosis.
- **Suggested Fix**: Derive the cancellation message from `RequestCancellation` (for example, `"The owning Spark task has ended."` when `task.isDefined` and `"The owning HTTP request scope has ended."` when `task.isEmpty`) and use it in `AsyncClient.withOwner` and `ContentUnderstandingProtocol.checkInterrupted()`.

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

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending