---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 6
timestamp: "2026-12-04T18:59:13Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "fe465b07197bb3b229ea01cf668956ee63e9bb9e3d8d8142881819c78a8e007c"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-1-stage-attempt-2-review-6-gemini-4-carbon.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` (lines 1-41) for thread-local ownership precedence, allocation profile, scheduler lifecycle in `watch`, and documentation coverage.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` (lines 20-255), `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala` (lines 48-90), and `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala` (lines 130-620) for cross-thread cancellation propagation, exception diagnostics, and call-site frequency.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingLogging.scala` (lines 1-65), `ContentUnderstandingProtocol.scala` (lines 55-145, 245-390), and `ContentUnderstandingBudget.scala` (lines 1-60) for `DeadlineExecutor` interaction, task-context logging, and streaming read checks.
- [x] Inspected test coverage in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` (lines 149-185), `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` (lines 1-380), `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala` (lines 30-50), `scalastyle-config.xml`, and caller-supplied validation evidence (`54 core + 6 CU tests passed; scalastyle and production/test compilation passed`; no tests executed in this review session).

## Issues

### Issue 1: `RequestCancellation.watch` keeps polling and re-invoking `onCancel` after cancellation
- **Severity**: Medium
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`
- **Line(s)**: 18-23
- **Description**: `watch` schedules a `Runnable` via `executor.scheduleWithFixedDelay(..., initialDelayMs, pollMs, TimeUnit.MILLISECONDS)` that executes `if (isCancelled) onCancel` on every tick without guarding `onCancel` as one-shot or cancelling its own `ScheduledFuture` once cancellation is observed (`isCancelled` is monotonic across both `RequestCancellation` and `CancellableRequests.Scope`).
- **Risk**: In `ContentUnderstandingProtocol.DeadlineControl.schedule` (`ContentUnderstandingProtocol.scala:129-132`), `watch` runs with `initialDelayMs = 0L` and `pollMs = 50L` on `DeadlineExecutor`, a JVM-wide 4-thread pool (`MaxConcurrentDeadlineAborts = 4`). After cancellation fires `request.abort()`, if `client.execute` does not unwind immediately (e.g., blocked in native DNS resolution or socket teardown before `DeadlineControl.release` runs), the watcher stays queued and wakes `DeadlineExecutor` 20 times per second per in-flight request. Additionally, `watch` is `private[ml]` and names its parameter `onCancel`; any caller without its own `AtomicBoolean` guard—or racing with `initialDelayMs = 0L` before `watch` returns the `ScheduledFuture`—will have `onCancel` invoked repeatedly every `pollMs`.
- **Suggested Fix**: Make `watch` fire `onCancel` at most once and self-cancel its `ScheduledFuture` (which immediately purges the task on executors with `setRemoveOnCancelPolicy(true)`), handling the `initialDelayMs = 0L` publication race without `null` literals:
  ```scala
  def watch(executor: ScheduledExecutorService, initialDelayMs: Long, pollMs: Long)
           (onCancel: => Unit): Option[ScheduledFuture[_]] = {
    if (!canCancel) None else {
      val triggered = new AtomicBoolean(false)
      val handle = new AtomicReference[ScheduledFuture[_]]()
      val future = executor.scheduleWithFixedDelay(new Runnable {
        override def run(): Unit = {
          if (isCancelled && triggered.compareAndSet(false, true)) {
            try onCancel finally Option(handle.get()).foreach(_.cancel(false))
          }
        }
      }, initialDelayMs, pollMs, TimeUnit.MILLISECONDS)
      handle.set(future)
      if (triggered.get()) future.cancel(false)
      Some(future)
    }
  }
  ```

### Issue 2: Non-task scope cancellations report `"The owning Spark task has ended."` and route through `isTaskCancelled`
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`
- **Line(s)**: 54-60
- **Description**: `RequestCancellation` broadens ownership beyond Spark `TaskContext` to include bounded `CancellableRequests.Scope` instances, which can close or time out on the driver (`task = None`, as exercised in `VerifyClients.scala:172-180`) or close early inside a still-running Spark task. However, `AsyncClient.withOwner` (`Clients.scala:59`) and `ContentUnderstandingProtocol.checkInterrupted()` (`ContentUnderstandingProtocol.scala:249`) still throw `new CancellationException("The owning Spark task has ended.")` whenever `isCancelled` is `true`. Inside `AsyncClient.withOwner(owner)`, line 59 also calls `isTaskCancelled`, re-reading the `ThreadLocal` when `owner` is already in scope and using a task-specific name for general owner cancellation.
- **Risk**: Driver-side or iterator-scoped cancellations emit stack traces claiming a Spark task ended when no Spark task exists or when the Spark task is still healthy, misdirecting production troubleshooting toward executor/stage failures instead of bounded HTTP scope closure.
- **Suggested Fix**: Expose `def cancellationMessage: String = "The owning Spark task has ended."` on `RequestCancellation`, override it in `CancellableRequests.Scope` (`override def cancellationMessage: String = if (owner.isCancelled) owner.cancellationMessage else "The owning HTTP request scope has closed."`), and check `if (owner.isCancelled) throw new CancellationException(owner.cancellationMessage)` in `AsyncClient.withOwner` and `ContentUnderstandingProtocol.checkInterrupted()` (retaining `private[ml] def isTaskCancelled: Boolean` on `AsyncClient` for JVM binary compatibility).

### Issue 3: `RequestCancellation.current` allocates wrapper objects on hot streaming-read and poll loops
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`
- **Line(s)**: 30-32
- **Description**: `RequestCancellation.current` uses `Option(Active.get()).getOrElse { Option(TaskContext.get()).fold(Unowned)(task => new RequestCancellation(Some(task))) }`. In Scala 2.12, every call boxes `Active.get()` into `Some` when set, and on a Spark task thread without an `Active` scope (the default `concurrency = 1` path in `SingleThreadedHTTPClient` and `ContentUnderstanding`), every call allocates both `Some(task)` and a fresh `RequestCancellation` instance just to evaluate `.isCancelled` and discard it. This runs on every `InputStream.read` iteration in `ContentUnderstandingProtocol.readBounded` (`ContentUnderstandingProtocol.scala:264`), every 50ms sleep tick in `ContentUnderstandingBudget.pause`, and throughout `CancellableRequests.check()`.
- **Risk**: Avoidable short-lived object churn during response body streaming and retry/poll loops on executor threads.
- **Suggested Fix**: Replace `Option`/`fold` chaining in `RequestCancellation.current` with direct null checks (matching `withOwner` on line 38), and add a zero-allocation `def isCancelled: Boolean` on companion `object RequestCancellation` (`val active = Active.get(); if (active != null) active.isCancelled else { val task = TaskContext.get(); task != null && (task.isInterrupted() || task.isCompleted()) }`) for pure cancellation checks in `CancellableRequests.check()`, `AsyncClient.isTaskCancelled`, and `ContentUnderstandingProtocol.checkInterrupted()`.

### Issue 4: Missing Scaladoc on `RequestCancellation` ownership precedence and `watch` callback contract
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`
- **Line(s)**: 11-41
- **Description**: `RequestCancellation` is a new cross-module (`private[ml]`) concurrency primitive shared by `core` and `cognitive`, but has no Scaladoc documenting its invariants: why `Active` takes precedence over `TaskContext.get()` (preserving enclosing `Scope` cancellation and `withRegisteredRequest` tracking even on threads that also carry a `TaskContext`, while propagating ownership to worker threads where `TaskContext.get()` is `null`), that `watch` runs `onCancel` on the supplied `ScheduledExecutorService` thread and returns `None` when `canCancel` is `false`, and that `AsyncClient.isTaskCancelled` (`Clients.scala:54`) now reflects any active `RequestCancellation` owner.
- **Risk**: Future maintainers adding HTTP or service stages can subtly break cancellation propagation or block shared scheduler threads (`CancellationMonitor` / `DeadlineExecutor`) inside `watch` callbacks.
- **Suggested Fix**: Add concise Scaladoc to `RequestCancellation`, `RequestCancellation.watch`, and `AsyncClient.isTaskCancelled` documenting `Active`-over-`TaskContext` precedence, non-blocking thread-safety expectations for `onCancel`, and `Unowned` no-op behavior.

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

### Issue 4
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending