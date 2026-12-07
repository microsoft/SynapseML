---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 3
timestamp: "2026-12-04T19:16:09Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "25b87c1bed514f33ff049ede0d5b7cfa6788e248f49feaa4c19392fc12db3ea0"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-1-stage-attempt-2-review-3-gemini-4-carbon.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` (lines 1-41) for thread-local ownership restoration, `canCancel` semantics, and `watch` scheduling lifecycle.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` (lines 1-256) and `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` for `Scope` lock ordering, `ConcurrentHashMap` request registration vs. `cancelled` visibility, and `TaskKilledException` preservation.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala` (lines 1-90), `core/src/main/scala/com/microsoft/azure/synapse/ml/core/utils/AsyncUtils.scala`, and `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` (lines 149-180) for cross-thread `RequestCancellation` propagation into `ExecutionContext.global`.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala` (lines 65-145, 245-390), `ContentUnderstandingLogging.scala` (lines 1-65), `ContentUnderstandingConcurrencySuite.scala` (lines 545-610), and `ContentUnderstandingSubmissionSuite.scala` (lines 30-50) for deadline/cancellation races and no-replay invariants.
- [x] Reviewed supplied validation evidence (`54 core + 6 CU tests passed; scalastyle and production/test compilation passed`) without executing commands.

## Issues

### Issue 1: `RequestCancellation.watch` continues periodic polling and re-invokes `onCancel` after cancellation
- **Severity**: Medium
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`
- **Line(s)**: 18-23
- **Description**: `RequestCancellation.watch` schedules a `scheduleWithFixedDelay` runnable (`if (isCancelled) onCancel`) that neither guards `onCancel` for one-shot execution nor cancels its own `ScheduledFuture` once `isCancelled` transitions to `true`. Because cancellation is monotonic (`false -> true`) and `initialDelayMs` can be `0L` (as in `ContentUnderstandingProtocol.DeadlineControl.schedule`), `onCancel` can also execute on a background thread before `watch` returns `Some(future)` to the caller, preventing callers from safely self-cancelling the returned handle inside `onCancel` without external locking.
- **Risk**: In `ContentUnderstandingProtocol.DeadlineControl.schedule`, once cancellation fires `request.abort()`, the `ScheduledFuture` remains active on the shared 4-thread `DeadlineExecutor` and wakes up every `50ms` (`CancellationPollMs`) running redundant checks until `client.execute` finishes unwinding to `DeadlineControl.release`. Any future `private[ml]` caller passing a non-idempotent `onCancel` callback will have `onCancel` invoked repeatedly every `pollMs` until external cleanup cancels the handle.
- **Suggested Fix**: Guard `watch` with an `AtomicBoolean` so `onCancel` runs at most once, and self-cancel the `ScheduledFuture` (`cancel(false)`) in a `finally` block (using an `AtomicReference[ScheduledFuture[_]]` plus a post-assignment `if (fired.get()) future.cancel(false)` check to handle `initialDelayMs = 0L` races without locking).

### Issue 2: Pre-dispatch cancellation race between `checkInterrupted()` and asynchronous `DeadlineControl.schedule` watch
- **Severity**: Medium
- **File**: `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala`
- **Line(s)**: 129-133, 323-355
- **Description**: Unlike `CancellableRequests.withRequest`—which registers `request` first and then performs a synchronous `check()` on the calling thread immediately before `action`—`ContentUnderstandingProtocol.exchange` checks `checkInterrupted()` at line 323 *before* `data.toHTTPCore` and `DeadlineControl.schedule`, and then relies solely on the asynchronous `DeadlineExecutor` task (`initialDelayMs = 0L`) to call `request.abort()`. There is no synchronous `checkInterrupted()` check after `DeadlineControl.schedule` before `client.execute(request, context)` at line 352.
- **Risk**: If the owning Spark task or `CancellableRequests.Scope` cancels while `data.toHTTPCore` is materializing a request (e.g., a large Base64 `documentBytes` payload) and either (a) `client.execute` reuses an open HTTP/1.1 connection from `withClient`'s pool on a 429 retry `POST` or `GET` poll (bypassing `BudgetedDnsResolver.resolve`), or (b) all 4 `DeadlineExecutor` threads are occupied in blocked `abort()` calls (a failure mode explicitly tested in `ContentUnderstandingConcurrencySuite`), the calling thread will enter `client.execute` and transmit a request whose owner had already cancelled before dispatch.
- **Suggested Fix**: Call `checkInterrupted()` at the start of the `try` block in `exchangeBeforeDeadline` (immediately after `val deadline = DeadlineControl.schedule(request, budget.remainingMs)` and before `val response = client.execute(request, context)`), so `finally { DeadlineControl.release(request, deadline) }` cleans up the scheduled futures and aborts before socket I/O begins.

### Issue 3: `Scope`-owned `watch` (`Scope.canCancel`) lacks test coverage for in-flight cancellation
- **Severity**: Low
- **File**: `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala`
- **Line(s)**: 152-180
- **Description**: `CancellableRequests.Scope` overrides `override private[http] def canCancel: Boolean = true` (`CancellableRequests.scala` line 83) so `RequestCancellation.watch` works when owned by a bounded `Scope` without a Spark `TaskContext` (or when a `Scope` closes/times out while its Spark `TaskContext` is still running). However, the new tests in `VerifyClients` only exercise `TestAsyncClient` (which never calls `watch`), and the new test in `ContentUnderstandingSubmissionSuite` schedules `DeadlineControl` directly under `TaskContextTestSupport.withContext` without `CancellableRequests.map` or `AsyncClient`.
- **Risk**: Deleting `override private[http] def canCancel: Boolean = true` on `Scope` (falling back to `task.nonEmpty`) would leave all existing `core` and `cognitive` tests passing while silently breaking cancellation of in-flight `DeadlineControl.schedule` or nested `CancellableRequests.map` operations owned by a driver-side bounded `Scope`.
- **Suggested Fix**: Add a test where an in-flight request watched via `RequestCancellation.current.watch` / `DeadlineControl.schedule` inside `CancellableRequests.map` (including via `AsyncClient` without a `TaskContext`, and with an active uncompleted `TaskContext`) is aborted promptly when `results.close()` or `concurrentTimeout` triggers.

### Issue 4: Misleading `CancellationException` message when cancelled by a bounded scope without a Spark task
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`
- **Line(s)**: 59
- **Description**: Both `AsyncClient.withOwner` (`Clients.scala` line 59) and `ContentUnderstandingProtocol.checkInterrupted()` (`ContentUnderstandingProtocol.scala` line 248) unconditionally throw `new CancellationException("The owning Spark task has ended.")` when `RequestCancellation.current.isCancelled` is `true`, even when `RequestCancellation.current.task` is `None` and cancellation came from a driver-side `CancellableRequests.Scope` closing or timing out (as in `VerifyClients` line 172).
- **Risk**: Operators debugging driver-side timeouts or closed bounded iterators receive an exception claiming a Spark task ended when no Spark task existed.
- **Suggested Fix**: Tailor the message based on `owner.task.isDefined` (or expose a `cancellationMessage` on `RequestCancellation`), e.g., `"The owning Spark task has ended."` when `task.isDefined` and `"The owning HTTP request scope has been canceled."` otherwise.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending