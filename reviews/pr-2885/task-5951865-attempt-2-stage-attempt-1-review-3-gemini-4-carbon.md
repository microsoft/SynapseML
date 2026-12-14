---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 2
stage_attempt: 1
round: 3
timestamp: "2026-12-04T20:09:14Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "2a9803b4cbc476662d1a56f4a1eee8fe70c9fe27fa73a668c56635249f5817eb"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-2-stage-attempt-1-review-3-gemini-4-carbon.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` (`RequestCancellation.watch`, `current`, `isCancelled`, `withOwner`) for ThreadLocal restoration, `ScheduledFuture` claim races, and lazy initialization behavior.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPTransformer.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/core/utils/AsyncUtils.scala` for cross-thread ownership propagation, nested scope lifecycles, and quiescence guarantees.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala`, `ContentUnderstandingLogging.scala`, `ContentUnderstandingBudget.scala`, `ContentUnderstandingDnsResolver.scala`, `ContentUnderstandingThrottling.scala`, and `ContentUnderstanding.scala` to verify per-operation HTTP client isolation, operation deadlines, and no-replay invariants under cancellation.
- [x] Inspected new and existing concurrency/cancellation tests in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala`, alongside the supplied JDK 11 validation evidence in the review plan.

## Issues

### Issue 1: Closing an outer `CancellableRequests.Scope` returns before aborting or draining nested child scopes and leaks per-row nested scopes on `TaskContext`
- **Severity**: High
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 65-100, 149-223
- **Description**: `Scope` now propagates itself via `RequestCancellation` to nested `CancellableRequests.map` calls, while `withRegisteredRequest` registers active `HttpRequestBase` objects only in the nearest (inner) `Scope` (`requests.add(request)`). However, an outer `Scope` tracks no references to active child `Scope`s; instead, a child `Scope` relies on `CancellationMonitor` polling `owner.watch(CancellationMonitor, PollMillis, PollMillis)` with a 100ms initial and periodic delay, and unconditionally registers its own `TaskCompletionListener` on `owner.task` (line 221).
- **Risk**:
  1. **Broken quiescence contract and delayed abort on `outer.close()`**: When `outer.close()` is called while a deferred or still-running inner `Scope` owns an in-flight HTTP request (as in `VerifyClients` lines 270-296, or when `outer.next()` times out after a worker has primed `inner.hasNext` before returning `inner` to the caller), `outer.requests` is empty and `outer.close()` returns immediately—before `http.abort()` has even been triggered (delayed up to `PollMillis` = 100ms per nesting level) and while `inner`'s worker thread is still executing. If `inner` never escaped `outer.next()`, no caller holds `inner` to call `inner.close()`, so `inner`'s abort task and worker pool are never awaited and hung inner workers/aborts silently bypass `Scope.close()`'s `"request quiescence is not confirmed"` check.
  2. **Unbounded listener retention in Spark tasks**: Because Spark's `TaskContextImpl` never removes `TaskCompletionListener`s before task completion, creating nested `CancellableRequests.map` scopes per row in a partition appends a `_ => scope.close()` closure for every row, retaining each closed inner `Scope` (including its `ThreadPoolExecutor` and any `abortWork` capturing `HttpRequestBase` payloads/headers) for the entire partition lifetime.
- **Suggested Fix**: Maintain an active child set (`ConcurrentHashMap.newKeySet[Scope]()`) on `Scope`. When `owner` is a parent `Scope`, register the child under `parent.synchronized` (immediately calling `cancel()` if `parent.closed` is already true) rather than scheduling a `PollMillis` `CancellationMonitor` poll or registering a redundant `TaskCompletionListener` on `TaskContext`, and remove the child from `parent` when `child.close()` completes. In `parent.cancel()`, synchronously invoke `cancel()` on all registered children; in `parent.close()`, close any remaining registered children within the shared remaining `DrainNanos` budget (preserving strict `parent.cleanupLock -> child.cleanupLock` lock ordering).

### Issue 2: `AsyncClient.sendRequestsWithContext` pulls upstream requests and schedules tasks onto `ExecutionContext.global` after its owner is already cancelled
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala
- **Line(s)**: 77-87
- **Description**: `AsyncClient.sendRequestsWithContext` captures `val owner = RequestCancellation.current` and maps `requests` directly into `Future { AsyncClient.withOwner(owner) { ... } }(ExecutionContext.global)` before passing the iterator to `AsyncUtils.bufferedAwait(futureResponses, concurrency, timeout)`. Cancellation is only checked inside the `Future` body once an `ExecutionContext.global` worker thread begins running it.
- **Risk**: If `owner` is already cancelled when a deferred response iterator is consumed or while `bufferedAwait` advances its sliding window of `concurrency` items: (1) up to `concurrency` upstream `requests.next()` calls still execute on the caller thread, running per-row request serialization or auth-header side effects after cancellation; and (2) up to `concurrency` doomed tasks are queued onto `ExecutionContext.global`. If `ExecutionContext.global` is saturated with blocking I/O (at its `maxExtraThreads` limit), `Await.result` on the consumer thread blocks waiting for a pool thread just to throw `CancellationException`, hanging up to `timeout` (`Duration.Inf` by default in `HTTPTransformer`).
- **Suggested Fix**: Guard the upstream request iterator before advancing `requests` or scheduling onto `ExecutionContext.global` (e.g., checking `if (owner.isCancelled) throw new CancellationException("The request owner was cancelled.")` before pulling the next element and submitting `Future`), while keeping the check inside `AsyncClient.withOwner` for futures already queued prior to cancellation.

### Issue 3: Self-referential `lazy val` in `RequestCancellation.watch` causes `StackOverflowError` on inline `ScheduledExecutorService` implementations
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala
- **Line(s)**: 16-28
- **Description**: `RequestCancellation.watch` uses a local `lazy val handle: ScheduledFuture[_]` that references `handle.cancel(false)` inside the scheduled `Runnable`, with the comment `"Lazy initialization publishes the handle before even a zero-delay callback can use it."` In Scala 2.12, `handle` is not published until *after* `executor.scheduleWithFixedDelay(...)` returns: an asynchronous worker thread running at `0ms` initial delay blocks on the `lazy val` initialization monitor until `scheduleWithFixedDelay` returns, whereas a synchronous/deterministic `ScheduledExecutorService` (e.g., direct test executors that run `0ms` initial-delay tasks on the calling thread) re-enters the reentrant monitor on the same thread while `handle` is still uninitialized.
- **Risk**: Passing any synchronous/inline `ScheduledExecutorService` to `watch` with `initialDelayMs == 0L` when `isCancelled` is `true` triggers infinite recursion (`StackOverflowError`) instead of cancelling once.
- **Suggested Fix**: Replace the self-referential `lazy val` with an `AtomicReference[ScheduledFuture[_]]`, an `AtomicBoolean` claim flag, and a `CountDownLatch(1)` publication gate: if `handleRef.get()` is null on a non-caller thread, await the latch (released in `finally` right after `handleRef.set(scheduled)`) and call `handleRef.get().cancel(false)`; if `handleRef.get()` is null on the caller thread (inline executor), claim via the `AtomicBoolean` and cancel `scheduled` immediately after `scheduleWithFixedDelay` returns.

### Issue 4: Watcher regression test in `VerifyClients` does not deterministically verify pre-callback cancellation or single delivery
- **Severity**: Low
- **File**: core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: 191-201
- **Description**: In `test("a cancellation watch stops polling before delivering the callback")`, `onCancel` immediately invokes `observed.countDown()` on a `CountDownLatch(1)`, and the test thread asserts `assert(watch.isCancelled)` only *after* `observed.await(...)` wakes up.
- **Risk**: If a regression caused `watch` to cancel the `ScheduledFuture` *after* running `onCancel` (or on a subsequent 1ms poll tick), the scheduler thread could still complete `cancel(false)` before the test thread wakes from `observed.await` and checks `watch.isCancelled`, producing a false pass. Additionally, `CountDownLatch(1)` cannot detect duplicate callback invocations.
- **Suggested Fix**: Record an `AtomicInteger` invocation count inside `onCancel`, count down an `entered` latch, and block `onCancel` on a `release` latch while the test thread asserts `watch.isCancelled` (proving `watch` was cancelled *before* `onCancel` finished), then release `onCancel`, synchronize with the single-threaded scheduler (e.g., after a short poll window), and assert `invocations.get() == 1`.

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