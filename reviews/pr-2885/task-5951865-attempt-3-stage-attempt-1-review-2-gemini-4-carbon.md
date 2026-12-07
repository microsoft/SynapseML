---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 3
stage_attempt: 1
round: 2
timestamp: "2026-12-04T20:35:37Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "907e331370cc0f9f9bb67ff9740b9505fe4b7d428747a8c27fc305ad479e92c8"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-3-stage-attempt-1-review-2-gemini-4-carbon.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected cancellation ownership, propagation, and nested bounded-scope draining across `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala`, `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPTransformer.scala`, and `core/src/main/scala/com/microsoft/azure/synapse/ml/core/utils/AsyncUtils.scala`.
- [x] Inspected Content Understanding per-operation client lifecycle, deadline scheduling, throttling/pause cancellation, and no-replay invariants across `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingLogging.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingBudget.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottling.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingDnsResolver.scala`, and `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstanding.scala`.
- [x] Inspected new and existing cancellation/quiescence test suites in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyBoundedRequests.scala`, `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala`, and `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottlingSuite.scala`.
- [x] Checked repository conventions and review checklists against `AGENTS.md`, `.github/skills/scala-code/SKILL.md`, `.github/skills/code-review/SKILL.md`, `scalastyle-config.xml`, and `scalastyle-test-config.xml`, and reviewed the supplied JDK 11 compile/scalastyle/test validation evidence.
- [ ] Direct command/test execution skipped per read-only reviewer constraints.

## Issues

### Issue 1: Recursive `Scope.drain` restores thread interruption early, skipping sibling and parent drain waits
- **Severity**: High
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 188-237
- **Description**: `Scope.drain(started)` combines top-level interrupt preservation (`var interrupted = Thread.interrupted()` on entry and `if (interrupted) Thread.currentThread().interrupt()` in `finally`) with recursive tree traversal (`children.asScala.foreach(child => attempt(child.drain(started)))`). In a single scope, `attempt` relied on `FutureTask.get` and `ThreadPoolExecutor.awaitTermination` clearing the thread's interrupt status when throwing `InterruptedException` so subsequent `attempt` blocks still waited for remaining work. With recursive `child.drain(started)`, if the calling thread is interrupted during `child.drain`, `child.drain`'s `finally` block re-asserts `Thread.currentThread().interrupt()` before throwing `InterruptedException` to the parent's `attempt`, which does not clear the interrupt status (and any subsequent sibling `child2.drain` clears it on entry and re-asserts it again in `finally` even on normal return).
- **Risk**: When `parent.drain` proceeds to its own `abort.get(remaining, TimeUnit.NANOSECONDS)` and `pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)`, the calling thread is already interrupted, so `abort.get` immediately throws `InterruptedException` (cancelling `parent`'s abort prematurely) and `pool.awaitTermination` immediately throws `InterruptedException` in 0ns without draining `parent`'s workers. This breaks the established single-scope invariant tested in `VerifyCancellableRequests` (`"cleanup still drains HTTP workers after abort wait interruption"`) whenever a scope has child scopes.
- **Suggested Fix**: Separate outer interrupt preservation from the recursive `drain` helper: capture `var interrupted = Thread.interrupted()` once at the outer `close()` boundary, clear any newly delivered thread interrupt inside `attempt` (`interrupted = Thread.interrupted() || interrupted || error.isInstanceOf[InterruptedException]`), and restore `Thread.currentThread().interrupt()` only once in the outermost `finally` block.

### Issue 2: Cancelling shared `abortWork` (`FutureTask.cancel(true)`) turns unconfirmed abort quiescence into bare `CancellationException`
- **Severity**: High
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 77, 159-186, 215-227
- **Description**: `Scope.drain` intentionally allows parent and child callers to await the same `Scope` without holding `cleanupLock`, and `close()` leaves a child in `parent.children` when `drain` throws so `parent.close()` continues to check quiescence. However, `abortWork` is a single shared `FutureTask[Unit]` on which the first timed-out `drain` invokes `abort.cancel(true)`. `FutureTask.cancel(true)` immediately and permanently transitions the `FutureTask` to `CANCELLED` even while the `synapseml-http-abort-*` thread is still blocked in `request.abort()`. Any concurrent `drain` (which occurs automatically when `outer.close()` interrupts an outer worker blocked in `inner.next()`, causing `inner`'s `guarded` block to run `inner.close()` alongside `outer.drain`) or subsequent `outer.close()` calling `abort.get(remaining, TimeUnit.NANOSECONDS)` immediately receives a bare `java.util.concurrent.CancellationException` (`getMessage == null`) in 0ns, which hits `case error: Exception => abort.cancel(true); throw error`. Conversely, if the interrupt from `abort.cancel(true)` actually allowed the abort thread to terminate shortly after `inner.close()` timed out, `abort` remains `CANCELLED` forever and still fails a later `outer.close()`.
- **Risk**: When `pool` workers have exited (for example, a request registered via `AsyncClient` on `ExecutionContext.global`, or a pool worker that exited on interrupt while `request.abort()` remained wedged), `outer.close()` fails immediately with a bare `CancellationException` (indistinguishable from ordinary request cancellation) instead of waiting `remaining` and reporting `"HTTP request abort did not stop; request quiescence is not confirmed"`, or spuriously fails after the abort thread has already stopped.
- **Suggested Fix**: Track an `AbortWork` wrapper holding both the `FutureTask[Unit]` (or failure reference) and the `synapseml-http-abort-*` `Thread`. On `TimeoutException`, interrupt the abort thread (`task.cancel(true)`) and throw the `IllegalStateException`. If `task.get` throws `CancellationException` because another `drain` already cancelled it, join the abort `Thread` for `remaining` (`TimeUnit.NANOSECONDS.timedJoin(thread, remaining)`) and throw `IllegalStateException("HTTP request abort did not stop; request quiescence is not confirmed", error)` if `thread.isAlive` (or succeed if `!thread.isAlive`).

### Issue 3: Sequential failure unwinding across nested `CancellableRequests.map` scopes multiplies `DrainSeconds` by nesting depth
- **Severity**: Medium
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 188-204, 214, 245-251
- **Description**: In a single scope, `cleanupAttempted` ensures an iterator failure drains uncooperative workers at most once (`VerifyCancellableRequests`: `"nested iterator failures drain uncooperative HTTP workers only once"`). With nested `Scope`s, if an inner `CancellableRequests.map` fails inside an outer worker while holding an uncooperative worker, `inner`'s `guarded` handler runs `inner.close()`, waiting the full 5-second `DrainNanos` budget and leaving `inner` in `outer.children` because quiescence failed. When that exception unwinds through `outer.next()`, `outer`'s `guarded` handler calls `outer.close()` -> `outer.drain(System.nanoTime())` -> `inner.drain(started)` with a fresh 5-second budget, waiting another 5 seconds on the exact same already-timed-out `inner` scope and attaching a duplicate suppressed quiescence exception.
- **Risk**: Cleanup latency on failure with an uncooperative worker scales as `D * DrainSeconds` (`D * 5s`) with scope nesting depth `D` rather than staying bounded by one drain timeout, and duplicates suppressed quiescence exceptions at every ancestor level.
- **Suggested Fix**: Record on `Scope` when a `drain` call has already exhausted a full `DrainNanos` budget (`private val drainTimedOut = new AtomicBoolean(false)`). Concurrent drains while `drainTimedOut` is `false` continue sharing the caller's `started` budget, whereas subsequent drains after `drainTimedOut` is `true` check `inner` with `0L` timeout—immediately succeeding if the worker/abort has since terminated, or immediately reporting unconfirmed quiescence without repeating the 5-second wait.

### Issue 4: `RequestCancellation` exposes `private[ml]` construction/inheritance while `canCancel` is `private[http]`
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`
- **Line(s)**: 10-18
- **Description**: `RequestCancellation` is non-final with a `private[ml]` primary constructor and public `isCancelled` / `watch` methods, while `private[http] def canCancel: Boolean = task.nonEmpty` is package-private to `http` and gates `watch` (`if (!canCancel) None`). Callers outside `com.microsoft.azure.synapse.ml.io.http` (such as `contentunderstanding`) only obtain owners through `RequestCancellation.current`, yet the open `private[ml]` constructor allows subclassing outside `http` where `canCancel` cannot be overridden.
- **Risk**: A `private[ml]` subclass outside `io.http` constructed with `task = None` and overriding `isCancelled` would silently have `watch(...)` return `None` and never fire cancellation callbacks, breaking the abstraction invariant between `canCancel` and `isCancelled`.
- **Suggested Fix**: Restrict the primary constructor to `private[http]` (`private[ml] class RequestCancellation private[http] (val task: Option[TaskContext])`) so construction and subclassing remain confined to `com.microsoft.azure.synapse.ml.io.http` alongside `canCancel` and `CancellableRequests.Scope`.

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