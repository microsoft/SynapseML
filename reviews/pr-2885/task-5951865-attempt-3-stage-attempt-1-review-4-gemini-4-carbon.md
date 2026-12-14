---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 3
stage_attempt: 1
round: 4
timestamp: "2026-12-04T20:41:00Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "44a7e1ba369b75b319f4a0558384135f21fe22a004ad12a7443b871cfab5e379"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-3-stage-attempt-1-review-4-gemini-4-carbon.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` (lines 1-64) for `ThreadLocal` owner propagation/restoration in `withOwner`, `isCancelled`/`current` equivalence, and atomic single-delivery `ScheduledFuture.cancel(false)` claim semantics in `watch`.
- [x] Inspected `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala` (lines 1-281) line by line for parent-child `Scope` attachment, immediate recursive `cancel()`, shared-deadline `drain(started)`, request registration visibility, interrupt preservation, and Spark `TaskKilledException` reason retention.
- [x] Inspected `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala` (lines 48-96) and `core\src\main\scala\com\microsoft\azure\synapse\ml\core\utils\AsyncUtils.scala` (lines 1-64) for lazy `Iterator` cancellation checks prior to pulling/dispatching requests and owner propagation onto `ExecutionContext.global`.
- [x] Inspected `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala` (lines 115-145, 250-257, 315-399), `ContentUnderstandingLogging.scala` (lines 38-40), `ContentUnderstandingBudget.scala` (lines 1-58), `ContentUnderstandingThrottling.scala` (lines 108-137), and `ContentUnderstandingDnsResolver.scala` (lines 28-150) to verify per-operation clients, distinct `claimed` vs. `expired` deadline tracking, synchronous pre-execute `checkInterrupted()`, and no-replay invariants.
- [x] Inspected new and existing tests in `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala` (lines 154-340), `core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyCancellableRequests.scala` (lines 1-589), `cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingSubmissionSuite.scala` (lines 37-110), and `ContentUnderstandingThrottlingSuite.scala` (lines 30-49), alongside the supplied JDK 11 validation summary (no commands or tests were executed in this review).

## Issues

### Issue 1: Cancelling shared `abortWork` `FutureTask` in `Scope.drain` poisons concurrent and parent drain waits
- **Severity**: High
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 167-184, 188-196, 200, 215-225
- **Description**: `Scope.cancel()` creates a single `FutureTask[Unit]` in `abortWork` (lines 167-176) and returns that same `FutureTask` on every subsequent `cancel()` call (line 183). Previously, `drain` ran at most once per `Scope` under `cleanupAttempted`. With nested scopes, `drain(started)` is invoked both by `child.close()` and directly by `parent.drain(started)` without `cleanupLock`, and a child whose `close()` throws remains in `parent.children` (line 193). When `child.drain` catches `TimeoutException` or `InterruptedException` during `abort.get(remaining, TimeUnit.NANOSECONDS)`, it calls `abort.cancel(true)` (lines 218, 223), permanently transitioning the shared `FutureTask` to `CANCELLED`/`INTERRUPTED`. In `java.util.concurrent.FutureTask.get(timeout, unit)`, once `state >= CANCELLED`, `get` never waits for the underlying `synapseml-http-abort` thread and immediately throws `CancellationException`.
- **Risk**:
  1. If `child.close()` times out on a hung `request.abort()` (and `child.pool` has already exited, e.g., when the request was registered from an `AsyncClient` worker or after the worker exited) and `parent.close()` (or Spark's `TaskCompletionListener`) subsequently drains `parent`, `child.drain` inside `parent.drain` returns in 0ns throwing a bare `CancellationException` instead of waiting up to `parent`'s shared `DrainNanos` budget for the still-running abort thread and reporting `"HTTP request abort did not stop; request quiescence is not confirmed"`.
  2. If `child.close()` and `parent.close()` run concurrently and `child.close()` times out or is interrupted first, `abort.cancel(true)` immediately wakes `parent.close()`'s `abort.get` early with `CancellationException` before `parent`'s drain budget expires.
  3. Conversely, if `abort.cancel(true)`'s interrupt causes the `synapseml-http-abort` thread to exit cleanly before `parent.close()` runs in an enclosing `finally` block, all owned threads are actually quiescent, yet `parent.close()` still fails with `CancellationException`.
- **Suggested Fix**: Replace `FutureTask[Unit]` in `abortWork` with a small dedicated abort handle backed by the `Thread`, a `CountDownLatch(1)` counted down in a `finally` block on the abort thread, and an `AtomicReference[Throwable]` capturing any unhandled `Throwable` (such as fatal/interrupted exceptions not matched by `NonFatal`). In `drain`, await `latch.await(remaining, TimeUnit.NANOSECONDS)`: on `false`, interrupt the abort thread and throw `new IllegalStateException("HTTP request abort did not stop; request quiescence is not confirmed", new TimeoutException())`; on `InterruptedException`, interrupt the abort thread and rethrow; on `true`, throw `new ExecutionException(error)` if an unhandled `Throwable` was recorded, otherwise treat abort quiescence as confirmed.

### Issue 2: Recursive `child.drain` restores thread interruption prematurely and short-circuits parent worker/abort draining
- **Severity**: Medium
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 200-237
- **Description**: `Scope.drain(started)` clears the calling thread's interrupt status on entry (`var interrupted = Thread.interrupted()`, line 201) so later cleanup steps (`abort.get` and `pool.awaitTermination`) still execute after an earlier step is interrupted, and restores `Thread.currentThread().interrupt()` in its `finally` block (line 235). Because `drain` now recurses over `children.asScala.foreach(child => attempt(child.drain(started)))` (line 213), if the calling thread is interrupted while inside `child1.drain(started)`, `child1.drain`'s `finally` block re-asserts `Thread.currentThread().interrupt()` before returning to `parent.drain`. `parent.drain`'s `attempt` catches the `InterruptedException` from `child1.drain` (and any subsequent `child2.drain` also clears on entry and re-asserts `Thread.currentThread().interrupt()` on exit even if `child2.drain` succeeds), leaving `Thread.currentThread().isInterrupted == true` when `parent.drain` reaches `parent`'s `work.foreach(_.get(...))` (line 216) and `pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)` (line 227).
- **Risk**: When `parent.close()` is interrupted during a child drain, `parent`'s own `abort` wait and `parent.pool.awaitTermination` immediately throw `InterruptedException` on entry (0ns wait) instead of draining `parent`'s owned workers and aborts within the remaining shared `DrainNanos` budget—violating the single-scope invariant tested in `VerifyCancellableRequests` (`"cleanup still drains HTTP workers after abort wait interruption"`) and leaving parent workers undrained.
- **Suggested Fix**: Manage clearing and restoring the thread's interrupt flag once at the top-level `close()` boundary rather than in every recursive `drain` frame (e.g., pass a shared mutable interrupt tracker into `drain(started, ...)` or return whether interruption occurred, clearing `Thread.interrupted()` inside `attempt`'s `catch` if needed, and call `if (interrupted) Thread.currentThread().interrupt()` only in `close()`'s `finally` block).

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