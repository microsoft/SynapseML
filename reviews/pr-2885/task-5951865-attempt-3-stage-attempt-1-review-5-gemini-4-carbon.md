---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 3
stage_attempt: 1
round: 5
timestamp: "2026-12-04T20:32:16Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "24c0d74e4816753d8735dd92e5f9f8e6a779d1f3a3a84f4c37dfaad11baf5e40"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-3-stage-attempt-1-review-5-gemini-4-carbon.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` (lines 1-64), `CancellableRequests.scala` (lines 1-291), `Clients.scala` (lines 1-98), `HTTPClients.scala` (lines 1-675), `HTTPTransformer.scala` (lines 1-147), and `core\src\main\scala\com\microsoft\azure\synapse\ml\core\utils\AsyncUtils.scala` (lines 1-64) to map every new branch and caller interaction.
- [x] Inspected `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala` (lines 1-368), `core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyCancellableRequests.scala` (lines 1-676), `VerifyBoundedRequests.scala` (lines 1-350), and `core\src\test\scala\org\apache\spark\TaskContextTestSupport.scala` (lines 1-32) to compare existing single-scope cancellation/interruption tests against the new nested-scope and async-propagation tests.
- [x] Inspected `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala` (lines 1-605), `ContentUnderstandingLogging.scala` (lines 1-69), `ContentUnderstandingBudget.scala` (lines 1-52), `ContentUnderstandingThrottling.scala` (lines 1-142), and `ContentUnderstandingDnsResolver.scala` (lines 1-145) alongside `ContentUnderstandingSubmissionSuite.scala` (lines 1-250), `ContentUnderstandingThrottlingSuite.scala` (lines 1-326), and `ContentUnderstandingConcurrencySuite.scala` (lines 1-705).
- [x] Reviewed the supplied plan validation evidence (JDK 11 compile/test compile, main and test scalastyle, 60 core, 29 submission, 3 deadline, 2 replay, and 1 focused throttling test passed; no commands were executed during this read-only review).

## Issues

### Issue 1: Missing nested-drain caller-interruption test leaves recursive interrupt-restoration bug undetected
- **Severity**: High
- **File**: `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala`
- **Line(s)**: 288-340
- **Description**: Single-scope cleanup explicitly tests caller-thread interruption during `close()` (`VerifyCancellableRequests.scala` lines 387-445 and `VerifyBoundedRequests.scala` lines 217-258) to prove that `abort.get` and `pool.awaitTermination` still drain owned work before re-asserting the caller's interrupt flag. No test in `VerifyClients.scala` covers caller-thread interruption while draining nested scopes. Tracing `CancellableRequests.Scope.drain(started)` (`CancellableRequests.scala` lines 200-237) shows a concrete defect on this untested path: each recursive `child.drain(started)` runs `if (interrupted) Thread.currentThread().interrupt()` in its own `finally` block (line 235). When the calling thread is interrupted inside `child.drain(started)`, the child restores the thread's interrupt status before `InterruptedException` reaches the parent's `attempt(...)` handler (line 205), which records `interrupted = true` without clearing `Thread.interrupted()`. As a result, the parent's own `abort.get(remaining, ...)` (line 217, which also cancels the parent's abort thread via `abort.cancel(true)` on line 223) and `pool.awaitTermination(remaining, ...)` (line 229) immediately throw `InterruptedException` in 0ns without waiting for the parent scope's abort task or workers to stop.
- **Risk**: Interrupting a consumer or cleanup thread during nested `Scope.close()` skips draining parent workers and prematurely interrupts in-progress parent request aborts, breaking the quiescence guarantee established for single scopes.
- **Suggested Fix**: Clear any re-asserted interrupt flag inside `attempt` in `CancellableRequests.scala` (or pass a shared interruption state from `close()` so only the outermost `drain` restores `Thread.currentThread().interrupt()` in `finally`), and add a test in `VerifyClients.scala` that interrupts a caller blocked in a child scope's drain while asserting that sibling and parent aborts/workers still drain within the shared budget and that `Thread.currentThread().isInterrupted` is `true` upon return.

### Issue 2: Nested scope tests do not verify immediate upfront child signaling, monitor-driven child cancellation, or post-cancel child attachment rejection
- **Severity**: High
- **File**: `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala`
- **Line(s)**: 288-340
- **Description**: Three key nested-scope cancellation paths in `CancellableRequests.scala` are unverified by the current tests:
  1. Immediate upfront signaling (`CancellableRequests.scala` line 165, `children.asScala.foreach(_.cancel())`): In `"outer close reports uncooperative child workers within one shared drain budget"` (lines 317-340), both children block in `release.acquireUninterruptibly()` without registered `HttpRequestBase` objects and never react to `cancel()`. Deleting line 165 so children are only cancelled sequentially inside `children.asScala.foreach(child => attempt(child.drain(started)))` (line 214) leaves this test and `"closing a taskless outer scope aborts a request owned by a deferred inner scope"` (lines 288-315, single child) passing with the same ~5s elapsed time and exceptions.
  2. Spark monitor cancellation (`CancellableRequests.scala` line 107): When a Spark task is interrupted while the outer iterator has not yet been closed, `CancellationMonitor` invokes `outer.cancel()` rather than `outer.close()`. No test verifies that `context.interrupt()` propagates `cancel()` to abort an active request or interrupt a worker in a child scope before `close()` is called.
  3. Post-cancellation attachment (`CancellableRequests.scala` lines 95-98): `Scope.attach` synchronizes and calls `checkTask()` so a worker (such as an un-interrupted `AsyncClient` thread holding `owner = outerScope`) cannot attach a new child scope after `outer.cancel()` has already iterated `children`. No test invokes `CancellableRequests.map` under an already-cancelled parent `Scope`.
- **Risk**: A regression that removes or breaks upfront child cancellation in `Scope.cancel()` or allows late child registration would pass all tests while letting sibling child requests run throughout an uncooperative child's 5s drain window (leaving 0ms for cooperative siblings to finish) or survive Spark task cancellation.
- **Suggested Fix**: Add tests in `VerifyClients.scala` verifying that: (a) when child 1 is uncooperative for the full drain timeout and child 2 owns a cooperative request, `outer.close()` invokes child 2's `abort()` immediately (without waiting 5s for child 1) and only child 1 fails quiescence; (b) `context.interrupt()` aborts a child scope's registered `HttpRequestBase` via `CancellationMonitor` while `outer` remains open; and (c) calling `CancellableRequests.map` inside an already-cancelled parent `Scope` immediately throws `CancellationException` or `TaskKilledException`.

### Issue 3: Content Understanding throttling cancellation test bypasses the real sleep loop and omits taskless bounded-scope cancellation during waits
- **Severity**: Medium
- **File**: `cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingThrottlingSuite.scala`
- **Line(s)**: 30-49
- **Description**: `"task completion during Retry-After prevents a second submission"` (lines 30-49) has two mock-adequacy and coverage limitations:
  1. The custom `ContentUnderstandingBudget` overrides `pause` to call `context.complete()` on the very first `onTick()` (lines 33-36). In `ContentUnderstandingBudget.pause` (`ContentUnderstandingBudget.scala` lines 31-38), the initial `onTick()` runs *before* entering `Thread.sleep(...)`, so `checkInterrupted()` throws at 0ms without testing wake-up from a real `Retry-After` sleep tick (contrast lines 275-282 in the same suite, which wait until `ticks == 3` so the stop signal arrives after sleeping).
  2. It exercises only thread-local `TaskContext` completion (`TaskContextTestSupport.withContext` + `context.complete()`), which already threw `CancellationException` before `#2885` via `AsyncClient.isTaskCancelled`. No test verifies that closing a taskless `CancellableRequests` bounded scope interrupts a CU `Retry-After` or poll wait on an un-interrupted `AsyncHTTPClient` thread (`ContentUnderstandingProtocol.scala` line 251), nor does any test verify `ContentUnderstandingLogging.taskDescription` (`ContentUnderstandingLogging.scala` line 38) when `throttled` or `sharedStop` logs from a `CancellableRequests` bounded worker thread (`SingleThreadedHTTPClient.sendCancellableRequestsWithContext` with a `TaskContext`, where `TaskContext.get()` is `null` and `AsyncClient` is not used).
- **Risk**: Regressions in `RequestCancellation.isCancelled` polling during real CU `Retry-After`/polling sleeps under non-Spark bounded scopes, or missing Spark task identifiers in throttling/shared-stop logs emitted from bounded worker threads, would go undetected.
- **Suggested Fix**: Trigger cancellation after `ContentUnderstandingBudget.pause` enters its sleep loop—including a case that closes a taskless `sendCancellableRequestsWithContext` iterator after an `AsyncHTTPClient`-backed `rowHandler` receives HTTP `429` with `Retry-After`—and add a `withLogs` assertion confirming `stageId=`/`partitionId=`/`taskAttemptId=` are logged when `SingleThreadedHTTPClient.sendCancellableRequestsWithContext` runs under a `TaskContext`.

### Issue 4: `AsyncClient` cancellation tests do not exercise `futureResponses.hasNext`, `concurrency > 1` sliding windows, or post-queueing `withOwner` checks
- **Severity**: Medium
- **File**: `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala`
- **Line(s)**: 174-193
- **Description**: `"deferred async requests cannot start after their bounded owner closes without a Spark task"` (lines 174-193) tests `TestAsyncClient(1, 5.seconds)` and calls only `deferred.next()`. Because `concurrency == 1`, `AsyncUtils.bufferedAwait` uses `Iterator.map`, whose `next()` invokes `futureResponses.next()` (`Clients.scala` line 90) directly without calling `futureResponses.hasNext` (`Clients.scala` lines 85-88). Moreover, because `futureResponses.next()` throws before `Future(...)` is scheduled, `AsyncClient.withOwner`'s entry `check(owner)` (`Clients.scala` line 63) is never tested when an already-queued `Future` begins executing after its taskless owner has closed. In `HTTPTransformer` (`HTTPTransformer.scala` line 101), `AsyncHTTPClient` is only instantiated for `concurrency > 1`, where `AsyncUtils.bufferedAwait` uses `Iterator.sliding` and relies on `futureResponses.hasNext`.
- **Risk**: A missing or broken cancellation check in `futureResponses.hasNext` or in `AsyncClient.withOwner` (for futures already queued in the executor when the owner closes) would not be caught by `VerifyClients`.
- **Suggested Fix**: Add assertions in `VerifyClients.scala` covering `deferred.hasNext` after owner closure, `TestAsyncClient` with `concurrency > 1` so unpulled requests beyond the initial sliding window do not start once the bounded owner closes, and a `Future` queued before owner closure whose execution starts after closure and is stopped by `AsyncClient.withOwner`'s `check(owner)` before `sendRequestWithContext` runs.

### Issue 5: Untested defensive branches in `RequestCancellation.watch`, `CancellableRequests.withRequest`, and `DeadlineControl` claim races
- **Severity**: Low
- **File**: `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala`
- **Line(s)**: 195-241
- **Description**: Several newly introduced defensive branches lack direct unit coverage:
  1. `RequestCancellation.watch` (`RequestCancellation.scala` lines 16, 25-29): Neither `new RequestCancellation(None).watch(...) == None` (verifying unowned requests do not schedule periodic tasks on `DeadlineExecutor`) nor the inline-registration scheduler behavior documented at line 27 (`handle` still `None` during synchronous `run()` inside `scheduleWithFixedDelay`, deferring `onCancel` to the next tick and invoking `onCancel` at most once) is tested. In addition, `VerifyClients.scala` lines 195-212 do not assert that `onCancel` runs only once after `release.countDown()` and omit `scheduler.awaitTermination(...)` after `scheduler.shutdown()`.
  2. `CancellableRequests.withRequest` (`CancellableRequests.scala` lines 56-62): Every test call in `VerifyClients.scala` runs inside `CancellableRequests.map` (`case scope: Scope`); the `case _ => check(); action` fallback under a cancelled non-scope `RequestCancellation` owner or interrupted thread is untested.
  3. `DeadlineControl` (`ContentUnderstandingProtocol.scala` lines 116-145; `ContentUnderstandingSubmissionSuite.scala` lines 37-55): The new test schedules a 1-minute deadline that never fires, leaving mutual exclusion on `claimed` untested when `release()` claims `claimed` before an already-dispatched deadline/watch runnable executes, or when `cancellation` claims `claimed` first and the deadline runnable subsequently executes (verifying `expired` stays `false` and `abort()` is not called twice).
- **Risk**: Regressions in `canCancel` (scheduling unnecessary 50ms tasks on the 4-thread `DeadlineExecutor`), duplicate `onCancel`/`abort()` callbacks, or `Deadline.hasExpired` misclassifying a cancelled request as timed out under a deadline/cancellation race could slip in silently.
- **Suggested Fix**: Add targeted unit tests in `VerifyClients.scala` for `new RequestCancellation(None).watch(...)`, an inline-executing `ScheduledExecutorService` stub verifying single `onCancel` delivery on the next tick, and `CancellableRequests.withRequest` outside `Scope`; and in `ContentUnderstandingSubmissionSuite.scala` test `DeadlineControl` with a short deadline racing after `cancellation` or `release` has claimed `Deadline.claimed`.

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

### Issue 5
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending