---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 6
stage_attempt: 1
round: 5
timestamp: "2026-12-07T03:06:53Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "cf3782a16c6c4aef789ee927204dc9976da439b37d65514d0a2ba82e534dd31b"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-6-stage-attempt-1-review-5-claude-opus-5.5.md
- **Issues Found**: 6
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read all of `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala`:
  - `Drain` (68-107).
  - `Scope` (109-317), including `runAsync` 133-143, `withRegisteredRequest` 145-152, `attach` 154-157, `observeCancellation` 159-170, `checkTask` 172+, `cancel` 219-246, `close` 248-262 and `drain` 266-316.
  - `map` (319+).
- [x] Read the new `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala`: `canCancel` 13, `watch` 19-37, `current` 47-50, `isCancelled` 52-58, `withOwner` 60-66.
- [x] Read `AsyncClient` in `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala` (50-96): `withOwner` 61-71, owner capture 83, iterator checks at 86 and 90.
- [x] Read core tests:
  - All twelve new tests in `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala` (158-489) and the existing `AsyncClient` tests (73-156).
  - The changed test in `core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyBoundedRequests.scala` (217-262, join at 249).
  - `org.apache.spark.TaskContextTestSupport` (`ControlledContext.interrupt`/`complete`, `withContext`).
- [x] Read the CU changes:
  - `ContentUnderstandingProtocol.scala`: `DeadlineControl` 116-148; `exchangeBeforeDeadline` with schedule at 358, new guard at 364 and `hasExpired` at 382/390; `rowHandler` 668-688.
  - `ContentUnderstandingLogging.scala` 38.
  - `ContentUnderstandingBudget.scala` 26-27: `remainingMs` floors elapsed milliseconds, so it is already 0 when a deadline scheduled with `delayMs = remainingMs` fires.
- [x] Read CU tests:
  - New tests: `ContentUnderstandingSubmissionSuite.scala` 37-55 and 57-89; `ContentUnderstandingThrottlingSuite.scala` 32-56 and 58-77.
  - Existing `DeadlineControl` and deadline tests in `ContentUnderstandingConcurrencySuite.scala` (547-575, 577-612, 629-660).
  - The shared-stop logging test at Submission 395-418, which asserts propagated task identity at concurrency 1 and 2.
- [x] Traced production wiring:
  - `ConcurrencyParams` defaults concurrency to 1 (`HTTPTransformer.scala` 76), and `clientHolder` uses `AsyncHTTPClient` only when concurrency > 1.
  - CU runs through `SimpleHTTPTransformer` (`ContentUnderstanding.scala` 456-465).
  - With concurrency 1, `AsyncUtils.bufferedAwait` is a plain `Iterator.map`, whose `next()` never calls the upstream `hasNext`.
- [x] Grepped core and cognitive tests:
  - No test constructs `TestAsyncClient` or `AsyncHTTPClient` under a plain Spark-task owner without a bounded scope.
  - No test asserts "The asynchronous request was interrupted." or "The request owner was cancelled."
  - No CU or core handler-path code calls `TaskContext.get()` directly, apart from `RequestCancellation` and the driver-only check at `ContentUnderstanding.scala` 474.
- [x] Did mutation analysis by inspection. Each of these mutants survives every test listed above:
  - Delete the guard at `CancellableRequests.scala` 136.
  - Make the detach at 254-259 unconditional, or remove it.
  - Compute `drain`'s `started` from `cleanup.started` only.
  - Drop the check at `Clients.scala` 86.
  - Drop `expired.set(true)` at Protocol 128.
- [x] Confirmed adequate coverage for these paths (not flagged):
  - Watch claims before the callback (VerifyClients 199-216).
  - One shared drain budget across sibling children (349-382).
  - An interrupted child close keeps its abort for a concurrent parent close (384-446).
  - Attaching to a closed owner is rejected without pulling input (448-457).
  - A nested abort is interrupted at the deadline (459-489).
  - The pre-dispatch guard is pinned by `server.requests.isEmpty` (Throttling 32-56).
  - Close waits for the in-flight async CU handler (`Await.result(..., Duration.Zero)`, Submission 84-86).
  - A cancellation claim neither marks expiry nor releases the connection (Submission 49-54).
- [x] Noted the caller-supplied validation without re-running it: 116 targeted tests passed with none skipped or cancelled, main and test style and compile passed, plus two negative controls. I executed no commands in this read-only review.
- [x] Did not access `reviews\pr-2885`, any review run directory, or session state; searches were limited to `core` and `cognitive` source and test paths.

## Issues

### Issue 1: No test reaches the `Scope.runAsync` admission guard
- **Severity**: Medium
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala (test gap in core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala)
- **Line(s)**: CancellableRequests.scala 133-143 (guard at 136), 219-224; Clients.scala 61-64, 90
- **Description**: The rejection at line 136 runs under the same monitor that `cancel()` uses to set `closed` and count down `asyncStopped` when `activeAsync == 0` (223). It is the only barrier against this sequence:
  1. An inherited future passes the unlocked `AsyncClient.check(owner)` (Clients.scala 63).
  2. Close then concludes that no async work remains.
  3. The future is admitted anyway.

  No test reaches line 136 with a cancelled owner:
  - Test F (VerifyClients 178-197) is stopped earlier by the iterator check (Clients.scala 90).
  - Tests H (218-245), I (247-273) and Submission B (57-89) close a scope whose handler was already admitted.
  - Test O (448-457) exercises `attach`, not `runAsync`.

  By inspection, the suite stays green if line 136 is deleted, moved outside `synchronized`, or changed to test `closed` instead of `isCancelled`.
- **Risk**: The central quiescence claim of the new async tracking could regress silently: inherited `AsyncClient` handlers would start after `close()` reported success. That claim is "successful close requires local inherited work to stop." For CU, the handler's own `checkInterrupted` would hide the regression; other `AsyncClient` users have no second barrier.
- **Suggested Fix**: `VerifyClients` is in the same package, so the `private[http]` method `runAsync` is reachable.
  - Capture the scope as test O does: `CancellableRequests.map(Iterator.single("a"), 1, 5.seconds)(_ => RequestCancellation.current)`.
  - After `close()`, assert `intercept[CancellationException](owner.runAsync { ran.set(true) })` and `!ran.get()`.
  - Add a second case: a root scope, created under `TaskContextTestSupport.withContext(ctx)`, whose context has been `interrupt()`ed but which is not yet closed. `runAsync` must reject the work, and a later `close()` must still succeed promptly, showing no `activeAsync` slot leaked.

### Issue 2: The quiescence-gated child detach and the persisted drain deadline are untested
- **Severity**: Medium
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala (test gap in core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala)
- **Line(s)**: CancellableRequests.scala 248-262 (gate at 254, detach at 255-259), 267-276 (`drainStarted` and `remaining`)
- **Description**: Two mechanisms work together here:
  - A child detaches from its parent only when its own drain was quiescent (254-259).
  - `drain` reuses the first `drainStarted` (267-271).

  As a result, a child whose close failed with "workers did not stop" stays attached. A later parent close re-drains it immediately, with no fresh 5s budget, and reports failure instead of success.

  No test covers this sequence:
  - Tests M (349-382) and P (459-489) only close the outer scope.
  - In test N (384-446), the parent starts draining before the child finishes, and nothing checks attachment afterwards.

  By inspection, three mutants pass the current suite: always detach, never detach, and compute `started` from `cleanup.started` only.
- **Risk**:
  - Unconditional detach: a parent or root scope, including the Spark task-completion listener path, reports a successful close while a nested worker is still running. That is the invariant this change exists to protect.
  - Never detaching: a long-lived parent keeps every closed child.
  - Losing `drainStarted`: the parent close spends a second full drain budget.
- **Suggested Fix**: Add a nested test modeled on M with one child whose worker ignores interrupts (`acquireUninterruptibly`).
  - Close that child directly and expect `IllegalArgumentException` containing "workers did not stop" after about 5s.
  - Then time `outer.close()`: it must also fail with "workers did not stop" and return in under about 1s. This proves the child stayed attached and kept its original deadline.
  - Release the worker in `finally`.
  - For the quiescent branch, assert detachment after a clean child close, either through reflection or a `private[http]` child-count accessor.

### Issue 3: Cancellation through `AsyncClient` with a plain Spark-task owner has no direct test
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala (test gaps in core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala and cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingSubmissionSuite.scala)
- **Line(s)**: Clients.scala 61-71 (conversion at 65-69), 83-95; ContentUnderstandingProtocol.scala 133-136
- **Description**: The diff removed the old task-context propagation. An `AsyncHTTPClient` future, which CU uses only when concurrency > 1 (opt-in, default 1), now sees the Spark task only through `RequestCancellation.withOwner(RequestCancellation(Some(task)))`.
  - Identity propagation is covered: Submission 395-418 asserts the task fields at concurrency 2.
  - Cancellation on this path is not covered:
    - No test completes or interrupts a plain task while a handler is in flight on a global-EC thread.
    - No test shows the iterator refusing further pulls after a plain task ends. Test F uses only a bounded-scope owner.
    - The `InterruptedException`-to-`CancellationException` conversion in `withOwner` (65-69) is never reached: grep finds no assertion of its message, and no async body in VerifyClients is interrupted.
  - The new CU task tests (Submission 37-55, Throttling 32-56 and 58-77) all run on the task thread itself. Submission 57-89 uses a scope owner.
- **Risk**: Coverage of the individual pieces (test G, Submission A, the logging test) catches most single-point regressions. It does not catch these two:
  - The conversion at 69 is lost. A handler's `InterruptedException` would then leave the future incomplete (Scala 2.12) or boxed (2.13) instead of surfacing as `CancellationException`, and no test would fail.
  - The full plain-task path breaks: abort reaching the in-flight CU POST on a global-EC thread with no replay.
- **Suggested Fix**:
  - In VerifyClients, add a `TestAsyncClient` whose handler throws `new InterruptedException("synthetic")`. Assert that `sendRequestsWithContext(...).next()` fails promptly with `CancellationException`, with an `InterruptedException` cause, well under the client timeout.
  - Under `TaskContextTestSupport.withContext(ctx)` with no scope, call `ctx.complete()` before pulling. Assert that `hasNext`/`next()` throws `CancellationException` without consuming a flagged upstream.
  - Optionally, mirror Submission B with `AsyncHTTPClient(..., 2, ...)` under `withContext(ctx)`. Complete the task while the stub holds the POST, then assert `CancellationException` within a few seconds and `server.requests.map(_.method) == Seq("POST")`.

### Issue 4: VerifyBoundedRequests loosened a timeout to absorb a contract change instead of pinning it
- **Severity**: Low
- **File**: core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyBoundedRequests.scala (behavior in core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala)
- **Line(s)**: VerifyBoundedRequests.scala 217-262 (join at 249, assertions at 250-252); CancellableRequests.scala 93-106, 297-303, 306-310
- **Description**: `Drain.await` now catches `InterruptedException` from `pool.awaitTermination`, clears the interrupt flag, and keeps waiting until the shared 5s deadline. This applies to root scopes too. An interrupted root closer used to stop promptly; it can now block for up to `DrainSeconds` after a Spark kill interrupt. Root abort waits (297-303) still return promptly on interrupt.

  The only test on this path just changed `consumer.join(5000)` to `join(10000)` and kept its previous end-state assertions. It therefore checks neither the new keep-waiting behavior nor an upper bound. It also doesn't check that the "HTTP request workers did not stop" `IllegalArgumentException` is now attached as a suppressed exception under the recorded `InterruptedException`.
- **Risk**: Two opposite regressions would both pass as long as the consumer finishes within 10s: reverting to prompt return, or waiting past the deadline (for example, if `remaining` stopped shrinking across retries). The quiescence diagnostic could also disappear from the reported error unnoticed. The asymmetry between abort waits and pool waits is not documented by any test.
- **Suggested Fix**:
  - Record `System.nanoTime()` at `consumer.interrupt()`.
  - Use `eventually` to assert the consumer is still in `awaitTermination` with `!consumer.isInterrupted` shortly after the interrupt.
  - After the join, assert the elapsed time is below `DrainSeconds` plus a margin (for example, under 7s).
  - Assert the suppressed `InterruptedException` itself carries a suppressed `IllegalArgumentException` containing "workers did not stop".
  - If interrupted root closers were meant to return promptly, limit the retry to nested scopes and restore the 5s join.

### Issue 5: The `hasNext` guard on the `AsyncClient` request iterator is never exercised
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala (test gap in core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala)
- **Line(s)**: Clients.scala 85-88 (check at 86); VerifyClients.scala 178-197
- **Description**: Test F proves that `next()` (line 90) refuses to pull input after the owner closes. With concurrency 1, though, `bufferedAwait` is `it.map(...).map(...)`, and `Iterator.map.next()` goes straight to the upstream `next()` without calling `hasNext`. The check at line 86 is therefore never reached. The `pulled` flag watches only the upstream `map` callback, not the upstream `hasNext`. By inspection, deleting line 86 leaves the suite green. With concurrency > 1, the `sliding` buffer calls `hasNext` first, so line 86 is the primary guard on that path.
- **Risk**: After close, a `hasNext` call could advance or consume a side-effecting upstream, such as a Spark partition iterator or a lazily built request iterator. Consumers normally call `hasNext` before `next`, including the `mapPartitions` path, so they would pull input after cancellation.
- **Suggested Fix**: Extend test F, or add a sibling test, whose upstream iterator sets a flag in `hasNext`. Assert `intercept[CancellationException](deferred.hasNext)` and that the flag is still false. Repeat with `TestAsyncClient(2, ...)` to cover the `sliding` path.

### Issue 6: `DeadlineControl`'s `expired` flag and release-first exclusivity are only tested negatively
- **Severity**: Low
- **File**: cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala (tests in ContentUnderstandingSubmissionSuite.scala 37-55 and ContentUnderstandingConcurrencySuite.scala 547-612)
- **Line(s)**: ContentUnderstandingProtocol.scala 119, 125-132, 134-136, 140-147, 358, 382, 390; ContentUnderstandingBudget.scala 26-27
- **Description**: The diff splits the old `fired` flag into `claimed` (an exclusive compare-and-set shared by deadline, watch and release) and `expired` (set by the deadline only).
  - Submission A covers cancellation first: abort, `!hasExpired` and no `releaseConnection`.
  - The Concurrency suite covers deadline-first abort with delay 0.
  - No test asserts that `expired` is set when the deadline fires. Production schedules with `delayMs = budget.remainingMs` (358), and `remainingMs` floors elapsed milliseconds, so `budget.remainingMs == 0` already holds by the time the deadline fires. The other deadline tests (577-612, 629-660) use real budgets and are masked the same way, so dropping `expired.set(true)` (128) goes undetected.
  - Release-first ordering, the normal success path, is also unasserted: exactly one `releaseConnection`, both scheduled futures cancelled, and no abort when the task completes afterwards.
- **Risk**: Both risks touch the "preserve deadlines" goal:
  - If the deadline is ever scheduled with a delay other than the remaining budget (for example `min(timeoutMs, remaining)`), deadline aborts would be misreported as transport failures rather than timeouts, and no test would fail.
  - A regression in release's compare-and-set or watch cancellation could abort a request after a successful exchange or leave a 50ms poller running per request.
- **Suggested Fix**: Add two `DeadlineControl` unit tests next to Submission A:
  - Deadline-sets-expiry: `schedule(request, 10)` with no task, wait for the abort latch, assert `deadline.hasExpired(new ContentUnderstandingBudget(60000))`, and assert `release` does not call `releaseConnection`.
  - Release-first: under `withContext(ctx)`, schedule with a one-minute delay and call `release` immediately. Assert `resets == 1`, `deadline.future.isCancelled` and `deadline.cancellation.forall(_.isCancelled)`. Then call `ctx.complete()`, wait more than twice `CancellationPollMs`, and assert the abort latch has not fired.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: The atomic admission guard for async work is the barrier behind successful-close quiescence, and no test reaches it.
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: The detach gate and persisted drain deadline decide whether a parent close may report success while a child worker still runs, and no test reaches either branch.
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Cancellation with a plain Spark-task owner on the async path, including the `InterruptedException` conversion, is covered only piecewise.
- **How verified**: Pending

### Issue 4
- **Status**: Open
- **What changed**: Pending
- **Why**: The interrupted-closer behavior changed, and the test was loosened rather than updated to assert the new bound and diagnostic.
- **How verified**: Pending

### Issue 5
- **Status**: Open
- **What changed**: Pending
- **Why**: The new `hasNext` cancellation check is not exercised, so input could be pulled after cancellation without detection.
- **How verified**: Pending

### Issue 6
- **Status**: Open
- **What changed**: Pending
- **Why**: The new `expired` and `claimed` split is masked by `remainingMs == 0`, and release-first exclusivity is unasserted.
- **How verified**: Pending