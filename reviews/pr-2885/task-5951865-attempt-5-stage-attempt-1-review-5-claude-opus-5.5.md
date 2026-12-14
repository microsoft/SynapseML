---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 5
stage_attempt: 1
round: 5
timestamp: "2026-12-04T21:53:07Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "867f1f4ff1067e2d4e20652b7950e030c96035b598cbb2c7496af8888c3c15a2"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-5-stage-attempt-1-review-5-claude-opus-5.5.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read every changed main source:
  - `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala`: `check`/`withRequest` 49-63, `Drain` 67-106, `Scope` 108-296, `close` 232-247, `drain` 250-295.
  - `RequestCancellation.scala`: the whole file (lines 1-64).
  - `Clients.scala`: `AsyncClient` 50-97.
  - `cognitive\...\contentunderstanding\ContentUnderstandingProtocol.scala`: `DeadlineControl` 115-147, `checkInterrupted` 250-257, `exchange`/`exchangeBeforeDeadline` 315-394, `withClient` 396-408, `execute` 623-650.
  - `ContentUnderstandingLogging.scala`.
- [x] Read every changed test:
  - `VerifyClients.scala` 156-457 (11 new tests).
  - `ContentUnderstandingSubmissionSuite.scala` 37-110.
  - `ContentUnderstandingThrottlingSuite.scala` 30-49.
  - `VerifyBoundedRequests.scala` 217-262.
- [x] Read the fixtures those tests depend on: `TaskContextTestSupport.ControlledContext`, `ContentUnderstandingStub.scala` 95-150 (`127.0.0.1` endpoint; requests are recorded before the reply), `AsyncUtils.bufferedAwaitSafe` 25-41, and `ContentUnderstandingDnsResolver.scala` 29-63 and 126-150.
- [x] Traced each new test against the old code paths in the diff. These tests fail without the change:
  - abort registration for a request on an async worker;
  - deferred async start after the owner closes;
  - nested-scope abort and the inherited kill reason;
  - retry after an interrupted child close (a wait that doesn't retry interrupts the abort, so `workerDone` stays false);
  - abort of an in-flight CU request in a taskless scope (the old owner lookup used only TaskContext, so the test times out);
  - the CU `!hasExpired` assertion (the old `fired` flag treated cancellation as expiry).
- [x] Confirmed that the Retry-After throttling test guards the migration rather than new behaviour. `ContentUnderstandingBudget.pause` calls `checkInterrupted()` (ContentUnderstandingBudget.scala lines 33 and 40), which already rejected completed tasks before this diff, so the test passes on both old and new code.
- [x] Checked existing coverage that I did not count as gaps:
  - `VerifyCancellableRequests.scala`: root-scope kill reason, abort timeout, interrupted abort wait, and the completion listener.
  - `ContentUnderstandingConcurrencySuite.scala` 540-611: deadline-first abort and release without a task context.
  - CU logging tests: task and no-task descriptions.
- [x] Searched the core and cognitive test sources for assertions on the old or new cancellation messages. None exist, so the message change is invisible to tests.
- [ ] Tests not run and the flake not reproduced: this lens is read-only and can't execute commands. I considered the supplied validation (JDK 11 style and compile; 63 core, 29 submission, 3 deadline, 2 replay and 1 throttling tests passing) but did not reproduce it. A single passing run does not rule out the race in Issue 1.
- [x] Independence: I did not open `reviews\pr-2885`, any review run directory, or any other reviewer's artifact. Searches stayed within `core\src` and `cognitive\src`.

## Issues

### Issue 1: Cleanup in the shared-drain test races worker exit and can fail the test or hide the real failure
- **Severity**: Medium
- **File**: core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala
- **Line(s)**: 319-349, cleanup at 344-347. Interacting code: CancellableRequests.scala 232-247, 251-260 and 290-294.
- **Description**:
  - The outer `close()` drains both children with its own `Drain`, so each child records `drainStarted` as T0, the time the outer close started. The test deliberately uses up that shared 5 s budget (lines 340-343).
  - The `finally` block then calls `release.release(2)` and immediately `children.foreach(_.close())`.
  - Each child's `cleanupAttempted` is still false, because the outer called `drain`, not `close`. So each child starts a new drain, and its `remaining` is measured from T0, which makes it 0.
  - `pool.awaitTermination(0)` therefore returns at once. `require(pool.isTerminated)` then throws `IllegalArgumentException("…workers did not stop…")` unless the just-released worker has already been rescheduled, returned from `acquireUninterruptibly`, and let the pool reach TERMINATED.
  - The second worker is only woken by the first (through the semaphore's queue propagation), so it lags even further.
  - Whether the test passes therefore depends on thread scheduling.
- **Risk**:
  - The test can fail intermittently in CI.
  - If the `try` block fails, the exception from cleanup replaces the real assertion failure.
  - If the first child's close throws, the second child is never closed.
- **Suggested Fix**:
  - Record the two worker threads in the inner body (for example, in a `ConcurrentLinkedQueue[Thread]`) and join them with a bounded timeout after `release.release(2)`.
  - Close the children only after that, and assert that these later closes succeed. This also covers a path with no test today: a child closed after a parent drain that didn't finish cleanly should reconcile its state and remove itself from the parent.
  - If you keep the current structure, close each child inside `Try` or `eventually` so one failure can't hide another.

### Issue 2: The CU request-construction test doesn't exercise the new guard before `client.execute`
- **Severity**: Low
- **File**: cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingSubmissionSuite.scala
- **Line(s)**: 91-110 (comment at line 95). Related code: ContentUnderstandingProtocol.scala 326, 344, 356-357 and 405; ContentUnderstandingDnsResolver.scala 43 and 132.
- **Description**:
  - The test completes the task inside `toHTTPCore` and stubs out `abort()`, with the comment "Only the synchronous guard can prevent this POST."
  - However, `execute` builds a new client for each operation (line 405). That client's `BudgetedDnsResolver` runs on the calling thread before any socket opens, and it calls `checkInterrupted()` in `acquire` (line 132) and again after admission (line 43).
  - HttpClient 4.x consults the configured `DnsResolver` for every new connection whose host comes from the request URI. That includes the stub's `127.0.0.1` endpoint (ContentUnderstandingStub.scala line 101).
  - So if line 356 is deleted, `client.execute` still throws `CancellationException` during DNS resolution. The stub records nothing and the test still passes.
  - The new guard is the only synchronous barrier when a POST reuses a pooled keep-alive connection, for example the opt-in throttled retry inside `exchange`. No test covers that case.
- **Risk**: The guard supports the no-replay invariant, yet it can be removed or moved without any test failing. The comment also claims more than the test proves.
- **Suggested Fix**:
  - Add a variant that reuses a connection:
    1. Enable `retryThrottledRequests`.
    2. Make the first reply a 429 with a short `Retry-After` that keeps the connection alive.
    3. Use an `HTTPRequestData` whose `toHTTPCore` completes the context on its second call.
    4. Assert `CancellationException` and `server.requests.map(_.method) == Seq("POST")`.
  - Confirm the test is effective with a one-off mutation check: delete line 356, and the new test must fail.
  - Correct the comment on the existing test.

### Issue 3: The interrupted-drain test was loosened instead of pinning the new bounded-retry behaviour
- **Severity**: Low
- **File**: core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyBoundedRequests.scala
- **Line(s)**: 217-262 (`consumer.join(10000)` at line 249). Related code: CancellableRequests.scala 92-105 and 290-294.
- **Description**:
  - With the new `Drain.await`, an interrupt during a root scope's `pool.awaitTermination` is recorded, and the wait is retried for whatever remains of the shared 5 s budget.
  - The closer then also attaches `IllegalArgumentException("…workers did not stop…")` as a suppressed exception on the `InterruptedException`.
  - The test was only adapted by raising the join timeout to 10 s. Its remaining assertions are a `TimeoutException` with a suppressed `InterruptedException`, plus the restored interrupt flag.
  - Those assertions pass in three cases:
    - returning immediately on interrupt (the old behaviour);
    - the intended behaviour: keep waiting, bounded by the shared budget;
    - a regression that restarts the budget after each interrupt.
- **Risk**: Nothing pins the new root-scope contract: an interrupt must not cut the drain short, and the drain must stay within one shared bound. A regression in either direction would still pass: one that gives up on quiescence early, or one that overruns the bound.
- **Suggested Fix**:
  - Assert that the consumer is still alive shortly after the interrupt, for example `consumer.join(500); assert(consumer.isAlive)`.
  - Assert that the time from `consumer.start()` to completion stays below the 100 ms request timeout plus the 5 s drain budget, with some slack.
  - Assert the nested diagnostic: the suppressed `InterruptedException` should itself carry a suppressed "workers did not stop" exception.

### Issue 4: The release-wins and watch-cancellation paths of `DeadlineControl` are untested
- **Severity**: Low
- **File**: cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala
- **Line(s)**: 115-147. Tests: ContentUnderstandingSubmissionSuite.scala 37-55 and ContentUnderstandingConcurrencySuite.scala 540-611.
- **Description**:
  - The new `claimed` compare-and-set decides which of three parties wins: the deadline, the cancellation watch, or `release`. Only two outcomes are tested:
    - cancellation wins under a task (SubmissionSuite);
    - the deadline wins with no task context, where `cancellation` is `None` (ConcurrencySuite).
  - No test schedules under a cancellable owner, releases normally, and then ends the task. So nothing asserts that:
    - `release` cancels the watch, instead of leaving it polling every 50 ms on the shared `DeadlineExecutor` until the task ends;
    - a later cancellation does not abort a request that was already released;
    - `releaseConnection` runs exactly once.
  - Also untested: the deadline fires first under a task owner and the task ends afterwards. In that case `hasExpired` must stay true and there must be exactly one abort.
- **Risk**: Dropping `deadline.cancellation.foreach(_.cancel(false))`, or weakening the claim check in `release`, would leak one periodic task per request or abort after release, and no test would fail.
- **Suggested Fix**:
  - Release-wins test, under `TaskContextTestSupport.withContext(context)`:
    1. Schedule with a one-minute deadline, then call `release`.
    2. Assert `deadline.cancellation.exists(_.isCancelled)` and `resets == 1`.
    3. Call `context.complete()`, wait longer than two poll intervals (about 200 ms), and assert that `abort` was never called.
  - Deadline-first variant: schedule with a delay of 0. After the deadline abort, complete the context, then assert exactly one abort, `hasExpired`, and `resets == 0`.

### Issue 5: AsyncClient's owner check inside the Future, its interrupt translation, and the concurrency > 1 path are untested
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala
- **Line(s)**: 61-71 and 83-95. Tests: VerifyClients.scala 156-195. Related code: core\src\main\scala\com\microsoft\azure\synapse\ml\core\utils\AsyncUtils.scala 29-36.
- **Description**: The new tests cover passing the owner into the Future (lines 156-174). They cover the check before pulling input only with `concurrency = 1`, which is the `it.map` branch of `bufferedAwaitSafe` (lines 176-195). Three paths never run in any test:
  - (a) The `check(owner)` inside `withOwner` (line 63). It is the only guard when the owner is cancelled after `next()` passes its own check (line 90) but before the Future body runs.
  - (b) The translation from `InterruptedException` to `CancellationException` (lines 66-69). It exists so the Future completes, instead of the caller waiting until `timeout`.
  - (c) `concurrency > 1`, where `bufferedAwaitSafe` pulls input through `sliding(concurrency - 1)` and `span`, starting futures before they are consumed.
- **Risk**: Removing line 63 or the catch block, or changing the sliding path, would not fail any test. A regression in (b) would turn a prompt cancellation into a wait for the full timeout.
- **Suggested Fix**:
  - For (a), add a deterministic test. Inside `TaskContextTestSupport.withContext(context)`, call `client.sendRequestsWithContext(Iterator.single("a").map { v => context.complete(); client.RequestWithContext(Some(v), None) })`. Assert that `next()` throws `CancellationException` and that `sendRequestWithContext` never ran.
  - For (b), use a client whose `sendRequestWithContext` throws `InterruptedException`, and assert that `CancellationException` arrives well before `timeout`.
  - For (c), run the deferred-start test for concurrency values `Seq(1, 2, 3)`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: Child closes inherit a drain budget that is already used up, so cleanup depends on thread scheduling.
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: The `checkInterrupted()` in the DNS resolver already rejects the request on a fresh connection, so no test isolates line 356.
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: The assertions accept the old behaviour, the new behaviour and a budget-reset regression.
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: Release winning under a cancellable owner, and the watch being cancelled, are never asserted.
- **How verified**: pending

### Issue 5
- **Status**: Open
- **What changed**: pending
- **Why**: The owner check inside the Future, the interrupt translation and the sliding-window path have no tests.
- **How verified**: pending