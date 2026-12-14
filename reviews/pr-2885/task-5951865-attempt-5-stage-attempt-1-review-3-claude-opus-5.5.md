---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 5
stage_attempt: 1
round: 3
timestamp: "2026-12-04T22:02:59Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "9c0cfcf5708e61a40d203cefed0ab7908523c2f32d75fb62364a28d3c682dd26"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-5-stage-attempt-1-review-3-claude-opus-5.5.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Scope lifecycle (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` 50–103, 105–230, 232–293, 296–345).** I traced these paths and found no defect in them:
  - Registration and cancellation are ordered so no abort is missed. `withRegisteredRequest` registers the request before it checks for cancellation. `cancel` sets the cancelled flag before it takes its snapshot of active requests.
  - `attach` (138–141) and `cancel` (204) both lock the parent, so no child can attach after cancellation.
  - Locks are only ever taken parent before child.
  - The race between the task completion listener and the watch in `observeCancellation` (144–155) is handled.
- [x] **Both required invariants hold.**
  - Close signals nested scopes immediately: the child cascade at line 209 runs before any wait.
  - Cleanup uses one bounded, shared time: child drains reuse the caller's `Drain` (line 261), and `remaining` is measured from the earliest start (250–260). This matches the `VerifyClients.scala` test "outer close reports uncooperative child workers within one shared drain budget" (319–349).
- [x] **`core/.../io/http/RequestCancellation.scala` 1–64.**
  - `watch` claims its callback by calling `handle.cancel(false)` while holding the Watch lock. The callback runs at most once and loses cleanly if the caller cancels the watch first.
  - `withOwner` restores the previous owner.
  - `isCancelled` also returns true once the task has completed.
- [x] **`core/.../io/http/Clients.scala` 50–96 and `core/.../core/utils/AsyncUtils.scala` 11–36.**
  - The owner is captured once per `sendRequestsWithContext` call.
  - The owner is checked in `hasNext` and `next` and again when each future starts.
  - `InterruptedException` is converted so the future still completes and doesn't hang its awaiter.
- [x] **CU (`cognitive/.../contentunderstanding/ContentUnderstandingProtocol.scala` 115–146, 250–257, 317–393, 396–409).**
  - The split into `claimed` and `expired` means at most one of `abort` and `releaseConnection` runs, and a cancellation is not reported as an expiry.
  - The new check before `client.execute` (line 356) covers the 50 ms delay before the watch first runs.
  - Both transport-failure paths call `checkInterrupted()` before classifying the error (371–389), so a cancelled exchange can't be replayed.
  - `withClient` still creates one client per operation.
  - `ContentUnderstandingBudget.pause` checks for cancellation every 50 ms.
  - `ContentUnderstandingThrottling.retry` (110–141) catches only `SubmissionStopped`.
- [x] **Bounded HTTP path (`core/.../io/http/HTTPClients.scala` 85–90, 126–141, 333–420, 621–650).** It rethrows `CancellationException` and checks again after an `IOException`, so a request isn't re-sent after its owner is cancelled.
- [x] **Where this code runs in production.**
  - `HTTPTransformer.scala` 125–153 creates one root scope per partition.
  - `AIPrompt.scala:601` is the only caller of `transformCancellable`.
  - CU uses the non-cancellable `transform`, with clients owned by the task.
- [x] **No deadlock between completion polling and listener-driven close.** `build.sbt:31` sets Spark 3.5, and the active port branches are newer. On these versions, task completion listeners run outside the `TaskContextImpl` lock, so polling `isCompleted()` can't deadlock with a listener calling `close()`.
- [x] **Tests reviewed.**
  - `VerifyClients.scala` 156–457
  - `VerifyCancellableRequests.scala` 260–694
  - `VerifyBoundedRequests.scala` 217–262
  - `ContentUnderstandingSubmissionSuite.scala` 37–109
  - `ContentUnderstandingThrottlingSuite.scala`: the new Retry-After test
- [x] **Driver-supplied validation, read but not re-run.** The driver reports JDK 11 style checks and main/test compiles passing; 63 core, 29 submission, 3 deadline, 2 replay and 1 throttling test passing; and all nine files byte-identical to the frozen candidate. I did not open any review artifacts or prior feedback.
- [ ] **No builds or tests were run by this reviewer.** The plan is read-only.

## Issues

### Issue 1: Root cleanup abandons the abort on an interrupt but keeps waiting through interrupts for the rest of the budget
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 92–103, 271–293 (root branch 281–287, pool wait 290)
- **Description**: When a root scope's caller is interrupted while waiting for the abort, the code interrupts the abort thread (line 284) and stops waiting for it.
  - Control then reaches `cleanup.await(remaining) { pool.awaitTermination(...) }` (line 290). `Drain.await` (92–103) catches each later `InterruptedException`, clears the flag and keeps waiting until the 5 s budget is spent.
  - So an interrupt never shortens root cleanup, but it can cancel the abort that the waited-on workers need in order to stop.
  - The nested branch (271–280) keeps its abort running through interrupts, with the comment "one interrupted waiter must not stop it". The root's own pool wait depends on the root's abort in exactly the same way.
  - Two tests lock in this combination. `VerifyBoundedRequests.scala:248–249` interrupts a consumer that is waiting for the pool and then waits 10 s for it to finish. `VerifyCancellableRequests.scala:432` requires the abort thread to be gone within 2 s of the interrupt.
  - Every repeated interrupt also adds another suppressed `InterruptedException` (line 98), with no cap within the budget.
- **Risk**: An interrupted root close is more likely to end in "HTTP request workers did not stop; request quiescence is not confirmed", which fails the task or leaves a worker thread running, and it gets no faster in exchange. A supervisor that interrupts repeatedly can bloat the error with many suppressed exceptions. The impact is limited because Apache HttpClient's own `abort()` mostly can't be interrupted. Slow or custom `abort()` implementations are the ones affected.
- **Suggested Fix**: Use one interrupt policy for root cleanup. The simplest option is to wrap the root abort wait in `cleanup.await(remaining)`, as the nested branch does, and interrupt the abort thread only when the shared deadline passes. The alternative is to let the interrupt end the pool wait as well. Record only the first `InterruptedException`; later interrupts should just set the flag. Update the "abort wait interruption" test in `VerifyCancellableRequests` to match.

### Issue 2: If a child's `cancel()` throws, the parent never shuts down its own pool or aborts its requests
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 204–230 (209 before 210–227), 144–155, 232–261
- **Description**: `cancel()` sets `closed` and `cancelled`, then cancels its children (line 209) before it calls `pool.shutdownNow()` (210) and starts its own abort thread (226).
  - Each child's `cancel()` creates and starts a thread. When the JVM runs out of threads, `thread.start()` throws `OutOfMemoryError: unable to create native thread`.
  - That error escapes the parent's `cancel()` after `closed = true` is already set. The parent never shuts down its pool or aborts its registered requests, and the `closed` guard turns every later `cancel()` into a no-op that returns `None`.
  - Remaining sibling children are skipped as well.
  - If the cancel came from the cancellation-monitor watch (line 150), the error is silently swallowed by the already-cancelled periodic task.
  - If it came from `close()`, the error escapes with `cleanupAttempted = true` already set, so nothing retries the cleanup.
  - This ordering is new with the child cascade.
- **Risk**: The failure happens under thread exhaustion, which is exactly when cleanup matters most. Parent workers are not interrupted, in-flight requests are not aborted, and the fixed pool is never shut down. Its idle threads leak for the life of the JVM, and the next drain waits the full 5 s and then fails.
- **Suggested Fix**: Shut down this scope's pool and start its own abort first, then cancel the children. Wrap each `child.cancel()` in `try`/`catch` so one failure doesn't skip its siblings, and report the first failure after this scope's own cancellation is complete. Optionally, have `drain` call `pool.shutdownNow()` again (it is safe to repeat) so a later close can finish a partly failed cancel.

### Issue 3: Async workers that inherit a scope can outlive a successful close and sleep through bounded retry waits
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: HTTPClients.scala 126–141 (sleep at 136; `MaxBackoffMs` at 162); Clients.scala 61–72, 81–96; CancellableRequests.scala 232–293; ContentUnderstandingSubmissionSuite.scala 70, 84–85
- **Description**: Futures on `ExecutionContext.global` now run with the scope as their owner (`AsyncClient.withOwner`). They see its cancellation at check points, and requests they make through `withRequest` are aborted. Nothing interrupts these threads, though:
  - `shutdownNow` interrupts only the scope's own pool, and `drain` waits only for that pool.
  - In the bounded retry policy, `retryPause` checks for cancellation once and then sleeps the whole remaining delay in one call (line 136). On one of these async threads, that sleep runs to completion after the owner is cancelled. The delay can be up to `MaxBackoffMs` (60 s) or the configured retry interval. Only then does the next `check()` stop the work.
  - `close()` still returns normally while this work continues, and a nested scope also detaches from its parent.
  - The new CU test shows the gap: the comment at line 70 notes these threads aren't interrupted, and the test has to wait for the async CU call after `pending.close()` returns (84–85). CU work itself stops within about 50 ms through its watch and 50 ms pause polling.
- **Risk**: A request is not sent twice, because the `check()` after the sleep throws. However, each pending retry can hold a global ForkJoin thread for up to 60 s after cancellation. The sleep isn't marked `blocking`, so the pool doesn't add a replacement thread, and other futures on the shared pool can be starved. Callers that read a successful `close()` as "this scope has stopped", as the "request quiescence" wording implies, can still see late work. Today this only affects nested async clients like the new CU test, because production bounded handlers run on the scope's own pool threads.
- **Suggested Fix**: In `retryPause`, when `RequestCancellation.current.canCancel`, sleep in `PollMillis` slices inside `blocking`, calling `check()` between slices, the same way `ContentUnderstandingBudget.pause` does. Then either track inherited async futures in the scope's drain, or document that quiescence covers only scope-pool workers and registered requests and reword the error messages to match.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Root cleanup handles interrupts inconsistently: the abort wait gives up, but the pool wait keeps going for the full budget.
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Cancelling children before the scope's own shutdown lets a thrown child `cancel()` skip that shutdown and the aborts.
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Async workers that inherit a scope aren't interrupted or waited on, and bounded retry sleeps don't check for cancellation mid-sleep.
- **How verified**: Pending