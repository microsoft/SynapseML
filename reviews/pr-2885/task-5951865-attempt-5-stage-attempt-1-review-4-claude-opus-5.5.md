---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 5
stage_attempt: 1
round: 4
timestamp: "2026-12-04T22:02:11Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "08ea6d7a8093b2be3c7daa97b0ce640a5c70ecc211dcae973b7954e43108f16c"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-5-stage-attempt-1-review-4-claude-opus-5.5.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **`RequestCancellation.scala` (lines 10-63).** Traced `current`, `isCancelled`, `withOwner` and `watch`.
  - `watch` claims the callback by calling `handle.cancel(false)` under the `Watch` monitor. For a periodic `ScheduledFutureTask` that is currently running, the state is still `NEW`, so the claim succeeds and `runAndReset` does not reschedule.
  - `start()` holds the same monitor, so a tick that runs early waits until `handle` is set.
  - `withOwner` restores the previous `Active` value, or removes it. Pooled threads therefore don't leak owners.
- [x] **`CancellableRequests.scala`: `check`/`withRequest` (lines 44-63), `Drain` (67-105), `Scope` (108-296).**
  - **Registration race:** `requests.add` happens before `check()`, and `cancelled.set` happens before the snapshot inside `cancel()`. Both are sequentially consistent, so a registered request is always either aborted or rejected.
  - **Lock order:** always parent then child (`cancel` → `children.cancel`). `attach` takes only the parent monitor, and `drain` takes no child `cleanupLock`.
  - **Shared budget:** `remaining = DrainNanos − max(now − drainStarted, now − cleanup.started)` gives every nested drain the earliest start time.
  - **`Drain` bookkeeping:** `record` gets a fresh exception on every path (so there is no self-suppression), interrupt and quiescence handling are correct, and `@tailrec await` passes by-name arguments correctly.
- [x] **`Clients.scala` (lines 50-97).**
  - The owner is captured when `sendRequestsWithContext` is called. `check(owner)` runs in `hasNext` and `next`, and `InterruptedException` is converted to `CancellationException` so the promise always completes.
  - Rejecting a deferred iterator after a normal scope close is intended; `VerifyClients.scala` lines 176-195 asserts it.
- [x] **`ContentUnderstandingProtocol.scala` `DeadlineControl` (lines 115-147).**
  - The `claimed` compare-and-set gives exactly one of: deadline abort, cancellation abort, or `releaseConnection`. This fixes the old check-then-act on `fired`.
  - The concurrency suite assertion "Do not reset a request while cancellation owns it" (`ContentUnderstandingConcurrencySuite.scala` lines 547-575) still holds.
- [x] **Cancellation in the CU protocol is never reported as deadline expiry, and there is no replay.**
  - Both catch paths call `checkInterrupted()` (lines 373 and 380) before `hasExpired` (lines 374 and 382).
  - The retry block checks at line 326, and `ContentUnderstandingBudget.pause` checks at line 33.
  - The new pre-dispatch check at line 356 covers the watch's initial delay changing from 0 to 50 ms.
- [x] **Rejected candidates.**
  - **Task-completion listener:** when it calls `close()` and drain fails, task cleanup fails. That behavior predates this diff and is intended; the unchanged `VerifyCancellableRequests.scala` lines 262-318 asserts it.
  - **`isCompleted()` lock concern:** the active branches are master, spark4.0 and spark4.1 (`.github/skills/synapseml-branches/SKILL.md` line 18). All of them run completion listeners outside the TaskContext lock. Polling `isCompleted()` on the shared monitor, or calling it inside `attach`, therefore has no lock inversion.
- [x] **Production callers.**
  - CU runs through `SimpleHTTPTransformer.transform` (`ContentUnderstanding.scala` lines 431-440), using `AsyncHTTPClient` or `SingleThreadedHTTPClient` under a Spark task owner.
  - Only AIPrompt uses `transformCancellable` (`AIPrompt.scala` line 601), and its bounded handlers are synchronous (`HTTPClients.scala` lines 85-90 and 627-650).
- [x] **Tests traced.**
  - New tests: `VerifyClients` (lines 156-456), CU submission (37-110), CU throttling (30-49), and the `VerifyBoundedRequests` `join(10000)` change.
  - The throttling test would also pass on the old code, because the old `isTaskCancelled` already treated `isCompleted` as cancellation. It guards existing behavior, not a regression. The submission tests cover how `checkInterrupted()` resolves a scope owner.
  - A grep over core, cognitive and docs found no stale assertions on the old "owning Spark task" message.
- [ ] **Test execution: not applicable.** I ran no commands or tests. The caller supplied the validation evidence (JDK 11 style and compile; 63 core, 29 submission, 3 deadline, 2 replay and 1 throttling tests); I did not reproduce it. I did not read the reviews directory.

## Issues

### Issue 1: `Scope.close()` does not abort or wait for CU requests on propagated `AsyncClient` futures
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala; cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala
- **Line(s)**: CancellableRequests.scala 204-230 (`cancel`) and 250-295 (`drain`); Clients.scala 83-95, specifically 92; ContentUnderstandingProtocol.scala 132-135 and 356
- **Description**:
  - The diff makes a bounded `Scope` the owner of `AsyncClient` futures (`Future(AsyncClient.withOwner(owner)(...))` at Clients.scala line 92).
  - `drain()` waits for only three things: the abort task over requests registered through `withRegisteredRequest`, child scopes, and the scope's own pool.
  - A CU exchange on one of those futures registers nothing with the scope. Its request is aborted only by the `DeadlineExecutor` watch, `RequestCancellation.current.watch(DeadlineExecutor, 50, 50)`, at the first tick after `cancelled` becomes true.
  - Meanwhile `shutdownNow()` interrupts the scope worker blocked in `bufferedAwait`, so the pool terminates almost immediately. `close()` then returns as quiescent while the CU request is still in flight.
  - If the future passed the pre-dispatch `checkInterrupted()` (line 356) just before the close, its POST can still be written after `close()` returns.
  - The new test reflects this: `ContentUnderstandingSubmissionSuite.scala` lines 84-86 waits up to 5 s on `finished.future` after `pending.close()`. By contrast, the core version (`VerifyClients.scala` lines 216-243) asserts that the abort finished before `close()` returned.
  - Propagated futures are also never interrupted. The bounded `HandlingUtils.retryPause` (`HTTPClients.scala` around lines 126-142, with `check()` at 133) therefore sees cancellation only after each full sleep.
- **Risk**:
  - A clean `close()` does not mean "no request from this scope is still in flight" when a bounded handler contains an `AsyncClient`, as the new test does.
  - The extra time is bounded by one 50 ms watch tick plus waiting for a free `DeadlineExecutor` thread. Those threads can be busy with blocked aborts (`ContentUnderstandingConcurrencySuite.scala` lines 577-613).
  - Requests are not replayed, and no current SynapseML production path places an `AsyncClient` under a bounded scope, so I rated this Low.
- **Suggested Fix**: Any one of these:
  - Add a cancellation-callback registration to `RequestCancellation`/`Scope`, for example `register(onCancel: () => Unit): AutoCloseable`. `cancel()` would run the callbacks on the abort thread and `drain` would wait for them within `remaining`. CU would register `if (claimed.compareAndSet(false, true)) request.abort()`, so the claim protocol still prevents an abort and a reset from overlapping.
  - Count in-flight propagated futures per `Scope` in `AsyncClient.withOwner`, and have `drain` wait for the count to reach zero within the shared budget.
  - At minimum, document on `Scope.close` and `sendCancellableRequestsWithContext` that quiescence does not cover work on propagated async futures. Also have the CU test assert a bounded abort delay after close.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending