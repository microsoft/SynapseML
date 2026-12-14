---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 7
stage_attempt: 1
round: 3
timestamp: "2026-12-07T03:53:10Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "8b7bd11b266ba21e501849e06419ad9a170f385abf46a42456665770da643b1f"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-7-stage-attempt-1-review-3-claude-opus-5.5.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Owner resolution and watch (`core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala`, lines 1-75).**
  - `current` (55-58) and the static `isCancelled` (60-66) resolve the same owner.
  - `withOwner` (68-74) restores or removes the ThreadLocal on every exit path.
  - The `Watch` claim (37-41) cancels its own periodic handle before running `onCancel`, so the callback runs at most once and polling stops first.
  - No deadlock between the two locks. `observeCancellation` takes the Scope lock, then the Watch lock in `start()` (32-36). The monitor releases the Watch lock before `onCancel` takes the Scope lock.
- [x] **Admission, registration and cascade races (`CancellableRequests.scala`).**
  - **Async admission:** `withAsyncAdmission` (137-147) checks and increments under the same monitor as `cancel()` (229-256). Queued `ExecutionContext.global` futures therefore cannot be admitted after the drain sees zero.
  - **Request registration:** `withRegisteredRequest` (149-156) adds the request before checking. `cancel()` sets `cancelled` (232) before snapshotting `requests` (235). So a request is either aborted or rejected, never missed.
  - **Child attach:** `attach` (158-161) and the cascade (253) both hold the parent monitor, so a child cannot attach after the cascade has run.
- [x] **Shared drain deadline (`CancellableRequests.scala` 68-110 and 258-329).**
  - `remaining` (285-288) counts from the earliest of the scope's first drain and the current `Drain`.
  - Children (289), the abort (290-317), the pool (318-322) and admitted async work (323-328) all share one 5 s budget.
  - `Drain.await`/`record`/`finish` retry interrupted waits until the deadline and restore the interrupt flag.
  - A failed child does not renew its parent's budget (asserted at `VerifyClients.scala` 476-496).
- [x] **CU deadline and cancellation (`cognitive\...\contentunderstanding\ContentUnderstandingProtocol.scala`).**
  - In `DeadlineControl` (116-148), the timer (125-132), the cancellation watch (134-136) and `release` (144) all contend on one `claimed` compare-and-set.
  - `expired` is written only by the timer (128), so cancellation no longer looks like a deadline expiry.
  - Both catch branches call `checkInterrupted()` before `hasExpired` (381-382, 388-390).
  - The new check before `client.execute` (364) covers the 50 ms initial delay of the watch.
  - `release` runs in `finally` (400).
- [x] **No replay.**
  - Cancellation is checked before each retry attempt (331), on every pause tick (`ContentUnderstandingBudget.scala` 33, 40) and while reading the body (272).
  - DNS waits (`ContentUnderstandingDnsResolver.scala` 43, 70, 132) run on the request thread, and only `delegate.resolve` moves to the DNS executor, so the owner stored per thread is kept.
  - The bounded path checks again before a replay after a Fabric 401 refresh (`HTTPClients.scala` 342, 348, 366).
  - `withClient` still creates one client per operation.
- [x] **Async owner capture (`Clients.scala` ~50-92).**
  - The owner is captured on the calling thread.
  - Input is not pulled once the owner is cancelled.
  - `runWorker` sets the owner for the worker and registers it through admission.
  - The explicit `ExecutionContext.global` at line 88 matches what `HTTPTransformer.scala` 115-116 already passes.
- [x] **Production reach.**
  - `HandlingUtils.bounded` (`HTTPClients.scala` 621-650) is the only caller of `withRequest`, reached through AIPrompt `DefaultHandler` (`AIPrompt.scala` 136).
  - CU runs under task owners through `HTTPTransformer.transform`.
  - Nested scopes and CU work owned by a scope occur only in tests.
- [x] **New tests read.**
  - Read the 3 new tests in `ContentUnderstandingSubmissionSuite`, the 2 in `ContentUnderstandingThrottlingSuite`, `VerifyClients.scala` 158-530 and `VerifyCancellableRequests.scala` 260-560.
  - Each new CU test would fail without its matching change: the check before execute, the exclusive cleanup claim, and the CU watch owned by the scope.
- [x] **Reviewed and not reported.**
  - **Root abort interrupted when the closer is interrupted (309-315):** intentional (comment at 275-276) and tested (`VerifyCancellableRequests.scala` 376-455). Apache's `abort()` has no interruptible waits, so the interrupt does not stop a real abort.
  - **Exhausting a parent cancels unconsumed children (~365-369):** the plan's invariant requires this. `sendCancellableRequestsWithContext` (`HTTPClients.scala` 85-90) yields fully read responses, so no production result can hold a child iterator.
  - **Wall-clock margins in the new tests (`VerifyClients.scala` 388-391, 439-447, 491):** they follow the existing `VerifyCancellableRequests` conventions.
  - **A concurrent second `close()` not confirming quiescence:** existed before this diff.
- [ ] **Tests and builds were not run.** This review is read-only. I considered the supplied evidence (119 targeted tests and the negative controls) but did not rerun it.

## Issues

### Issue 1: An `Error` while starting the abort thread stops the child cascade and leaves requests never aborted
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 223-227 (`signal`); 229-256 (`cancel`: `thread.start()` at 250, child cascade at 253); 169-171 (monitor watch calling `cancel()`); 283 and 318-322 (`drain`)
- **Description**: `signal` catches only `Exception`. `thread.start()` at line 250 can throw `OutOfMemoryError: unable to create native thread`. That is most likely on an executor that is already short of threads, which is when cancellation runs. Because `closed` and `cancelled` are already set (231-232), three things follow:
  1. `abortWork` is never set, and every later `cancel()` returns early. Nothing ever retries the abort, so this scope's in-flight requests are never aborted.
  2. The child cascade at 253 is skipped.
     - If a later `drain` reaches line 289, it cancels the children. If the `Error` was raised inside `close()` itself (line 283), the drain stops before reaching the children, and `cleanupAttempted` prevents a retry.
  3. When the caller is the shared `CancellationMonitor` watch (169-171), the `Error` leaves `Watch.run` and is silently dropped.
     - The watch had already cancelled its own handle, so `FutureTask.runAndReset` cannot store the exception, and nothing logs it.
     - The next `close()` then waits the whole 5 s drain and reports only "HTTP request workers did not stop".
- **Risk**: When the executor runs out of threads, killing a task waits the full drain budget. Blocked workers run on until their socket timeout. The only error reported is misleading, and the real cause is lost. The trigger is narrow, so this is Low. The unguarded `thread.start()` existed before this diff, but the new `signal` wrapper and child cascade make it newly possible to skip cancelling children.
- **Suggested Fix**:
  - Run the child cascade in a `finally`, or before starting the abort thread, so a failed start cannot skip it.
  - Catch the thread-start failure around `thread.start()` only. Record it in `signalFailures` as an `IllegalStateException("HTTP request abort could not start; request quiescence is not confirmed", cause)` so `drain` fails immediately with the real cause.
  - Optionally, keep the `FutureTask` that never started in `abortWork`. `drain` runs on the closing thread, never the shared monitor, so it can run the abort itself within the remaining budget.
  - Cover this with a package-private abort-thread factory whose `start()` throws. Assert that children are cancelled and that `close()` reports the cause.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending