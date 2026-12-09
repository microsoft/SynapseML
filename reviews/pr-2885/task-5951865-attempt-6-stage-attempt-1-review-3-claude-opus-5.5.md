---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 6
stage_attempt: 1
round: 3
timestamp: "2026-12-07T03:10:48Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "745b5378abf8c4880d725901601dcdafacd024d38dae3482a91a46433fc80cb4"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-6-stage-attempt-1-review-3-claude-opus-5.5.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Changed core code, read in full:**
  - `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala`, lines 1–67.
  - `CancellableRequests.scala`: check/withRequest at 44–64, `Drain` at 68–107, `Scope` at 109–317, `map` at 319–372.
  - `Clients.scala`: `AsyncClient` object and `sendRequestsWithContext` at 50–97.
- [x] **Lock ordering (no deadlock found):**
  - `cancel` locks the parent, then each child (225).
  - `attach` holds only the parent's lock (154–157).
  - `runAsync` holds only its own lock and reads parent state without locking (133–143).
  - `Watch.run` releases its lock before calling `onCancel` (RequestCancellation.scala 29–33).
  - Both schedulers set `setRemoveOnCancelPolicy(true)` (CancellableRequests.scala 26–36; ContentUnderstandingProtocol.scala 65–75).
- [x] **Registration and admission races:**
  - `withRegisteredRequest` adds the request and then checks for cancellation (147–149). `cancel` sets `cancelled` before taking its snapshot (222, 227). Each request is therefore either aborted or rejected.
  - `runAsync` admits work under the same lock that `cancel` uses for its `activeAsync == 0` countdown (135–142 vs 223). `asyncStopped` cannot release while admitted work is still running.
  - `attach` rejects new children once the parent is cancelled (155).
- [x] **Shared timeout:**
  - Nested drains share one 5 s budget, measured from the earliest `drainStarted` (267–276).
  - Interrupted nested waits retry only while budget remains (`Drain.await`, 93–106).
  - Work that does not stop is reported by the `require` checks at 307–315.
- [x] **CU deadline and cancellation** (ContentUnderstandingProtocol.scala 116–148):
  - The `claimed` compare-and-set ensures exactly one of `abort` or `releaseConnection` runs.
  - `hasExpired` reads only the deadline timer's `expired` flag, so a cancellation is no longer reported as a timeout.
  - The watch follows `RequestCancellation.current`, which includes `Scope` owners that have no Spark task (`canCancel = true`).
- [x] **No replay:**
  - `checkInterrupted()` runs before every attempt (331) and immediately before `client.execute` (364). The Fabric 401 replay goes through the same `exchangeBeforeDeadline` path, so it is covered too.
  - The `UnknownHostException` and `IOException` handlers (379–399) call `checkInterrupted()` before deciding `notSent` or whether the failure is retryable.
- [x] **Per-operation clients preserved:**
  - `withClient` still builds one client per execute (ContentUnderstandingProtocol.scala 405+).
  - `HTTPRequestData.toHTTPCore` builds a new request on every call (HTTPSchema.scala 188–199). This supports the comment in `release` that requests are not reused.
- [x] **Tests inspected but not run:**
  - VerifyClients.scala 158–490.
  - The 2 new tests in ContentUnderstandingSubmissionSuite and the 2 new tests in ContentUnderstandingThrottlingSuite.
  - The completion and interrupt tests in VerifyCancellableRequests.
  - The ContentUnderstandingConcurrencySuite deadline tests (547–613), which still fit the new `Deadline` shape.
- [x] **Grep checks:**
  - No uses remain of the removed `fired` field or the old "owning Spark task" message.
  - In main core and cognitive code, `addTaskCompletionListener` appears only at CancellableRequests.scala:162 and in unrelated `BinaryFileFormat` code.
  - `AsyncClient.currentTaskContext` and `isTaskCancelled` remain only as compatibility shims (Clients.scala 51–56) and in tests.
- [x] **Platform:** `build.sbt` pins Spark 3.5.0 and Scala 2.12.17. Spark 3.5 and later run completion listeners without holding the TaskContext lock. So calling `isCompleted()` while holding a scope lock (`runAsync`, `attach`) cannot deadlock with the `close()` that the listener triggers.
- [x] **Considered and not reported** (by design or already present before this PR):
  - A normal end-of-input `close()` also drains inherited async work that was fetched ahead.
  - The `AsyncClient` iterator's `hasNext` throws instead of returning false.
  - Some tests allow 8 s against the 5 s drain budget.
  - `DeadlineExecutor` has only 4 threads, and an SSL `abort` can block.
  - Fabric token acquisition cannot be cancelled.
  - `close()` runs its cleanup only once.
- [ ] **Execution evidence:** this lens was read-only, so no build or test commands were run. The review relies on the caller-supplied validation (116 targeted tests, style and compile checks, two negative controls) without reproducing it.

## Issues

### Issue 1: A failure inside `Scope.cancel()` leaves the scope closed while its pool and requests keep running
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 219–246 (especially 221–227 and 241–242), 165–167, 261, 272, 277
- **Description**:
  - `cancel()` sets `closed = true` and `cancelled` first (221–222). It then cancels every child (225, new in this diff) before it shuts down its own pool, snapshots its requests, and starts its abort thread (226–242). None of these steps is isolated from a failure in an earlier one.
  - `abortWork` is assigned (241) before `thread.start()` (242).
  - The realistic trigger is `OutOfMemoryError: unable to create native thread` from a child's or this scope's `thread.start()`. Executors can already be near that limit because of per-scope pools, abort threads, and CU DNS and deadline threads. If that happens:
    - later sibling children are never cancelled;
    - this scope's `pool.shutdownNow()` never runs, and its registered requests are never aborted;
    - if `start()` failed, `abortWork` points at a `FutureTask` that will never run.
  - Nothing retries the cleanup. `closed` is already true, so later `cancel()` calls return the stale state, and `close()` runs only once (`cleanupAttempted`).
  - In `drain`, `cancel()` (272) is called outside `cleanup.attempt`. The error therefore skips the remaining child drains (277) and all waits, and `finally cleanup.finish()` (261) can replace it with an earlier recorded failure.
  - When the top-level watch triggers the cancel (165–167), the scheduled future swallows the error and nothing is logged. The later `close()` from the task completion listener waits the full 5 s and then reports "workers did not stop" or "abort did not stop", not the real cause.
- **Risk**:
  - Cleanup stops partway under thread exhaustion, which is exactly when this happens. The pool's core threads never time out, so they stay alive.
  - In-flight HTTP requests keep running after their owner is cancelled, which makes the exhaustion worse.
  - The reported error is misleading or hidden.
  - There is no replay risk, because workers still see `cancelled`.
- **Suggested Fix**:
  1. In `cancel()`, finish this scope's own work first: `pool.shutdownNow()`, snapshot the requests, then start the abort thread.
  2. Assign `abortWork` only after `start()` succeeds. If `start()` fails, run the aborts inline on the calling thread.
  3. Cancel children afterwards, wrapping each in try/finally or try/catch. Collect failures with `addSuppressed` and rethrow only after every step has run.
  4. In `drain`, call `cancel()` inside `cleanup.attempt`, or make sure its failure is kept as primary rather than masked by `finish()`.
  5. Log failures from a watch-triggered `cancel()`.

### Issue 2: `Drain.finish()` can throw an `InterruptedException` and hide the real "work did not stop" failure as suppressed
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 77–84, 88–91 (callers: 93–106, 297–302, 306–315)
- **Description**:
  - `record` keeps whichever exception arrives first as the primary failure.
  - If the closing thread is interrupted during the drain, that `InterruptedException` becomes primary. This happens when the top-level abort wait rethrows it (299–301) or when `Drain.await` records it (100–102).
  - Real cleanup failures recorded later are then attached only as suppressed exceptions: the pool not terminating, inherited async work still running, or a stuck nested abort (307–315).
  - `quiescent` is false in this case, but `close()` still throws an `InterruptedException`. Its message is usually `null` because it comes from `FutureTask.get`.
  - This can happen when a task is killed while a slow close is already running.
- **Risk**:
  - The review plan requires close to report a failure when inherited work does not stop. That failure surfaces as an ordinary interruption.
  - Callers that treat `InterruptedException` as harmless (restore the flag and move on) will miss leaked workers or in-flight requests.
  - Spark's `TaskCompletionListenerException` message shows the interrupt's empty message, not "request quiescence is not confirmed". The real cause appears only in the logged suppressed chain.
- **Suggested Fix**:
  - In `finish()`, when `cleanupFailed` is set, throw the first non-interrupt failure as primary. Attach any `InterruptedException` as suppressed and still restore the interrupt flag.
  - Throw `InterruptedException` as primary only when the drain finished cleanly. This keeps the expectation in "interrupting a child close preserves its abort for a concurrent parent close" (VerifyClients.scala 384–446).
  - Add a test: interrupt a top-level closer during the abort wait while a worker ignores interrupts. Assert that the thrown exception is the quiescence failure and that the thread is still interrupted.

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