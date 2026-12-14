---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 6
stage_attempt: 1
round: 4
timestamp: "2026-12-07T03:14:39Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "134ca329b17d6ae4a045a4822ea809c336b221b5219d4e751464b253e4cc5340"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-6-stage-attempt-1-review-4-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Cancellation watch claims exactly once.** In `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala:19-37`, `Watch.start` stores `handle` while holding the Watch lock, so `run` can't claim before the handle exists. `run` claims through `handle.cancel(false)`. That call returns true for exactly one caller: either this tick, or an outside `release`/`cancel`. So `onCancel` runs at most once and never after the watch was cancelled from outside. The lock is released before `onCancel` runs, so the Watch lock is never held while the Scope lock is taken. `current`/`isCancelled` (47-58) both check `Active` first and then `TaskContext`. `withOwner` (60-66) restores or removes the previous owner in `finally`.
- [x] **Deadline and cancellation aborts can't overlap.** In `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala:116-148`, one `claimed` compare-and-set decides between the deadline abort (125-132), the owner-cancellation abort (134-136) and `release`'s `releaseConnection` (140-147). Only the real deadline sets `expired`, so `hasExpired` (119) never reports a cancellation as an operation timeout. I re-traced `ContentUnderstandingConcurrencySuite.scala:547-575` against the new claim logic: `release` never resets a request that the deadline already claimed.
- [x] **The dispatch guard blocks replay.** The new `checkInterrupted()` at `ContentUnderstandingProtocol.scala:364` runs after `DeadlineControl.schedule` (358) and inside the `try`. Its `CancellationException` matches neither catch arm and still reaches `release` (400). Both transport catch arms call `checkInterrupted()` (381, 388) before `hasExpired`, and owner cancellation is one-way. So an abort triggered by the watch always surfaces as a cancellation, never as a retryable `WireResponse`. Every replay path goes back through `exchangeBeforeDeadline` and its guard: the Retry-After loop (`ContentUnderstandingThrottling.scala:110-140`, with `ContentUnderstandingBudget.scala:31-52` checking every 50 ms) and the Fabric 401 refresh (`ContentUnderstandingFabric.scala` `exchange`).
- [x] **No async work starts after close begins.** In `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala:133-143` and `219-246`, `runAsync` admission and `cancel()` use the same Scope lock. A closed scope is always cancelled, so no work is admitted after `cancel` counted `asyncStopped` down, and the count-down in `runAsync`'s `finally` can't be lost. Queued `AsyncClient` futures that start after close fail at `Clients.scala:61-71` (`check(owner)`, then admission) before their body runs.
- [x] **Request registration and locking are safe.** In `CancellableRequests.scala:145-157` and `219-246`, `withRegisteredRequest` registers and then checks, while `cancel` marks cancelled and then snapshots the requests. With ConcurrentHashMap and AtomicBoolean, at least one side always sees the other, so a request is either aborted or never sent. The only nested locking goes parent to child (`cancel` calls `children.cancel()`). `attach` (154-157) takes only the parent lock and, through `checkTask`, rejects children once the parent is cancelled.
- [x] **The drain budget arithmetic is correct.** In `CancellableRequests.scala:68-107` and `248-316`, `remaining` (273-276) works out to `max(0, DrainNanos - (now - min(drainStarted, cleanup.started)))`, so a parent and its children share one 5 s budget. `Drain.await` is `@tailrec final`. It retries only on `InterruptedException` while budget remains, and `record`/`finish` clear the caller's interrupt and then restore it. Interrupt-only failures don't count against `quiescent`, so `children.clear()` and `parent.children.remove` run only when the waits confirmed termination.
- [x] **Async owner handling is correct.** In `Clients.scala:81-96`, the owner is captured once per `sendRequestsWithContext`, and `hasNext`/`next` check it before pulling input. The concurrency-1 path in `AsyncUtils.scala:35-36` is lazy, which matches the `!pulled` assertion in the "deferred async requests" test. `withOwner` turns `InterruptedException` into a completed `CancellationException` and clears the pool thread's interrupt flag.
- [x] **New tests are logically sound.** I traced all of them line by line: `VerifyClients.scala:158-476` (12 tests), `ContentUnderstandingSubmissionSuite.scala:37-89` and `ContentUnderstandingThrottlingSuite.scala:32-77`.
  - In the taskless-scope CU test, `finished` is completed inside `runAsync` before `asyncStopped` counts down. So `Await.result(..., Duration.Zero)` after `pending.close()` gives the same result every run, and `Try` doesn't swallow `InterruptedException`.
  - In the dispatch-guard test, `abort()` is overridden to do nothing, so the guard is the only thing stopping the POST. That matches the supplied negative control.
- [x] **Callers and wider behavior checked.**
  - Callers: `HTTPClients.scala:84-91, 126-141, 333-366, 621-650`. `AsyncClient.currentTaskContext`/`isTaskCancelled` are now used only by tests, and no test asserts the old "owning Spark task has ended" message.
  - Treating task completion as cancellation is safe: the only other completion listener in core/cognitive main code is `BinaryFileFormat.scala:166`, which sends no HTTP.
  - Closing on task completion was already existing behavior, as `VerifyCancellableRequests.scala:263-323` shows.
- [x] **Raised test timeout matches the plan.** In `VerifyBoundedRequests.scala:217-261`, the consumer join went from 5 s to 10 s. That matches the new behavior: an interrupted close keeps waiting for workers within the shared 5 s budget, then throws `InterruptedException` with the worker failure attached as suppressed. This fits the plan's "report failure within the shared timeout" and is intended, not a defect. Deadlines, per-operation clients (`withClient`) and no-replay all still hold.
- [x] **Review stayed independent.** I didn't open `reviews\pr-2885`, other reviewers' reports, or any session or checkpoint files. Searches stayed within the source and test paths under review.
- [ ] **Tests were not run.** This lens is read-only. I relied on the supplied validation evidence: 116 targeted tests passed with none skipped, style and compile checks passed, and both negative controls behaved as described.