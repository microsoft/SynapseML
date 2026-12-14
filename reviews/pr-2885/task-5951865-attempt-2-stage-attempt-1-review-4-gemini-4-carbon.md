---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 2
stage_attempt: 1
round: 4
timestamp: "2026-12-04T20:05:29Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "346ba55d573052bd0673edcc06a8f422fe29e7b8aea8948e2810500ca23ecba4"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-2-stage-attempt-1-review-4-gemini-4-carbon.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` (lines 1-58) for `ThreadLocal` owner restoration, `taskEnded` semantics, and one-shot `watch` self-cancellation via `lazy val handle` before `onCancel`.
- [x] Inspected `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` (lines 1-265) and `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala` (lines 1-90) for nested `Scope` propagation, `withRegisteredRequest` vs. `cancel()` ordering, and `TaskKilledException` kill-reason preservation in `checkTask()`.
- [x] Inspected `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala` (lines 114-143, 246-253, 318-390), `ContentUnderstandingLogging.scala` (lines 1-70), and callers in `ContentUnderstanding.scala` and `ContentUnderstandingDnsResolver.scala` for per-operation client lifecycle, deadline/cancellation interaction, and no-replay invariants.
- [x] Inspected new and existing test suites in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` (lines 154-298), `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` (lines 1-420), `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala` (lines 37-105), and `ContentUnderstandingConcurrencySuite.scala` (lines 550-615), alongside the supplied JDK 11 validation evidence.

## Issues

### Issue 1: `DeadlineControl.release` reads `!deadline.fired.get()` non-atomically, racing `releaseConnection()` against `watch`/`future` `request.abort()`
- **Severity**: Medium
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala
- **Line(s)**: 120-142, 345-352, 389
- **Description**: `DeadlineControl.schedule` guards both the deadline task (`future`, line 124) and the `RequestCancellation.current.watch` callback (`cancellation`, line 129) with `if (fired.compareAndSet(false, true)) request.abort()`, intending exclusive ownership of `request` between abort and normal cleanup. However, `DeadlineControl.release` (lines 135-142) cancels both `ScheduledFuture`s with `cancel(false)` and then only reads `if (!deadline.fired.get()) { request.releaseConnection() }` instead of atomically claiming `fired`. In `RequestCancellation.watch` (`RequestCancellation.scala` lines 21-24), the `DeadlineExecutor` worker executes `val claimed = handle.cancel(false)` (`claimed == true`) *before* running `onCancel` (`fired.compareAndSet(false, true)`). If the request thread enters `DeadlineControl.release` during that window (or after `future` has entered `run()` before its CAS), `deadline.cancellation.foreach(_.cancel(false))` and `deadline.future.cancel(false)` return `false` without waiting for the running callback, `deadline.fired.get()` is still `false`, and `release` calls `request.releaseConnection()` while the `DeadlineExecutor` callback subsequently wins `fired.compareAndSet(false, true)` and calls `request.abort()`. Additionally, `exchangeBeforeDeadline` calls `DeadlineControl.schedule` (line 345) before `checkInterrupted()` (line 352), so cancellation during `data.toHTTPCore` (line 340, as in `"cancellation during CU request construction prevents dispatch"`) schedules a 0ms watch on `DeadlineExecutor` and immediately throws into `DeadlineControl.release`, directly entering this race.
- **Risk**: `HttpRequestBase.releaseConnection()` (`AbstractExecutionAwareRequest.reset()`, which clears `cancellableRef` and resets `aborted` to `false`) and `HttpRequestBase.abort()` can execute concurrently or out of order across the caller thread and `DeadlineExecutor`, violating `DeadlineControl`'s ownership invariant (`ContentUnderstandingConcurrencySuite.scala` line 558: `"Do not reset a request while cancellation owns it."`).
- **Suggested Fix**: Have `DeadlineControl.release` claim the same atomic ownership state via `compareAndSet(false, true)` before calling `request.releaseConnection()` (using a dedicated `claimed: AtomicBoolean` separate from deadline expiration; see Issue 2), and call `checkInterrupted()` before `DeadlineControl.schedule(request, budget.remainingMs)` in `exchangeBeforeDeadline` (while retaining the post-schedule `checkInterrupted()` inside `try`) so pre-cancelled requests do not schedule deadline/watch tasks at all.

### Issue 2: Sharing `Deadline.fired` between cancellation watch and deadline timer causes `hasExpired` to misclassify cancellation races as `OperationTimedOut`
- **Severity**: Low
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala
- **Line(s)**: 115-132, 371-372, 378-387
- **Description**: `Deadline.hasExpired(budget)` (line 117) checks `fired.get() || budget.remainingMs == 0`, assuming `fired` means the operation deadline timer triggered. With `RequestCancellation.current.watch` (lines 127-130) also setting `fired.compareAndSet(false, true)`, `fired` becomes `true` on owner cancellation (Spark task completion/kill or bounded `Scope.close()`) even when `budget.remainingMs > 0`. In `exchangeBeforeDeadline`, `UnknownHostException` (lines 371-372) and `IOException` (lines 378-379) call `checkInterrupted()` and then immediately evaluate `deadline.hasExpired(budget)`. If an `IOException` or `UnknownHostException` occurs with budget remaining and owner cancellation fires on `DeadlineExecutor` right after `checkInterrupted()` returns on line 371 or 378, `fired.get()` is `true` and `deadline.hasExpired(budget)` erroneously reports `true`.
- **Risk**: A non-timeout transport error racing with owner cancellation is misclassified as `OperationTimedOut` (and for unsent requests sets `expiredBeforeDispatch = notSent && expired` to `true`, altering `retainPollState` / `getAnalyzerResponse` handling or returning a false timeout diagnostic in `"submit"` mode if `execute` finishes before the next cancellation check).
- **Suggested Fix**: Track request-abort/release ownership (`claimed: AtomicBoolean`, shared by `future`, `cancellation`, and `release`) separately from deadline expiration (`expired: AtomicBoolean`, set to `true` only inside `future` before calling `request.abort()`), and define `hasExpired(budget)` as `expired.get() || budget.remainingMs == 0`.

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