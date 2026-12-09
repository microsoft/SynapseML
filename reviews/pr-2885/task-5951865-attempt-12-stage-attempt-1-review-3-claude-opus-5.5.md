---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 12
stage_attempt: 1
round: 3
timestamp: "2026-12-07T18:54:24Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "1ef28e2abe21f2e96e391d63cfc842cd92e62d60773248feca3e04ea682c448f"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-12-stage-attempt-1-review-3-claude-opus-5.5.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read all of `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`. This covers `Drain` (priority, `record`, `finish`, `retryThroughInterrupts`), `Scope` (`parent`, `drainBudget`, `cancellationMessage`, `withAsyncAdmission`, `withRegisteredRequest`), the out-of-memory handling in `startAbort`, `cancel`/`close`/`drain`, and `guarded` in `mapWithAbortStarter`.
- [x] Queued and admitted work: `withAsyncAdmission` checks `isCancelled` and increments `activeAsync` under the same monitor `cancel()` uses to set `closed`/`cancelled` and count down `asyncStopped`. Work queued on `AsyncClient.workerContext` (`Clients.scala`, `runWorker`) is therefore either drained or rejected; it cannot start after `close()` returns. With concurrency 2, `AsyncUtils.bufferedAwait` creates both futures before awaiting the first, so the new queued-worker test really does queue two runnables before close.
- [x] Nested drain deadlines: `drainBudget` is inherited from the root scope, and `drainStarted` is fixed at the first drain. `remaining` takes the minimum of the scope's budget since its first drain and the current cleanup's budget, so a re-drained child gets no new deadline. The tightened bounds in the `VerifyClients.scala` tests (2 s budget with a < 3.5 s assertion; 1.5 s budget with < 1 s) still catch both a renewed deadline and an unshared budget.
- [x] Failure priority: `priority(error) > priority(original)` means the two errors are different objects, and `suppressDistinct` handles equal priority, so an error can't suppress itself. The only `Error` that reaches `record` is the out-of-memory error from `signalFailures`, because `attempt` and `retryThroughInterrupts` catch only `Exception`.
- [x] Diagnostics in `RequestCancellation.scala`: the base `withRegisteredRequest` keeps the old `check()`-then-action behavior outside a scope. `cancellationMessage` reaches `Scope` through the private `cancellationException`, and the kill reason, "task has completed" and "scope is closed" messages take precedence as intended. Calling `TaskContextImpl.isCompleted()` under the scope monitor adds no new lock edge, because `isCancelled` already did that. Spark 3.5.0 (`build.sbt`) runs completion listeners outside that lock.
- [x] Content Understanding (CU) paths in `ContentUnderstandingProtocol.scala`: traced `DeadlineControl.schedule`/`release` (the `claimed` compare-and-set), `exchangeBeforeDeadline`'s `UnknownHostException`/`IOException` handlers, and `checkInterrupted(cause)` against the new `ContentUnderstandingThrottlingSuite` tests. `ContentUnderstandingThrottling.retry` swallows neither exception. The explicit failure message in `ContentUnderstandingSubmissionSuite` holds because `finished` completes before the async handler decrements `activeAsync`.
- [x] No-replay path in `HTTPClients.scala`: `boundedWithFabricAuth` → `withRequest` → `sendWithRetryPolicy` → `keepTrying` → `retryPause` → `CancellableRequests.check()`. The new split1 test stops after one send even with 0 ms delays. `TaskContextTestSupport.interrupt()` calls `markInterrupted` with the reason the test asserts.
- [x] Production callers (`HTTPTransformer.transformCancellable`, `AIPrompt.infer`) don't check the type or message of a `close()` failure. The out-of-memory change therefore only affects generic handlers, which leads to Issue 1.
- [ ] Tests not executed: this reviewer is read-only. I relied on the supplied validation evidence and did not run any tests.

## Issues

### Issue 1: `guarded` loses the original failure when `close()` throws the now-unwrapped `OutOfMemoryError`
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 250-258 (`startAbort` catch), 90-93 (`Drain.finish`), 361-367 (`guarded`)
- **Description**: This diff stops wrapping an abort-thread startup failure in `IllegalStateException`. `startAbort` now puts the raw `OutOfMemoryError` into `signalFailures`, `Drain.record` gives it top priority, and `close()` rethrows it from `finish()`.
  - `guarded` was not changed, and it only catches `Exception` around `scope.close()`.
  - Suppose `hasNext`/`next()` fail while a request is still registered, for example with `TimeoutException("HTTP concurrent request timed out")` from `Scope.await`, a `TaskKilledException`, or a send failure. If the abort thread then can't start, the `OutOfMemoryError` escapes the inner `try`.
  - The original error is then neither rethrown nor attached as suppressed. Before this diff, the `IllegalStateException(cause = OOM)` was caught and added as suppressed to the original error.
  - `Drain.record` now uses "higher priority is primary, the rest are suppressed", but `guarded` doesn't follow that rule.
  - The updated test calls `outer.close()` directly, so it never exercises `guarded`.
- **Risk**: When the JVM runs out of native threads, the failure that triggered cleanup (a timeout, a kill reason, or a send error) disappears from the task failure. Operators see only "unable to create native thread" plus internal cleanup errors.
  - On the task thread, this path changes outcome. It used to fail the task with the original error; it now throws an `OutOfMemoryError`, which Spark treats as fatal to the executor. That may be intended, but the triggering error should still be kept.
- **Suggested Fix**: Apply the same priority rule in `guarded`:
  ```scala
  try scope.close() catch {
    case cleanup: Exception => suppressDistinct(error, cleanup)
    case fatal: OutOfMemoryError => suppressDistinct(fatal, error); throw fatal
  }
  ```
  Alternatively, catch `Throwable` and pick the primary error with the same priority as `Drain`. Add a `VerifyClients` case:
  - `mapWithAbortStarter(..., _ => throw exhaustion)` with a short timeout and a registered, blocked request;
  - `next()` times out;
  - assert that `exhaustion` is thrown and that its `getSuppressed` contains the `TimeoutException`.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver Decision

{
  "tier": "Medium",
  "source": "Existing pre-commit Medium tier; human requests independent review-code of fixes and affected systems before commit and push.",
  "changeSize": "Eight files since last reviewed candidate: bounded HTTP ownership, worker dispatch, close documentation and Scala regression tests.",
  "cyclomaticComplexity": "Concurrent admission, inherited drain deadlines, failure priority, interruption and downstream transport effects.",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": ["claude-opus-5.5"],
  "reasoning": "low,medium,high,xhigh,max; highest selected. Exact live catalog model supports max.",
  "rationale": "Continue the explicitly authorized complementary Anthropic reviewer following missing Carbon verdicts; Opus is the frontier coding family in Anthropic models overview and 5.5 is in this live catalog.",
  "modelAccess": "Established enterprise-managed Microsoft GitHub Copilot CLI route. Read-only reviewer, no yolo, no vendor API or additional repository.",
  "overrideSource": "User selected review-code and a fix-delta plus downstream impact scope, not an unrelated full audit; previously approved Opus fallback.",
  "gate": "Attempt 12, stage attempt 1, six independent lenses. All required verdicts must be clean on this snapshot before publication. No CI or merge.",
  "validation": "215 distinct Scala tests passed, including real Spark cancellation; PySpark job-group cancellation passed all six scenario/interrupt combinations using generated wrappers and candidate JARs. No skips. Root Scala main/test style and compile passed. A separate admission-bypass negative control failed the queued-worker test as intended.",
  "sourceDiffSha256": "574B079A23F977F4492B3C3004376B7C61ED3A2840AECD4986DA11D29E346F4D",
  "fullCandidateSha256": "4E242C68DD48E613974F90D1378C796431EDB876BE4C363D6A0E9E561B99002C",
  "baseCommit": "5979e735373fe0dec6b4a7e0b2e01a897f2645e9"
}
