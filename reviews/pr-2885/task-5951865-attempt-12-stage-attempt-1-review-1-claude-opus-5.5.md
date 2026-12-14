---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 12
stage_attempt: 1
round: 1
timestamp: "2026-12-07T19:01:23Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "4e8ae15f7697e023d368d34d35f1276ffe5f16f34a22a748b89b206270d3bdb1"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-12-stage-attempt-1-review-1-claude-opus-5.5.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Request registration still works the same way.** `withRequest` now calls `RequestCancellation.current.withRegisteredRequest` and lets the subclass decide what to do.
  - Files: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala:54-56,158-165` and `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala:19-22`.
  - This gives the same result as the old pattern match. The base class runs `check(); action`, and `Scope` registers the request and then removes it.
  - The only main caller is `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala:640`.
  - Traced the no-replay test `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala:23-38`: the `IOException` leads to the retry pause, `CancellableRequests.check()` then raises `CancellationException("Synthetic task cancellation")`, and the client is called exactly once.
- [x] **Queued work cannot start after close.**
  - Files: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala:59-68,76,91` and `CancellableRequests.scala:146-155,261-274`.
  - Admission checks for cancellation and increments the counter while holding the same lock that `cancel()` uses. After close, a queued runnable is rejected before `sendRequestWithContext` is called.
  - The default `workerContext` is still `ExecutionContext.global`, so production behaviour is unchanged.
  - Traced `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala:246-273`: with concurrency 2, `bufferedAwait` prefetches two runnables. Both are rejected with "scope is closed", and the send is never called.
- [x] **Nested scopes share one drain budget.** File: `CancellableRequests.scala:132-133,276-346`.
  - Every scope inherits `drainBudget` from the root scope.
  - `remaining` takes the shorter of two limits: time since this scope's first drain started (`drainStarted`, which is never reset) and time since the current cleanup started.
  - A child detaches from its parent only when its cleanup succeeds.
  - Locks are always taken in the same order (cleanupLock → scope monitor → child monitor), so there is no lock inversion.
  - Traced these tests against their timing limits: `VerifyClients.scala:365-391` (250 ms), `468-502` (shared 2 s, less than 3.5 s), `580-601` (1500 ms, no renewal, less than 1 s), `603-613` (detach) and `615-645` (nested abort interrupted at the deadline).
- [x] **Interrupts and nested aborts.** Files: `CancellableRequests.scala:95-110` (`retryThroughInterrupts`) and `312-331` (nested versus root abort wait).
  - Traced `VerifyClients.scala:504-568`. The interrupted child close records `InterruptedException` without marking cleanup as failed, keeps waiting, and restores the interrupt flag. The concurrent parent close then completes cleanly.
- [x] **Failure priority.** Files: `CancellableRequests.scala:63-93` (`Drain.priority`, `record`, `finish`) and `238-259` (`startAbort`).
  - Traced `VerifyClients.scala:217-244`: the raw OOM is thrown with no suppressed exceptions, child workers are interrupted, and a second close does nothing.
  - Checking the `guarded` caller path turned up Issue 1.
- [x] **Caller error messages.** Files: `RequestCancellation.scala:36-41` and `CancellableRequests.scala:141-142,310,321,336-337,342-344`.
  - Searched `core/src`, `cognitive/src` and `docs` for the old and new message text. No code, test or doc depends on the old wording.
  - Content Understanding (CU) handles `CancellationException` by type only, never by message.
  - The new outstanding-count message led to Issue 2.
- [x] **Downstream CU behaviour.** File: `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala:116-149,255-264,322-404`. I traced the new tests in `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottlingSuite.scala`:
  - **Lines 88-117:** the interceptor throws before a connection opens, so the stub server receives no request. The DNS failure becomes a `CancellationException` whose cause is the `UnknownHostException`. An I/O failure on an interrupted thread becomes an `InterruptedException` whose cause is the `IOException`.
  - **Lines 119-139:** the watch claims the request at about 50 ms, and the 2 s deadline then loses the compare-and-set. Result: one `abort`, no `releaseConnection`, and the deadline is not marked expired.
  - **`ContentUnderstandingSubmissionSuite.scala:103-108`:** the stricter assertion is valid because close waits for the admitted async handler, which completes `finished` before it leaves admission.
- [x] **Docs and visibility.**
  - The `HTTPClients.scala:84-94` doc comment and `docs/Explore Algorithms/OpenAI/Unified AI prompting.md` (about lines 650-662) match the shared five-second budget and how cleanup failures are reported.
  - `mapWithAbortStarter` is called only from `map` and from tests.
  - `workerContext` is `private[http]`, and `Scope` is visible only inside the `private[http]` object. No public JVM signature changes.
  - Removing `@deprecated` affects only `private[ml]` forwarders, which have no callers in the repository.
- [x] **Independence.** I did not read any review artifacts, run directories or session files, and kept searches within `core/src`, `cognitive/src` and `docs`.
- [ ] **Tests not run by this reviewer.** This lens was read-only. I did not reproduce the supplied validation evidence (215 Scala tests, PySpark job-group runs, style and compile); it is taken as reported.

## Issues

### Issue 1: A fatal abort-startup failure during `guarded` cleanup discards the original iterator failure
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 250-258 (`startAbort`), 70-93 (`Drain.priority`, `record`, `finish`), 361-367 (`guarded`)
- **Description**:
  - **Before this change:** when the abort thread could not start, the error was wrapped in `IllegalStateException(..., oom)`. If `hasNext` or `next` then failed (for example a `TimeoutException` from `scope.await`, a worker exception, or a `TaskKilledException`/`CancellationException` from `checkTask`), `guarded` closed the scope, attached the cleanup failure to the original error with `case cleanup: Exception => suppressDistinct(error, cleanup)`, and rethrew the original error.
  - **Now:** `startAbort` stores the raw `OutOfMemoryError`. `Drain.record` ranks it above every other failure, and `Scope.close()` throws it.
  - **The gap:** `guarded` only catches `Exception` from `scope.close()`. The OOM escapes the catch handler, so the original `error` is neither rethrown nor attached as suppressed.
  - **Inconsistency:** `Drain.record` follows the opposite rule. When a higher-priority failure replaces an earlier one, it keeps the earlier one as suppressed (`error.addSuppressed(original)`).
  - **Test gap:** the new test `VerifyClients.scala:217-244` only covers an explicit `close()` with no earlier failure, so the `guarded` path is not tested.
- **Risk**:
  - If native threads run out while requests are in flight, the root cause (request timeout, worker exception or Spark kill reason) is missing from the thrown exception.
  - In a Spark task, the raw `OutOfMemoryError` now comes out of the task thread, and Spark executors treat that as fatal and send it to the uncaught-exception handler. Before, the original failure failed the task normally.
  - The result is that executor-terminating escalation can happen without the cause that triggered cleanup. Severity is Low because this only happens under resource exhaustion.
- **Suggested Fix**:
  - Handle cleanup failures that are not `Exception`s in `guarded`, for example `case cleanup: Exception => suppressDistinct(error, cleanup)` plus `case fatal: Throwable => suppressDistinct(fatal, error); throw fatal`. The escalated error then carries the original as suppressed.
  - If executor-fatal escalation is intended, keep it, but still attach the original error and document the choice next to `startAbort`.
  - Add a focused test:
    1. Call `mapWithAbortStarter(Iterator.single(1), 1, 1.nanosecond, _ => throw exhaustion)` with a worker blocked inside `CancellableRequests.withRequest`.
    2. After registration, call `next()`, which should fail with a `TimeoutException`.
    3. Assert that the thrown error is `exhaustion` and that its suppressed exceptions include the `TimeoutException`.

### Issue 2: The async drain error can report "0 outstanding" for workers it says did not stop
- **Severity**: Low
- **File**: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`
- **Line(s)**: 340-346
- **Description**:
  - The new message reads `activeAsync` while holding the scope monitor. That read happens after a separate `asyncStopped.getCount != 0L` check that does not hold the lock.
  - An admitted handler can finish between those two reads. Its `finally` block decrements `activeAsync` and releases the latch under the same monitor, and the locked read may even block until that block finishes.
  - Close then throws "Asynchronous HTTP request workers did not stop (0 outstanding); quiescence is not confirmed", which contradicts itself.
  - The spurious-failure race itself existed before this change, but the new count makes it self-contradictory.
- **Risk**:
  - The window is narrow and only occurs at the drain deadline.
  - Operators get a misleading message and an unnecessary cleanup failure. That failure also keeps a nested scope attached, so its parent reports it again.
  - There is no data or security impact.
- **Suggested Fix**:
  - Base both the decision and the message on one read under the lock, for example `cleanup.attempt { val outstanding = synchronized { activeAsync }; if (outstanding != 0) throw new IllegalStateException(s"... ($outstanding outstanding) ...") }`.
  - This is safe because `cancel()` has already set `closed`, and admission is rejected after close. A zero count read under the monitor therefore means the latch has already been released.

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
