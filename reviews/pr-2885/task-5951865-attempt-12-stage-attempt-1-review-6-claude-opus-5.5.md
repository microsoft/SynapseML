---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 12
stage_attempt: 1
round: 6
timestamp: "2026-12-07T18:57:40Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "0da7660e29f509e59a0c172b8cec23a1330b965fc13bbb77a81c59e0c9819266"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-12-stage-attempt-1-review-6-claude-opus-5.5.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Core file:** Read all of `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` (401 lines) and matched each diff hunk against it:
  - `Drain`, lines 63-111
  - `Scope` admission and registration, 146-165
  - `signal`, `startAbort` and `cancel`, 232-274
  - `close` and `drain`, 276-347
  - `map`, `mapWithAbortStarter` and `guarded`, 350-367
- [x] **Request dispatch:** Read all of `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`.
  - The dynamic dispatch in `withRequest` (`CancellableRequests.scala` 54-56) does the same as the removed pattern match. A `Scope` registers the request and then checks; the base owner only calls `CancellableRequests.check()`.
  - `parent = owner.boundedScope` (132) is declared before `drainBudget` (133), so initialization order is safe.
- [x] **Queued and admitted async work:** Traced `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala` 59-91. `Future(...)(workerContext)` calls `runWorker`, which calls `Scope.withAsyncAdmission`; that checks `checkCancelled` under the lock (`CancellableRequests.scala` 148-151). In `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` 247-274, the two prefetched workers are rejected once close has returned, and `sendRequestWithContext` is never called.
- [x] **Nested cancellation and drain:** Traced the inherited `drainBudget` (133), the shared `remaining` window (300-303), the nested abort wait that retries through interrupts (312-323) and the root abort wait that interrupts (324-330).
  - Checked against `VerifyClients.scala` 217-245, 580-601, 603-613 and 615-646.
  - The 1.5 s and 250 ms tests only work because the nested `map` inherits the root budget.
- [x] **Caller diagnostics:** Checked each message against the assertions in the changed tests.
  - `Scope.cancellationMessage` (141-142) delegates to a cancelled owner and otherwise reports "scope is closed". The base messages are at `RequestCancellation.scala` 37-39.
  - The `signal` warnings now name the step (232-236).
  - The worker-pool stall message reports the budget in milliseconds (333-338).
  - The async stall message reports a count (339-346).
- [x] **Downstream CU deadline and transport cause:** Read `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala` (`DeadlineControl` 116-149, `checkInterrupted` 256-264, `exchangeBeforeDeadline` 349-404) and the 50 ms `CancellationPollMs`. Traced the new tests in `ContentUnderstandingThrottlingSuite.scala` (88-139):
  - The interceptor throws before any network I/O, so `server.requests.isEmpty` holds.
  - A DNS failure on a completed task gives a `CancellationException` caused by the `UnknownHostException`.
  - An IO failure while the thread is interrupted gives an `InterruptedException` caused by the `IOException`.
  - The watch claims and aborts once; the 2 s deadline runs without aborting or calling `releaseConnection`.
  - `ContentUnderstandingSubmissionSuite.scala` 106-107 now uses `getOrElse(fail(...))`, which gives a clearer failure message.
- [x] **No replay:** `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` 23-38 stops in `retryPause` at `CancellableRequests.check()` before a second send, so `calls == 1`.
- [x] **Documentation:** The scaladoc at `HTTPClients.scala` 84-94 ("one shared five-second budget") matches `DrainNanos` (`CancellableRequests.scala` 23-24) and `docs/Explore Algorithms/OpenAI/Unified AI prompting.md` 649-662. Grep found:
  - no callers of the un-deprecated `AsyncClient.currentTaskContext` or `isTaskCancelled`;
  - no message that still uses `DrainSeconds`;
  - no Python test that asserts a changed message.
- [x] **Style limits:** Removing the blank line keeps `ContentUnderstandingSubmissionSuite.scala` at exactly 800 lines, which is the `maxFileLength` in `scalastyle-test-config.xml`. The other changed test files are under the limit. Not reported.
- [x] **Spark behavior:** Checked the Spark version in `build.sbt` (3.5.0), which Issue 1's reasoning about executor fatal errors and killed tasks depends on.
- [ ] **Tests not run:** This lens is read-only, so I ran nothing. I relied on the supplied validation evidence (215 Scala tests, six PySpark job-group combinations and the admission-bypass negative control) without reproducing it.

## Issues

### Issue 1: A raw `OutOfMemoryError` from cleanup now discards the failure that triggered `guarded` cleanup
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 71-75, 91-94, 250-258, 361-367
- **Description**: The diff no longer wraps abort-thread startup failure in `IllegalStateException`. `startAbort` (250-258) stores the raw `OutOfMemoryError` in `signalFailures`. `Drain.priority` (71-75) ranks it above every `Exception`, and `Drain.finish` (91-94) throws it from `Scope.close()`.

  `guarded` (361-367) wraps both `hasNext` and `next`, but still catches only `case cleanup: Exception`. Suppose the action fails first, with any of:
  - `TimeoutException("HTTP concurrent request timed out")` from `await`, while the timed-out request is still registered, so `startAbort` runs;
  - `TaskKilledException` or `CancellationException` from `checkTask`, after the monitor's `cancel()` recorded the OOM;
  - a worker failure unwrapped from `ExecutionException`.

  If cleanup then throws the raw OOM, it escapes before `throw error` runs. The triggering exception is neither rethrown nor attached as suppressed. Before the diff, the wrapped ISE was caught here and suppressed into the trigger. This also conflicts with `Drain.record` (77-87), where a higher-priority error keeps the original as suppressed.
- **Risk**: The new handling exists only for native-thread exhaustion, and that is exactly when the caller loses the kill reason, timeout or service error that started cleanup. The only clue left is the generic "Could not start abort thread for N HTTP requests" warning.

  In a Spark task, a raw OOM takes the executor's fatal path: the task is reported FAILED and the executor exits. The exit stack trace is then the only record, and it does not mention the trigger. Letting the OOM propagate is reasonable; losing the trigger is the gap. Normal paths are unaffected.
- **Suggested Fix**:
  - In `guarded`, keep the `Exception` branch and add a fatal branch that keeps the fatal error primary but attaches the trigger, e.g. `case fatal: Throwable => suppressDistinct(fatal, error); throw fatal`.
  - Add a variant of `VerifyClients.scala` 217-245 where a failing `next()` starts cleanup, for example a short `timeout` while a request is still registered.
  - Assert that the thrown error is `eq exhaustion` and that its suppressed list contains the original `TimeoutException`.

### Issue 2: The async drain error can report "0 outstanding" while saying workers did not stop
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 339-346 (with 152-155)
- **Description**: The decision and the reported count come from two separate reads:
  - Line 341 checks `asyncStopped.getCount` without the scope lock.
  - Line 342 then reads `synchronized { activeAsync }`.

  Admitted handlers decrement `activeAsync` and count down the latch under that same lock (`withAsyncAdmission`, 152-155). If the last handler finishes between the two reads, close throws "Asynchronous HTTP request workers did not stop (0 outstanding); quiescence is not confirmed". That is most likely right after `asyncStopped.await` times out on a slow handler.
- **Risk**: The new message contradicts itself in exactly the borderline case it is meant to explain, which can mislead whoever is triaging. The race on `getCount` predates this diff; the new count is what makes it visible and contradictory.
- **Suggested Fix**: Base both the decision and the message on one locked read: `val outstanding = synchronized { activeAsync }; if (outstanding > 0) throw new IllegalStateException(...)`.

  This is equivalent to checking the latch. After `cancel()` sets `closed`, `checkCancelled()` refuses new admissions under the same lock, and the latch is counted down exactly when `activeAsync` reaches zero. So `outstanding > 0` matches a non-zero latch at that moment, and the message can never say zero.

### Issue 3: Drain-budget names omit units, and the nested-scope override is implicit
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala (also `RequestCancellation.scala` and `Clients.scala` in the same package)
- **Line(s)**: CancellableRequests.scala 63, 113-114, 133, 139, 300-303, 355-358; RequestCancellation.scala 19-22; Clients.scala 76, 91
- **Description**:
  - One nanosecond value has three names, none of which states its unit: `drainNanos` (356), `budget` (the `Scope` constructor at 113-114 and `Drain(val budget)` at 63) and `drainBudget` (133). The nearby constants do state their unit (`DrainNanos`, `PollNanos`).
  - `drainBudget = parent.fold(budget)(_.drainBudget)` silently ignores the `drainNanos` passed to a nested `mapWithAbortStarter`. This is undocumented, although `VerifyClients.scala` 580-601 and 615-646 depend on it.
  - Every scope a `Drain` visits inherits the root budget, so `cleanup.budget` always equals `drainBudget` in `remaining` (300-303). The two-term `min` implies a difference that cannot occur.
  - `attachedChildren: Int` (139) sounds like a collection and is used only by `VerifyClients.scala` 603-613.
  - The base `RequestCancellation.withRegisteredRequest` (19-22) does not register anything.
  - The new `workerContext` seam (`Clients.scala` 76, used at 91) does not explain why workers run on the global context instead of the constructor's implicit `ec`, or that tests override it to hold queued workers.
- **Risk**: This only affects maintainability; behavior is correct today. A future caller could pass a nested budget and expect it to take effect, or pass milliseconds where nanoseconds are expected. Someone could also "simplify" `remaining` or `workerContext` without knowing the assumptions this fix relies on.
- **Suggested Fix**:
  - Use `drainBudgetNanos` everywhere: the parameter, the constructor, the member and `Drain`.
  - State on `mapWithAbortStarter` (or `Scope`) that only a root scope's budget applies and nested scopes inherit it.
  - Either compute `remaining` from the one budget and the earlier start time and drop `Drain.budget`, or add a comment explaining why both are kept.
  - Rename `attachedChildren` to `attachedChildCount` and mark it as a test hook.
  - Add a one-line comment on the base `withRegisteredRequest` (an owner without a bounded scope can only check, not abort) and on `workerContext`.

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

### Issue 3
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
