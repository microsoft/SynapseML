---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 7
stage_attempt: 1
round: 5
timestamp: "2026-12-07T03:44:07Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "637226abb46407c0a3d72123948b82ab36f7b0a6149d3e9f8af3f0289b921e20"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-7-stage-attempt-1-review-5-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` (lines 1–75) in full and matched each path to a test:
  - The `watch` claim (lines 27–44) to `VerifyClients.scala` lines 200–217.
  - `withOwner` restore and the `current`/`isCancelled` precedence to `VerifyClients.scala` lines 219–232 and 291–313.
- [x] Matched the `CancellableRequests.scala` Scope paths to tests:
  - Admission (lines 137–147) to `VerifyClients.scala` lines 178–198, 263–289 and 464–474.
  - Registered-request abort (lines 149–156) to lines 234–261 and 336–363.
  - Inherited kill reason in `checkTask` (lines 176–185) to lines 315–334.
  - The shared deadline, nested-abort and non-quiescent child paths in `drain` (lines 277–329) to lines 365–398, 400–462, 476–496 and 498–528.
  - `Drain.record` precedence (an interrupt becomes a suppressed error) to `VerifyBoundedRequests.scala` lines 217–265.
- [x] Checked that the CU `DeadlineControl` tests detect real regressions:
  - `DeadlineControl` is at `ContentUnderstandingProtocol.scala` lines 116–148.
  - `ContentUnderstandingSubmissionSuite.scala` lines 37–55 assert `!hasExpired` after a cancellation abort. That assertion would fail against the old shared `fired` flag.
  - Lines 57–77 cover the claim between the deadline and `release`.
- [x] Checked the guard at `ContentUnderstandingProtocol.scala` line 364 against `ContentUnderstandingThrottlingSuite.scala` lines 32–56. The no-op `abort` plus completing the task inside `toHTTPCore` isolates the guard. Without the guard, the stub would record a POST.
- [x] Confirmed the source of the in-flight abort for a taskless scope:
  - A grep of the CU main sources shows CU never uses `CancellableRequests.withRequest`.
  - So in `ContentUnderstandingSubmissionSuite.scala` lines 79–111, the abort comes from the `DeadlineControl` watch on the propagated Scope owner. That test would fail against the base code.
- [x] Traced the CU Fabric resend at `ContentUnderstandingFabric.scala` lines 124–137, including `withAuthorization`'s `data.copy` at lines 99–101.
  - A grep of the CU and core `io` test trees found no CU test that builds a `FabricAuth` which cancels the owner.
  - The core analogues are `VerifyFabricRetryAfter.scala` line 232 and `VerifyBoundedRequests.scala` line 722.
- [x] Checked the retry, pause and caller paths:
  - Retry and pause: `ContentUnderstandingBudget.scala` lines 32–45 and the Retry-After loop in `ContentUnderstandingThrottling.retry`.
  - Async workers and the bounded scope: `Clients.scala` lines 50–93 and `AsyncUtils.bufferedAwait`, which is lazy at concurrency 1.
  - Production callers: `HTTPClients.scala` lines 85–90, 330–375 and 630–650; `HTTPTransformer.scala` lines 125–153; `AIPrompt.scala` lines 136 and 601.
- [x] Confirmed that the pre-existing `VerifyCancellableRequests` tests and `ContentUnderstandingConcurrencySuite.scala` lines 547–613 use only `schedule` and `release`, so the field rename doesn't affect them. The logging `taskDescription` remains covered by the existing CU suites.
- [x] Did not execute any tests. This is a read-only lens, so I relied on the supplied validation evidence (119 targeted tests plus negative controls) without reproducing it. The source-diff SHA was not recomputed.
- [x] Did not read `reviews\pr-2885`, any other reviewer's artifacts, session files or checkpoints. All searches were limited to `core` and `cognitive` source and test paths.

## Issues

### Issue 1: The CU Fabric 401 refresh replay has no cancellation test
- **Severity**: Low
- **File**: cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingFabric.scala; cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala; cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingThrottlingSuite.scala
- **Line(s)**: ContentUnderstandingFabric.scala 124–137 (resend at 132; `withAuthorization` at 99–101); ContentUnderstandingProtocol.scala 364; ContentUnderstandingThrottlingSuite.scala 32–56
- **Description**:
  - The new synchronous guard at line 364 is tested only for the first dispatch, without Fabric auth (ThrottlingSuite lines 32–56).
  - The one CU path that intentionally sends a POST twice is `ContentUnderstandingFabricAuth.exchange`. After a 401 with no operation handle, it calls `token(fabric.refresh(current))` and then `send(withAuthorization(data, refreshed))`.
  - A blocking token refresh is the most likely moment for a task kill or scope close to land between deciding to resend and resending. A `refresh` that returns normally after cancellation is exactly the case the guard exists for.
  - No CU test sets `Settings.fabricAuth` with a `refresh` that cancels the owner. The core tests (`VerifyFabricRetryAfter` line 232, `VerifyBoundedRequests` line 722) cover `HandlingUtils.sendWithRetryPolicy`, not the CU path.
  - The ThrottlingSuite isolation trick can't be reused as-is: `withAuthorization` rebuilds the request with the case-class `data.copy`, which drops an anonymous `toHTTPCore` override.
- **Risk**: A later refactor of the Fabric resend, such as sending through another path or adding a pre-send step outside `exchangeBeforeDeadline`, could send a billable POST after cancellation with no failing test. That breaks the no-replay invariant on the path most exposed to it.
- **Suggested Fix**: Add a test to the CU Fabric or Throttling suite:
  - Stub replies: 401 with no `Operation-Location`, then Accepted.
  - `Settings(..., fabricAuth = Some(FabricAuth(() => "MwcToken stale", _ => { task.complete(); "MwcToken fresh" })))`.
  - A request carrying `HTTPRequestData.FabricAuthMarkerHeader -> "true"` and an MwcToken `Authorization` header.
  - Call `ContentUnderstandingProtocol.exchange` inside `TaskContextTestSupport.withContext(task)`.
  - Assert a `CancellationException`, exactly one refresh, and `server.requests.map(_.method) == Seq("POST")`.
  - Without line 364, the local stub would record the second POST well before the watch's first tick at 50 ms.

### Issue 2: The test's "without replay" assertion cannot fail, and cancellation of a taskless bounded scope during the CU Retry-After pause is untested
- **Severity**: Low
- **File**: cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingSubmissionSuite.scala; cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingThrottlingSuite.scala
- **Line(s)**: ContentUnderstandingSubmissionSuite.scala 79–111 (assertion at 108); ContentUnderstandingThrottlingSuite.scala 58–77; ContentUnderstandingBudget.scala 32–45; ContentUnderstandingProtocol.scala 331
- **Description**:
  - SubmissionSuite lines 79–111 cannot detect a replay:
    - It runs submit mode with `retryThrottledRequests` at its default (false) and `maxPollAttempts = 1`.
    - The POST has already reached the stub, so the transport failure counts as "sent".
    - No CU path can send a second POST in this setup, so `Seq("POST")` holds whether or not cancellation works. The real checks are the `CancellationException` and the requirement that close waits for the handler.
  - The only no-replay test with a retry path is ThrottlingSuite lines 58–77, and it relies on the Spark task (TaskContext). Judging by the removed lines, the base `checkInterrupted` already threw once the TaskContext had ended, so that test guards existing behaviour.
  - What this PR adds has no test. When a taskless bounded scope closes, its cancellation must now reach an `ExecutionContext.global` worker through `budget.pause` (lines 33 and 40) and the retry-attempt guard (line 331).
  - Those workers are not interrupted by `shutdownNow`, and no request is registered during a pause. Propagating the owner is therefore the only thing that stops the second POST.
- **Risk**: Suppose owner propagation into the pause or retry loop regresses, for example `pause` checks only the TaskContext. A closed scope's CU worker would then wake after Retry-After and send a second billable POST while `close()` is still inside its 5 s drain. The test titled "without replay" would still pass.
- **Suggested Fix**: Add a variant of the taskless-scope test:
  - Use `settings.copy(retryThrottledRequests = true)`.
  - Have the stub reply 429 with `Retry-After: 2` first, then Accepted.
  - Capture the async worker thread in the handler, then use `eventually` to wait until it is `TIMED_WAITING` with one recorded request.
  - Call `pending.close()`, then assert a `CancellationException` and `Seq("POST")`.
  - Alternatively, remove the "without replay" claim from the existing test's name.

### Issue 3: The defensive cancellation-signalling paths have no tests
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala
- **Line(s)**: CancellableRequests.scala 129, 223–227, 229–256, 284; RequestCancellation.scala 37–40
- **Description**:
  - `signal` records exceptions thrown while doing any of the following:
    - cancelling the watch;
    - calling `shutdownNow`;
    - starting the abort thread;
    - cancelling children.
  - `drain` replays those exceptions at line 284 through `Drain.attempt`, which marks the drain non-quiescent and makes `close()` throw.
  - No test makes any of these steps throw. The test trees contain no `RequestCancellation` subclass or `watch` override.
  - `Watch.run` also has an inline branch (lines 37–40) for a scheduler that runs the task during `scheduleWithFixedDelay`. In that case the claim is deferred to the next tick. A comment describes it, but only a real `ScheduledExecutorService` is tested (VerifyClients lines 200–217).
- **Risk**: Two kinds of regression would go unnoticed, letting `close()` report success while requests are still live or children still running:
  - removing the replay at line 284;
  - letting a failed `signal` step skip the request abort or the cancellation of children.

  This is unlikely with JDK executors, hence Low.
- **Suggested Fix**: Add a test in `VerifyClients`, which is in package `io.http` so `private[http]` members are reachable:
  - Create a test owner, `new RequestCancellation(None) { override def watch(...) = Some(throwingFuture) }`, whose `cancel` throws.
  - Run `RequestCancellation.withOwner(owner)(CancellableRequests.map(...))` with a registered request.
  - Assert that `close()` surfaces that error, that the request is still aborted, and that the worker stops.
  - Optionally, use an executor that runs the task inline to assert that `onCancel` does not run during registration and runs once on the next tick.
  - Alternatively, document these branches as intentionally untested defensive code.

### Issue 4: The drain-deadline tests rely on the fixed 5 s production budget and on a few seconds of wall-clock margin
- **Severity**: Low
- **File**: core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala; core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyBoundedRequests.scala
- **Line(s)**: VerifyClients.scala 263–289, 365–398 (bounds at 387–391), 476–496 (bound at 491), 498–528; VerifyBoundedRequests.scala 217–265; CancellableRequests.scala 24
- **Description**:
  - Five new or modified tests deliberately wait out the full `DrainSeconds = 5` budget. It is a private constant with no test hook, so together they add roughly 25 s of fixed waiting.
  - Their key assertions are wall-clock margins:
    - The shared-budget test passes only if close finishes in under 8 s (about 5 s expected, about 10 s if the children drained one after another).
    - The "without renewing" test requires the parent to close in under 3 s.
- **Risk**: The suites are slower, and the `< 8.seconds` and `Await.result(close, 8.seconds)` checks can fail spuriously on a loaded CI agent running Spark in the same JVM. The fixed absolute bounds also miss partial regressions, for example a child budget renewed by less than about 3 s.
- **Suggested Fix**:
  - Add an internal (`private[http]`) drain-budget parameter, for example on `CancellableRequests.map` and `Scope`, defaulting to 5 s.
  - Let these tests use a short budget such as 500 ms and derive their bounds from it. For example: shared-budget close under 1.5× the budget (draining one after another would take 2×), and a parent close that doesn't renew under 0.5× the budget.
  - Alternatively, inject a clock into `Drain` so the deadline arithmetic can be asserted deterministically.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending a fix-or-defer decision by the driving agent.
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending a fix-or-defer decision by the driving agent.
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending a fix-or-defer decision by the driving agent.
- **How verified**: Pending

### Issue 4
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending a fix-or-defer decision by the driving agent.
- **How verified**: Pending