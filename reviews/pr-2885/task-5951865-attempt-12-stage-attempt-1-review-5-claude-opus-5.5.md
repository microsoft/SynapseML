---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 12
stage_attempt: 1
round: 5
timestamp: "2026-12-07T19:02:08Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "92ba7cdbbdcbbb3753f0848b49a7e6921f956b05075702f06f91d46bf73d5bc7"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-12-stage-attempt-1-review-5-claude-opus-5.5.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the changed production files in full:
  - `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`: `Drain` at 63–111, `Scope` at 113–348, `map`/`mapWithAbortStarter`/`guarded` from 350.
  - `RequestCancellation.scala`: `boundedScope`, the base `withRegisteredRequest`, `cancellationMessage` and `watch`.
  - `Clients.scala`: `runWorker` at 59–68, `workerContext` at 76, dispatch at 91.
  - The close documentation in `HTTPClients.scala` at 84–87.
- [x] Checked each new or changed test in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` for determinism and for whether it would fail if the behaviour changed:
  - Abort-thread start OOM (217–245).
  - Queued prefetch admission (247–274). An admission bypass would set `calls`; waiting on work that was never admitted would time out.
  - Async handler still running at close (365–392).
  - Shared child budget (468–502). Draining children one after another would exceed 3.5 s.
  - No renewal of the parent's deadline (580–601). A renewed wait would exceed 1 s.
  - Child detach (603–613) and nested abort interruption (615–645).
- [x] `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` 23–38: `bounded(0, 0)` outside a scope goes through the base `RequestCancellation.withRegisteredRequest`. The `retryPause` check stops after one call; without that check there would be three calls.
- [x] Content Understanding code downstream of the change:
  - `ContentUnderstandingProtocol.scala`: `checkInterrupted` (257–264); `exchange` (322–347), which makes a single attempt when `retryThrottledRequests` is false; the transport catches in `exchangeBeforeDeadline` (381–400); `DeadlineControl` claim and release.
  - Checked these against `ContentUnderstandingThrottlingSuite.scala` (88–117, 119–139) and `ContentUnderstandingSubmissionSuite.scala` (78–112).
  - In the submission test, `finished` is completed inside the admitted async handler, before `withAsyncAdmission` decrements in its `finally`. The new `getOrElse(fail(...))` check is therefore deterministic.
- [x] Searched callers and test coverage in the main and test source trees:
  - Only `Scope` overrides `boundedScope`.
  - `workerContext` is used only at `Clients.scala:91`.
  - Custom drain budgets are passed only by tests.
  - `OutOfMemoryError` appears in one test only, and that test expects no suppressed failure.
  - No Scala or Python test asserts `(N outstanding)`, `within N ms`, or a Scope message that comes from its owner.
- [x] Took into account the validation evidence supplied with the request: 215 Scala tests, PySpark job-group cancellation, and the admission-bypass negative control. I did not run any test, build or command; everything here comes from reading the code. I did not read prior or sibling review artifacts.
- [ ] Not raised as a finding: the core bounded retry path still cancels without the transport `IOException` as the cause (`HTTPClients.scala` `retryPause` at 129–145 and `boundedWithFabricAuth` at 644–647). Content Understanding attaches the cause through `checkInterrupted(Some(error))`. This code predates this change.

## Issues

### Issue 1: The original iterator failure is lost when close throws the abort-thread OOM
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 250–258, 361–367
- **Description**: `startAbort` used to wrap a failure to start the abort thread in an `IllegalStateException`. This change records the `OutOfMemoryError` itself, and `Drain.finish` rethrows it from `close()`. `guarded`, which wraps the iterator's `hasNext` and `next()`, still only catches `Exception` from `scope.close()`. So the OOM escapes the inner catch, `throw error` never runs, and the failure that triggered the close is not attached anywhere. That failure could be a `TaskKilledException` from `checkTask`, a timeout, or a worker failure. Before this change, the wrapper was added as a suppressed exception on that failure. The only OOM test (`VerifyClients.scala` 217–245) calls `close()` with no earlier failure, so this path is not tested.
- **Risk**: When native threads run out, an iterator that is cancelled or failing loses its root cause and kill reason, and Spark sees only a fatal OOM. This is the case where an abort thread is most likely needed, because other requests are still in flight. It also contradicts the drain's own rule that lower-priority failures stay attached as suppressed.
- **Suggested Fix**:
  - In `guarded`, catch `Throwable` from `scope.close()` and use the same ordering as `Drain.record`:
    - If the cleanup error is an `OutOfMemoryError`, call `cleanup.addSuppressed(error)` and rethrow the cleanup error.
    - Otherwise keep `suppressDistinct(error, cleanup)`.
  - Add a `VerifyClients` case using `mapWithAbortStarter(Iterator(1, 2), 2, 15.seconds, _ => throw oom)`:
    - Element 2 registers a request with `withRequest` and blocks in a way that can be interrupted.
    - Element 1 throws a marker exception once element 2 has signalled that its request is registered.
    - Assert that `next()` throws the chosen primary failure with the other one attached.

### Issue 2: The new rule that an OOM outranks ordinary failures is never exercised
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 71–87
- **Description**: `Drain.priority` and the general `priority(error) > priority(original)` promotion are new. Existing tests only cover the older rule that an ordinary failure replaces an `InterruptedException` (`VerifyBoundedRequests.scala` 251–254). The single OOM test records the OOM as the first and only failure and asserts there are no suppressed failures. No test records an ordinary failure before an OOM. Every test would therefore still pass if OOM were ranked the same as ordinary failures, or if the old `InterruptedException`-only check were restored.
- **Risk**: `close` could go back to throwing an ordinary `IllegalStateException` (for example a child's "workers did not stop") with the OOM only attached as suppressed, and no test would catch it.
- **Suggested Fix**: Add a deterministic case where an ordinary failure is recorded before the OOM in the same drain:
  - Create a test owner whose `watch` returns a `ScheduledFuture` stub whose `cancel` throws.
  - Run `mapWithAbortStarter(..., _ => throw oom)` under `RequestCancellation.withOwner` of that owner. `cancel()` records the watch failure before `startAbort` runs.
  - Assert that `close()` throws the same `oom` instance and that its `getSuppressed` contains the watch failure.

  A version that uses two sibling children depends on `ConcurrentHashMap` iteration order, so it would only catch the regression some of the time.

### Issue 3: The inherited drain budget for nested scopes, and the limit it reports, are not pinned
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 133, 334–338
- **Description**: `drainBudget = parent.fold(budget)(_.drainBudget)` and the "within N ms" message are new. When a parent drains a child, the parent's `cleanup.budget` already caps the wait, so the inherited budget only matters when a child closes itself. The one test that closes a child directly (`VerifyClients.scala` 593) does not time the call and only checks `contains("workers did not stop")`. Changing the code to `drainBudget = budget` still passes:
  - The child close takes the default 5 s instead of 1.5 s.
  - The outer close still finishes in under 1 s, because the child's recorded drain start is already 5 s old.
- **Risk**: Production code always passes the default `DrainNanos`, so these tests are the only guard on the documented shared budget for nested scopes that close themselves. A change that lets them wait out their own full budget, or that reports the wrong limit, would not be caught.
- **Suggested Fix**: In "a child that fails to stop stays attached without renewing its parent's drain deadline", time `child.close()` (for example, assert it takes under 3 s with the 1.5 s root budget). Also assert that the message contains `within 1500 ms`.

### Issue 4: The new cancellation message taken from the owner, and the outstanding count, are not asserted
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 141–142, 340–346
- **Description**:
  - `Scope.cancellationMessage` is new, and only its closed-scope branch is asserted (`VerifyClients.scala` 271).
  - The other branch, which uses the cancelled Spark owner's completion message or kill reason, is never asserted through a Scope. Current kill-reason checks go through `checkTask` (`TaskKilledException.reason`) or through owners that are not Scopes (`VerifyClients.scala` 327 and 331; `VerifyCancellableRequests.scala` 34).
  - If the method always returned "The bounded HTTP request scope is closed.", every test would still pass.
  - The `($outstanding outstanding)` count is not checked either: the async test at `VerifyClients.scala` 386 only matches the start of the message.
- **Risk**: Some code sees a Scope as `RequestCancellation.current`, including admitted async handlers and Content Understanding's `checkInterrupted(Some(cause))`. Its cancellations could fall back to a generic closed-scope message that hides the real Spark completion or kill reason, and no test would catch it. A wrong outstanding count would also go unnoticed.
- **Suggested Fix**:
  - Capture a root Scope created under a `ControlledContext`. Call `complete()` in one case and `interrupt()` in another.
  - Assert that `intercept[CancellationException](scope.withAsyncAdmission(()))` gives "The owning Spark task has completed." or "Synthetic task cancellation" respectively, not the closed-scope text.
  - In the async test at `VerifyClients.scala` 386, also assert `contains("(1 outstanding)")`.

### Issue 5: `server.requests.isEmpty` in the new transport-cause test cannot fail
- **Severity**: Low
- **File**: cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottlingSuite.scala
- **Line(s)**: 93–98, 115
- **Description**: In both scenarios the interceptor throws before the request is sent, every time it is called. `exchange` sends only through the client it is given, and makes one attempt because `retryThrottledRequests` defaults to false. So the final `assert(server.requests.isEmpty)` holds whatever `exchange` does after the transport failure. The cause-identity check at line 110 is the only assertion in this test that can fail.
- **Risk**: The test reads as if it covers "not sent" and "not replayed" for the cancelled transport path, which the review plan lists as an affected behaviour. A change that made another attempt after the cancelled failure would not be caught by this assertion.
- **Suggested Fix**: Count how many times the interceptor is called and assert exactly one call per scenario, or remove the assertion. If no-replay needs full coverage, add a test at the submission level where a DNS failure during task completion is not retried.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 4
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

### Issue 5
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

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
