---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 12
stage_attempt: 1
round: 2
timestamp: "2026-12-07T18:59:38Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "7c0c246f22a5bf2a95d4250b64be547853b318e8b30aea54f02bb1fe62bccefb"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-12-stage-attempt-1-review-2-claude-opus-5.5.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Main file read in full.** I read all of `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` alongside the supplied hunks:
  - `Drain` priority, record, finish and `retryThroughInterrupts` (63-111)
  - `Scope` construction, parent lookup and budget inheritance (113-139)
  - template hooks (141-165)
  - `signal`, `startAbort`, `cancel`, `close` and `drain` (232-348)
  - `map`, `mapWithAbortStarter` and `guarded` (350-367)
- [x] **`withRequest` refactor is equivalent.** `CancellableRequests.scala` 54-56 now dispatches to one of two hooks:
  - the base hook in `RequestCancellation.scala` 19-22 runs `check()` and then the action;
  - the `Scope` override in `CancellableRequests.scala` 158-165 registers the request, runs `check()` and the action, then unregisters it.

  Together they match the removed `case scope: Scope` / `case _` match.
- [x] **Queued and admitted work.** Workers are dispatched in `Clients.scala` 76 and 91 and run through `runWorker` and `withAsyncAdmission` (59-68).
  - `CancellableRequests.scala` 146-156 admits a worker under the same lock that `cancel()` uses (261-274).
  - `VerifyClients.scala` 247-274 runs prefetched queued runnables after `close()`. It expects the "scope is closed" message from `cancellationMessage` (141-142) and no send.
- [x] **Nested cancellation and drain.**
  - Code paths traced:
    - root-budget inheritance (133)
    - the shared `remaining` calculation (300-303)
    - nested abort waits that retry through interrupts (312-323)
    - pool and async waits with the new diagnostics (333-346)
  - Grep shows `mapWithAbortStarter` and `drainNanos` are reached only through `map` (353) and tests (`VerifyClients.scala` 223, 379, 473, 583, 626).
  - `attachedChildren` is used only by `VerifyClients.scala` 610-611.
- [x] **Failure priority and OOM path.** The new path runs as follows:
  1. `startAbort` (250-258) records the raw error in `signalFailures`.
  2. `drain` (299) records it into the `Drain`.
  3. `Drain.priority` (71-75) ranks it highest.
  4. `finish` (91-94) rethrows it.

  `guarded` (361-367) catches only `Exception`, and `VerifyClients.scala` 217-245 covers only the explicit `outer.close()` path.
- [x] **Cancellation watch.** I checked `RequestCancellation.scala` 44-61 against `VerifyClients.scala` 295-315. During the inline run, the reentrant `synchronized` block sees `handle == None` and does not claim the callback; the next tick claims it exactly once.
- [x] **Downstream CU paths.**
  - Traced `ContentUnderstandingThrottlingSuite.scala` 88-117 to `ContentUnderstandingProtocol.scala` 257-264, 381-383 and 388-390. The cause is attached through `checkCancelled(cause)` / `initCause`, and no request reaches the stub.
  - The deadline vs. task-completion test (119-139) checks for exactly one `abort` and no `releaseConnection`.
  - `ContentUnderstandingSubmissionSuite.scala` 106-108 now uses `getOrElse(fail(...))` and asserts a single `POST`.
- [x] **Core no-replay and transport path.** I traced `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` 23-38 through `HTTPClients.scala` 466-469, then `keepTrying` (147-160), then `retryPause` (129-145, with `check()` at 136). The result is one send and a `CancellationException` with no cause. `HandlingUtils.bounded` is consumed by `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPrompt.scala` 136.
- [x] **Compatibility forwarders.** `Clients.scala` 50-57 have no callers in `core/src` or `cognitive/src` (grep). Keeping the JVM signatures and dropping `@deprecated(..., since = "")` is consistent with AGENTS.md, so I did not flag it.
- [x] **Considered and not flagged:**
  - `workerContext` defaults to `ExecutionContext.global`, and the constructor `ec` is not used for dispatch. I treated this as pre-existing.
  - Timing margins in the 250 ms, 1.5 s and 2 s budget tests.
  - A heap OOM from `new Thread` outside the `startAbort` try, which is pre-existing.
  - Positive changes: `signal(step)` step names, the `retryThroughInterrupts` rename (removes ambiguity with `Scope.await` at 212), and the `cancellationMessage` override.
- [ ] **Builds and tests were not executed** because this is a read-only review. I inspected the supplied validation summary (215 Scala tests including real Spark cancellation, the PySpark job-group matrix, style and compile, and the admission-bypass negative control) but did not reproduce it.

## Issues

### Issue 1: An abort-start `OutOfMemoryError` escapes the iterator's `guarded` boundary and drops the original failure
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 71-75, 91-94, 250-258, 299, 361-367 (also `HTTPClients.scala` 84-87; `VerifyClients.scala` 217-245)
- **Description**: This delta stops wrapping native-thread exhaustion:
  - `startAbort` now records the raw `OutOfMemoryError` in `signalFailures` (250-258).
  - `drain` replays it into the `Drain` (299), and `Drain.priority` ranks it above every other failure (71-75).
  - `finish` rethrows it from `close()` (91-94).

  The iterator boundary was not updated to match. `guarded` (361-367) catches only `Exception` from `scope.close()`. Suppose `next()` or `hasNext` fails while requests are registered in this scope or a descendant, for example with the `TimeoutException` from `await`, a `CancellationException`, or a `TaskKilledException` from `checkTask`. If the abort thread then cannot start, the OOM leaves the catch block, `throw error` never runs, and the original failure is neither rethrown nor attached as suppressed.

  In the previous candidate, this was an `IllegalStateException` with the OOM as its cause, and `guarded` attached it to the original error. The new behavior also contradicts the delta's own priority model: `Drain.record` attaches the lower-priority error to the winner as suppressed.

  The close contract (`HTTPClients.scala` 84-87) does not say that `close()` can throw a JVM `Error`. The new test (`VerifyClients.scala` 217-245) exercises only the explicit `outer.close()` path, not `guarded`.
- **Risk**:
  - Callers lose the root cause: a request timeout, task kill or cancellation is reported only as "unable to create native thread".
  - The error type also changes. On an executor, a fatal error escaping task code reaches Spark's uncaught-exception handling, which can terminate the executor JVM; the previous candidate failed only the task. The task-completion-listener path is unaffected because Spark collects listener `Throwable`s.
  - Because the behavior is undocumented, `HTTPTransformer` and the CU stages cannot rely on it.
- **Suggested Fix**:
  - Apply the same priority policy at the boundary. In `guarded`, keep the `Exception` branch and add `case fatal: VirtualMachineError => suppressDistinct(fatal, error); throw fatal`.
  - Do not use `NonFatal` here. It treats `InterruptedException`, which `close()` can legitimately rethrow, as fatal, so the same loss would come back.
  - If failing only the task is the intended contract, keep the wrapped `IllegalStateException` at the iterator boundary instead.
  - Either way, state in the `HTTPClients.scala` close scaladoc whether `close()` can throw a JVM `Error`.
  - Add a regression test where a `next()` timeout or cancellation happens while a registered request makes `startThread` throw. Assert which error surfaces and that the other is suppressed.

### Issue 2: The drain-budget parameter uses raw nanoseconds, four names and silent inheritance
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 23-24, 63, 113-114, 133, 300-303, 336, 355-358 (also `HTTPClients.scala` 85)
- **Description**:
  - **Mixed units.** `mapWithAbortStarter` adds `drainNanos: Long = DrainNanos` (356) right next to `timeout: Duration` (355). Every other time value on this API (`map`, `AsyncClient`, `sendCancellableRequestsWithContext`) is a `Duration`.
  - **Four names for one concept:** `drainNanos` (356), the `Scope` constructor's `budget` (114), `Drain.budget` (63) and `Scope.drainBudget` (133).
  - **Silent inheritance.** A nested scope discards its own argument through `parent.fold(budget)(_.drainBudget)` (133). A caller that passes `drainNanos` inside another scope gets the root's budget, and nothing documents or `require`s this.
  - **Redundant field.** Every scope in a tree shares one budget, so `Drain.budget` always equals the `drainBudget` it is compared against. `remaining` (300-303) therefore reduces to `drainBudget - max(now - started, now - cleanup.started)`; the extra field and `min` add a second source of truth without changing behavior.
  - **Duplicated constant.** The close scaladoc (`HTTPClients.scala` 85) still says "five-second", restating `DrainSeconds`, while the new failure message (336) derives its value from the budget.
  - **Test-only parameter.** Production code reaches it only through `map` with the default (353).
- **Risk**: Passing milliseconds or seconds as nanoseconds still compiles. Readers have to work out the inheritance rule themselves. The documentation drifts if the budget changes in one place only.
- **Suggested Fix**:
  - Take `drainTimeout: FiniteDuration` and convert it once.
  - Use one name throughout, for example `drainBudget`.
  - Document that nested scopes inherit the root budget, or make it explicit (for example, reject a non-default budget when a parent exists).
  - Remove `Drain.budget` and keep a single `remaining` formula.
  - In the scaladoc, refer to "the shared drain budget" instead of restating five seconds.

### Issue 3: The base `RequestCancellation` now depends on its bounded subclass, which forced `Scope` visibility to widen
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala
- **Line(s)**: 6, 17, 19-22 (also `CancellableRequests.scala` 54-56, 113-116, 133, 138-139; `VerifyClients.scala` 605-611)
- **Description**: To replace the local `case scope: Scope` match, the delta adds two hooks to the base class:
  - `boundedScope: Option[CancellableRequests.Scope]` (17), which asks for the concrete subclass type;
  - `withRegisteredRequest`, which calls `CancellableRequests.check()` (19-22).

  The base type now imports `HttpRequestBase` and names its own subclass, so `RequestCancellation` and `CancellableRequests` depend on each other.

  To make `Scope` nameable from the base file, the delta widened it from `private class Scope` to `class Scope private[CancellableRequests]` (113-114). As a result, any `io.http` code holding a `RequestCancellation` can now reach:
  - the existing `cancelled` flag (a mutable `AtomicBoolean`, 116);
  - `close`, `submit`, `await`, `checkTask` and `observeCancellation`;
  - the new `drainBudget` (133) and `attachedChildren` (139).

  `VerifyClients.scala` 605 already does this with `RequestCancellation.current.boundedScope.get`, and `attachedChildren` exists only for `VerifyClients.scala` 610-611.

  The two sibling hooks also check different things. The base `withAsyncAdmission` (25-28) checks `this`. The base `withRegisteredRequest` checks the ambient owner through the static `RequestCancellation.checkCancelled()`. They agree today only because `withRequest` (`CancellableRequests.scala` 54-56) always calls it on `RequestCancellation.current`.
- **Risk**: The abstraction leaks.
  - Internal code can now close or flag a scope from the wrong thread. For example, a pool worker that closes its own scope through `boundedScope` interrupts itself. It then waits in `pool.awaitTermination` for its own thread until the whole drain budget runs out, and reports a false "quiescence not confirmed" failure.
  - A future call to `withRegisteredRequest` on an owner other than `current` would check the wrong cancellation state.
- **Suggested Fix**:
  - Keep the template hook, which matches `withAsyncAdmission`.
  - Resolve the parent inside `CancellableRequests` with a private helper (`owner match { case s: Scope => Some(s); case _ => None }`) and restore `private class Scope`.
  - Have the base hook check `this` (a thread-interrupt check plus `checkCancelled()`), or document that it is valid only on `current`.
  - Make `drainBudget` private.
  - Replace `attachedChildren` with a behavioral assertion, or at least scope it `private[http]` and mark it test-only.

### Issue 4: Convention drift in new code
- **Severity**: Low
- **File**: cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottlingSuite.scala
- **Line(s)**: 99 (also `ContentUnderstandingSubmissionSuite.scala` 35-36; `CancellableRequests.scala` 356-357; `VerifyClients.scala` 249, 299-300)
- **Description**:
  - **(a) Positional booleans.** Line 99 passes `false, false` positionally to `ContentUnderstandingProtocol.Settings`. Every other `Settings` construction in this suite (for example 47-48 and 70-71) uses `sharedAnalyzer = false, sharedModels = false`. Adjacent same-typed booleans are easy to swap.
  - **(b) Unrelated whitespace change.** `ContentUnderstandingSubmissionSuite.scala` 35-36 removes the blank line between the class-level imports and the first test. The sibling suite keeps that separation (`ContentUnderstandingThrottlingSuite.scala` 22-27).
  - **(c) Misaligned continuation lines.** The reflowed `mapWithAbortStarter` signature in `CancellableRequests.scala` 356-357 is one column off:
    - `startThread` starts at column 34, but `input` on line 355 starts at column 33.
    - `(send` starts at column 33, but the opening `(` is at column 32.

    The previous signature, `map` (351-352) and the `Scope` constructor (113-114) are all aligned.
  - **(d) Inline fully qualified names.** `VerifyClients.scala` 249, 299 and 300 use `java.util.concurrent.LinkedBlockingQueue`, `java.util.concurrent.atomic.AtomicInteger` and `java.util.concurrent.ScheduledThreadPoolExecutor`. The file already has grouped `java.util.concurrent` and `java.util.concurrent.atomic` imports (12-14).
- **Risk**: Readability and unnecessary churn only. The positional booleans carry a small risk of swapping the two flags.
- **Suggested Fix**: Use named arguments on line 99, restore the blank line, align lines 356-357 under `input` and the first `(`, and add the classes to the existing import groups.

### Issue 5: Core bounded retry drops the transport cause on cancellation, unlike the CU path
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala
- **Line(s)**: 129-145 (136), 147-160, 466-469, 645-646 (also `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` 23-38)
- **Description**: This delta makes the transport cause part of the CU cancellation contract:
  - The new `ContentUnderstandingThrottlingSuite.scala` test (88-117) asserts `error.getCause eq cause` for both DNS-plus-cancellation and IO-plus-interrupt.
  - This is backed by `ContentUnderstandingProtocol.scala` 257-264, called as `checkInterrupted(Some(error))` at 381-383 and 388-390.

  The core bounded path, which the delta also tests (`VerifyCancellableRequests.scala` 23-38), behaves differently:
  - The IOException handler (466-469) calls `keepTrying`, which calls `retryPause` (129-145). Its `CancellableRequests.check()` (136) throws a `CancellationException` or `InterruptedException` with no cause.
  - `boundedWithFabricAuth` (645-646) also discards the `IOException` before calling `check()`.

  The core test asserts only the message. The two parallel bounded transports therefore now have different diagnostic contracts, each enforced by a test.
- **Risk**: When cancellation races a transport error, consumers of the core bounded handler, such as the `AIPrompt` default handler (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPrompt.scala` 136), lose the connection-failure root cause, while CU keeps it. This makes support triage harder and invites divergent fixes. The gap existed before this delta, but the delta's new tests lock in the difference.
- **Suggested Fix**:
  - Add a cause-aware `CancellableRequests.check(cause: Option[Throwable] = None)` that mirrors CU's `checkInterrupted(cause)`: call `RequestCancellation.checkCancelled(cause)` first, then run the interrupt check with `initCause`.
  - In bounded mode, call it with `Some(e)` in `keepTrying` before `retryPause`, and in the `boundedWithFabricAuth` IOException handler.
  - Extend `VerifyCancellableRequests.scala` 23-38 to assert that `getCause` is the IOException.
  - If the difference is intentional, document it in the bounded-policy scaladoc (`HTTPClients.scala` 623).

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

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 5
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
