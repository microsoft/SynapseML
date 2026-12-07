---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 13
stage_attempt: 1
round: 3
timestamp: "2026-12-07T19:28:18Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "a7b6e8cecc7a9baf4ccbf452a3a9f8ff6731f083ffa1a30a579617fa407a4963"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-13-stage-attempt-1-review-3-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **OOM preservation:** In `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`, `guarded` (lines 362-371) now handles an `OutOfMemoryError` thrown by `scope.close()`. It attaches the iterator exception as suppressed and rethrows the error. An ordinary `Exception` during cleanup still leaves the original exception as the primary one. `next()` wraps `hasNext`, but its outer `guarded` catches only `Exception`, so it does not handle the OOM a second time. `cleanupAttempted` makes later `close()` calls no-ops.
- [x] **Exception priority:** `Drain.priority` and `Drain.record` (about lines 57-103) are unchanged. They rank an OOM first, ordinary failures second and interrupts last. This matches the new `guarded` order. `Drain.finish()` restores the thread's interrupt flag before rethrowing, so the OOM path still keeps interrupt status.
- [x] **New OOM test:** I traced `fatal abort startup failure preserves both iterator and earlier cleanup errors` in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` (lines 248-284). Worker 1 waits on the `registered` latch, so a request is always registered when `cancel()` runs and the failing abort starter is always used. `watchFailure` is recorded before the OOM, so the OOM becomes primary and keeps `watchFailure` as suppressed. `guarded` then adds `iteratorFailure`. `shutdownNow` interrupts worker 2, so the test is deterministic and does not leak a thread.
- [x] **Shared drain budget:** Every nested scope inherits the root's `drainBudgetNanos` (lines 126-127). The removed `Drain.budget` therefore always equalled the scope budget. The new expression `budget - max(now - started, now - cleanup.started)` (lines 293-296) gives the same result as the old `min(...)` form. The wait is still limited by whichever started first: this scope's first drain or the current cleanup. `FiniteDuration` is range-checked, so `toNanos` cannot overflow. In the test at `VerifyClients.scala` lines 638-659, a child closes first and the outer scope closes afterwards. The outer close does not give the child a new full deadline.
- [x] **Async outstanding count:** Lines 335-341 now read `activeAsync` once while holding the same lock used to admit async work. `cancel()` marks the scope cancelled under that lock before counting down the latch, so no new async work can be admitted after close. After close, `outstanding == 0` therefore means the same thing as the latch reaching zero. This removes the race that could report "0 outstanding", while a handler that is still running is still reported. `VerifyClients.scala` line 424 asserts "(1 outstanding)".
- [x] **Encapsulation:**
  - `Scope` and its `cancelled` flag are now private, and `boundedScope` has been removed from `RequestCancellation.scala`.
  - Finding the parent with a type check behaves the same as the old `boundedScope` call, because `Scope` was the only class that overrode it.
  - `RequestCancellation` no longer refers to `CancellableRequests`, so the two objects no longer depend on each other during initialization.
  - I searched the `core`, `cognitive`, `deep-learning`, `lightgbm`, `vw` and `opencv` source trees. `boundedScope`, `attachedChildren` and `drainNanos` no longer appear, and `mapWithAbortStarter` appears only in `CancellableRequests.scala` and `VerifyClients.scala`.
- [x] **Request registration check:** In `RequestCancellation.scala`, `withRegisteredRequest` (lines 18-22) is called only from `CancellableRequests.withRequest`, through `RequestCancellation.current`. Calling the instance's `checkCancelled()` therefore checks the same owner as the old object-level check. The interrupt check still runs first, and the cancellation messages are unchanged.
- [x] **Downstream callers:**
  - `HTTPTransformer.transformCancellable` → `sendCancellableRequestsWithContext` → `CancellableRequests.map` still uses the 5-second default budget.
  - `HandlingUtils.boundedWithFabricAuth` and the default handler in `AIPrompt` behave the same.
  - In Content Understanding, `ContentUnderstandingProtocol` only uses `watch` and `checkCancelled`, so it is unaffected.
  - The updated documentation in `HTTPClients.scala` and the comment in `Clients.scala` match the code.
- [x] **Content Understanding test:** In `cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottlingSuite.scala`, the named arguments in the transport-failure test match the `Settings` parameter order. Throttled-request retries stay off, so `ContentUnderstandingThrottling.retry` makes a single attempt. With `disableAutomaticRetries()`, the client does not retry either. `attempts == 1` is therefore a valid check that the request was sent once, alongside the existing cause assertions.
- [x] **Task-reason test:** In `VerifyClients.scala` (lines 618-636), the completed-task and interrupted-task cases both get their message from the owner's message. `task.complete()` closes the scope immediately through the completion listener. In the interrupted case, the test still passes if the background watcher cancels the scope at the same time.
- [x] **Pre-existing behaviour left out of scope:**
  - A parent's `guarded` does not close the scope when a worker throws an `Error`.
  - A heap OOM from `new Thread` happens outside the `try` in `startAbort`.
  - JVM-preallocated OOM objects cannot record suppressed exceptions.
  - The plan names the existing loss of the transport cause in the bounded retry path as pre-existing.

  None of these was introduced by this patch.
- [ ] **Not run by this reviewer:** This was a read-only review, so I ran no commands. I relied on the supplied validation evidence: 130 tests passing with no skips, and a check showing that removing the fix makes the new test fail.

## Driver Decision

{
  "tier": "Medium",
  "source": "Existing independent six-lens gate; human explicitly requested a fix and review loop until clean.",
  "changeSize": "Six files, narrowly scoped to attempt 12 cancellation-cleanup fixes and their regression tests.",
  "cyclomaticComplexity": "Concurrent cleanup failure priority, cancellation state, inherited deadlines and asynchronous worker accounting.",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": ["claude-opus-5.5"],
  "reasoning": "low,medium,high,xhigh,max; highest selected; exact live catalog supports max.",
  "rationale": "Retain the previously approved complementary Anthropic reviewer after Carbon failed to produce verdicts. Anthropic identifies Opus as its frontier coding family; Opus 5.5 is available in the live catalog.",
  "modelAccess": "Established enterprise-managed Microsoft GitHub Copilot CLI route, read-only reviewer, no yolo, no vendor API or additional repository.",
  "overrideSource": "User requested review-code and a fix-delta plus downstream impact scope, not unrelated pre-existing issues.",
  "gate": "Attempt 13, stage attempt 1: six independent lenses on one frozen fix-only diff. All required verdicts must be clean before commit/push.",
  "validation": "Root Scala main/test style and compile pass. 130 tests passed with no skips: 33 core VerifyClients, 51 CU submission/throttling, two no-replay, 41 bounded HTTP/retry, two AI Spark cancellation and one AI Spark preflight. Negative control removing fatal-error preservation fails the new test by losing the iterator exception. Prior candidate passed 215 distinct Scala cases and six PySpark cancellation combinations.",
  "sourceDiffSha256": "51EECDE46611ED26D07B207D7C8A7E507658111B12B034893BD9C9FAFDA34279",
  "priorCandidateSha256": "4E242C68DD48E613974F90D1378C796431EDB876BE4C363D6A0E9E561B99002C",
  "baseCommit": "5979e735373fe0dec6b4a7e0b2e01a897f2645e9"
}
