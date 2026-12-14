---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 13
stage_attempt: 1
round: 5
timestamp: "2026-12-07T19:25:50Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "7c79d90fdb96d0c2d301ef7b8140388327790ee2a54dbce2899cb42778ee1912"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-13-stage-attempt-1-review-5-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **The original failure is preserved when abort-thread startup throws an OOM.** I traced `guarded` in `mapWithAbortStarter` (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` L354-371) together with `startAbort`, `cancel` and the `Drain.record` priority order (OOM 2 > other 1 > interrupt 0, L57-101).
  - The new test (`core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` L248-283) is deterministic. Worker 1 throws only after the `registered` latch shows that worker 2's request is registered. That makes the abort path run, the stub `startThread` then throws the OOM, and `handle.cancel` adds `watchFailure` before the OOM is recorded.
  - Result: the OOM is the thrown error. `Drain` attaches `watchFailure` to it, and `guarded` attaches `iteratorFailure`.
  - Without the new `case fatal` branch, `scope.close()` lets the OOM escape and `iteratorFailure` is lost. That matches the supplied negative control.
  - A nested `next`→`hasNext` call cannot handle the error twice, because the outer handler only catches `Exception`.
  - The interrupt flag survives because `Drain.finish()` restores it before rethrowing.
- [x] **The exception priority is consistent.** In both `Drain` and `guarded`, an OOM takes precedence and the other failures are attached to it.
  - The existing direct-`close()` test (L218-246) still expects no attached errors, and nothing in this diff changes that path.
  - The same-instance test (L200-215) is unaffected, because `suppressDistinct` ignores identical exceptions.
- [x] **The shared drain budget behaves the same for nested scopes.**
  - The new `remaining` formula, `drainBudgetNanos - max(now-started, now-cleanup.started)` (L293-296), equals the previous `min(...)` form. Every scope inherits the root's budget through `parent.fold(...)` (L126-127), so the earliest start time always sets the deadline.
  - The updated test (VerifyClients L637-659) builds the child with the 5 s default from `map`. It checks the message `within 1500 ms` and that the child closes in under 3 s, which proves the child used the root's budget when closing itself. It also checks that the parent then closes in under 1 s.
- [x] **The async outstanding count is reported correctly.** `activeAsync` is now read once, under the scope's lock. Admission, decrement and `asyncStopped.countDown()` all use that same lock, and `cancel()` sets `closed`/`cancelled` before any check runs. So the reported count always matches the latch state, and no new admission can happen after close.
  - The test at L403-429 checks the exact message `(1 outstanding)`, with the handler still running on the global dispatcher while the pool worker exits.
  - The narrow window between the latch timeout and the count read cannot be tested deterministically without a production hook. The new code is race-free by construction.
- [x] **The ownership encapsulation is complete.** Searching core and cognitive main/test sources finds no remaining uses of `boundedScope`, `attachedChildren`, `drainNanos`, `CancellableRequests.Scope`, `.cancelled` or `DrainNanos`. `Scope` is the only subclass of `RequestCancellation`.
  - The test-only helper `attachedChildCount(owner)` (L348-351) is used only by the test at VerifyClients L662-672. That test still catches a regression: a non-`Scope` owner returns 0, so the first `== 1` check would fail.
- [x] **The `withRegisteredRequest` change keeps the same behavior.** In `RequestCancellation.scala` (L18-22) the method now checks the thread and the owner's own cancellation state. Its only caller is `CancellableRequests.withRequest`, which calls it on `RequestCancellation.current`, so the result and message match the old static check. `checkThread` moved without changing its message.
- [x] **Downstream code is unaffected.**
  - The Content Understanding (CU) production code uses only `RequestCancellation.current.watch` and `checkCancelled(cause)`, neither of which changed.
  - `HTTPTransformer.transformCancellable`, which `AIPrompt` uses, keeps the same 5 s default drain timeout.
  - The CU throttling test (`cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottlingSuite.scala` L88-121) now counts attempts per loop iteration with automatic retries disabled. It shows that neither the DNS nor the IO cancellation path retries.
- [x] **The new owner-message test checks real behavior.** I read `TaskContextTestSupport.ControlledContext`: `complete()` runs the completion listeners, and `interrupt()` sets the kill reason. With that, the new test (VerifyClients L618-635) fails if `Scope.cancellationMessage` replaces the owner's message, in both the completed and interrupted cases. Polling by the background monitor cannot change the message, so the test is not timing-dependent.
- [x] **The doc comments and test count are accurate.** The comments added in `HTTPClients.scala` and `Clients.scala` match the code. `VerifyClients` has 33 tests, which matches the supplied validation count. I read the code only and did not run any tests.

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
