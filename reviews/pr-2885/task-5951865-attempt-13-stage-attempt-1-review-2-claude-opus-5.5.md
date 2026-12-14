---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 13
stage_attempt: 1
round: 2
timestamp: "2026-12-07T19:26:25Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "299d9586d049e339f473989ab2f66e381d99b0ade9602dd7e4a18798f53e03d0"
---

I found no issues. All six fixes hold, and nothing in the patch introduces a regression. I only read the code. I didn't run any commands or tests, so test results come from the validation evidence you supplied.

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-13-stage-attempt-1-review-2-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Original failure kept when abort-thread startup throws OOM** (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`, `guarded`, about lines 361-370). I traced the path: the iterator throws an `Exception`, then `scope.close()` runs, then `Drain.finish` rethrows the `OutOfMemoryError` recorded by `startAbort` (about line 248).
  - Before this patch, the inner `try` only caught `Exception`, so the OOM escaped and the iterator error was lost.
  - Now the same OOM is rethrown with the iterator error attached as a suppressed exception.
  - `suppressDistinct` can't attempt self-suppression, because an `Error` and an `Exception` are never the same object.
  - Ordinary cleanup failures still stay suppressed under the original error.
- [x] **Exception priority is consistent.** `Drain.priority` and `record` (about lines 64-80) rank OOM above other failures, and `InterruptedException` lowest. `guarded` uses the same order.
  - When `next()` calls `hasNext()`, the outer `guarded` doesn't catch the inner OOM, so cleanup isn't repeated and the suppressed list isn't duplicated.
  - The interrupt flag is restored in `Drain.finish` before the OOM is rethrown.
  - OOM is special-cased in three places: `startAbort`, `Drain.priority` and `guarded`. All three use exactly `OutOfMemoryError`, so they agree today. This is not blocking.
- [x] **Shared drain budget and nested owners.** Children inherit the parent's budget (`drainBudgetNanos = parent.fold(drainTimeout.toNanos)(_.drainBudgetNanos)`, line 127).
  - The new `remaining` formula (lines 293-296) gives the same result as the old `min(...)` form. Every `Drain` in a scope tree previously carried the same inherited root budget, so removing `Drain.budget` changes no behavior.
  - When a parent drains a child that already closed itself, the child's original start time still applies, so its deadline isn't extended.
  - The child self-close test now checks the message `within 1500 ms` and a time under 3 s (`VerifyClients.scala`, about lines 637-660). This confirms inheritance, since the default is 5 s.
- [x] **Async timeout count** (`CancellableRequests.scala`, about lines 333-339). `activeAsync` is now read under the same lock used by `withAsyncAdmission` and `cancel`.
  - After `closed`, new admissions fail, so the count can only go down.
  - This removes a race between the latch check and the count read that could report a failure with "0 outstanding".
  - The test now asserts `(1 outstanding)`.
- [x] **Ownership encapsulation.** I searched the `core`, `cognitive`, `deep-learning`, `lightgbm`, `vw` and `opencv` source trees. Nothing still references `boundedScope`, `attachedChildren`, `drainBudget`, `drainNanos`, `.cancelled` or `CancellableRequests.Scope`.
  - `RequestCancellation.scala` no longer references `CancellableRequests`, so the dependency now runs one way.
  - `Scope` is the only `RequestCancellation` subclass in main code, so the new pattern-match parent detection behaves exactly like the removed `boundedScope` override.
  - The new `attachedChildCount(owner)` is `private[http]`, and only tests call it.
- [x] **`RequestCancellation.withRegisteredRequest`** (lines 18-22) now uses the instance `checkCancelled()`. This matches the old static `CancellableRequests.check()`, because its only caller is `CancellableRequests.withRequest`, which calls it on `RequestCancellation.current`. The moved `checkThread` throws the same `"HTTP request interrupted"` message.
- [x] **Downstream code is unaffected.**
  - `HTTPTransformer.scala:146` reaches `CancellableRequests.map` through `sendCancellableRequestsWithContext`, and `AIPrompt.scala:607` uses `transformCancellable`. Both still use the default 5 s budget for top-level scopes.
  - Content Understanding only uses `RequestCancellation.current.watch` and the static `checkCancelled`, which didn't change.
  - No cognitive Scala tests or Python tests match the changed message text.
- [x] **Content Understanding test.** `disableAutomaticRetries()` plus `checkInterrupted(Some(error))` in `ContentUnderstandingProtocol.exchangeBeforeDeadline` (about lines 380-392) make `attempts.get() == 1` deterministic. The new named arguments match `Settings` (lines 94-105) and the other tests in the same suite.
- [x] **New fatal-startup test** (`VerifyClients.scala`, about lines 248-284). The in-flight request list is copied before `pool.shutdownNow()`, so it's never empty and the injected thread starter always throws.
  - The watch failure is recorded first, then the OOM takes priority. Both the iterator error and the watch failure are checked as suppressed exceptions.
  - `pending.close()` in `finally` does nothing because cleanup was already attempted, so the synthetic OOM can't escape and abort the suite.
  - The new task completion / kill-reason test is deterministic, and it covers the `Scope.cancellationMessage` behavior that depends on the parent owner.
- [ ] Tests not executed by this reviewer because this lens is read-only.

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
