---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 13
stage_attempt: 1
round: 4
timestamp: "2026-12-07T19:28:12Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "523c9d1313ad7e533773008a35277665e0511302882f9178aaa457f5f5702198"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-13-stage-attempt-1-review-4-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **OOM preservation in `guarded`:** I checked `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`, lines 361–370. `Exception` and `OutOfMemoryError` are separate types, so the catch order is safe. `suppressDistinct(fatal, error)` cannot add an error to itself. Before this patch, an OOM from `scope.close()` replaced the iterator error and lost it. Now the iterator error is attached to the OOM as a suppressed exception. When `next()` calls `hasNext`, both run `guarded`. If the inner one throws an OOM, the outer one does not catch it, so the error is not handled twice. If the original error was an `InterruptedException`, the interrupt flag is restored. `Drain`'s constructor clears the flag, and `Drain.finish()` sets it again before throwing.
- [x] **Exception priority:** OOM keeps its top rank in `Drain.priority` (lines 64–68, ranked above other exceptions and `InterruptedException`). `Drain.record` is the only place that stores a fatal error, and it only gets one from `startAbort` (lines 245–251). The new `guarded` branch covers that case exactly, giving the order OOM, then the iterator error, then cleanup errors. The OOM was already propagated before this patch, so the priority is unchanged; the patch only adds the suppressed iterator error.
- [x] **New OOM regression test:** I traced `VerifyClients.scala`, lines 248–284. Worker 1 waits until worker 2 has registered its request, so the test is deterministic. Inside `cancel()`, the failing watch is recorded first, then `startAbort` records the OOM. `Drain.record` gives the OOM priority and attaches the watch failure. `guarded` then attaches `iteratorFailure`. Both `contains` assertions hold. The `pending.close()` in `finally` does nothing because cleanup was already attempted. The pool stops because `shutdownNow` interrupts `release.await()`. This matches the stated negative control.
- [x] **Shared drain budget is unchanged:** `drainBudgetNanos` (line 127) comes from the parent chosen at construction. `attach` only adds a child to that same parent (lines 165–168, 157–159). A `Drain` is only passed down from the scope being closed to its descendants. So every scope a `Drain` reaches has the same budget, and `min(B-(now-started), B-(now-cleanup.started)) == B-max(now-started, now-cleanup.started)`. Removing `Drain.budget` therefore keeps the same behaviour, both when a parent closes a child and when a child closes itself. The updated test (lines 637–660) checks `within 1500 ms` and `< 3.seconds`, which confirms that a child closing itself uses the inherited budget.
- [x] **Async outstanding count:** In lines 332–339, `activeAsync` is now read under the same lock as admission (lines 139–149) and the latch countdown in `cancel()`. After `cancel()` sets `closed`, admission is refused, so `activeAsync == 0` holds exactly when the latch has reached zero. The new `outstanding > 0` check is therefore equivalent to the old one and no longer reports a misleading `(0 outstanding)`. The test assertion `(1 outstanding)` at line 424 matches the single admitted handler.
- [x] **Ownership encapsulation:** I searched `core/src` and `cognitive/src` for `boundedScope|attachedChildren|attachedChildCount|mapWithAbortStarter|drainNanos|drainBudget|checkThread|CancellableRequests\.Scope` and `\.cancelled\b`. The only references left are in `CancellableRequests.scala`, `RequestCancellation.scala` and `VerifyClients.scala`. No public member of the now-private `Scope` exposes the `Scope` type. Accessing `_.drainBudgetNanos`, `_.children` and `attach` on another instance is allowed because Scala `private` is class-private.
- [x] **`withRegisteredRequest` in the base class:** In `RequestCancellation.scala`, lines 18–22 now call `checkThread()` and then the instance `checkCancelled()`. Its only caller, `CancellableRequests.withRequest` (line 48), calls it on `RequestCancellation.current`. I checked the three cases (an active owner, an owner derived from the `TaskContext`, and `Unowned`), and the cancelled result and message are the same as the old companion-object check. `checkThread` keeps the same message.
- [x] **Downstream impact:** `HTTPClients.scala` still uses `CancellableRequests.check()` and `withRequest` with the same behaviour (`retryPause` line 137, `sendWithRetryPolicy` lines 346 and 352, `boundedWithFabricAuth` lines 635–647). Content Understanding uses only `RequestCancellation.current.watch` / `.task` and `RequestCancellation.checkCancelled(cause)`, none of which changed. `AIPrompt` reaches this code through `HandlingUtils.bounded` and `transformCancellable` (`HTTPTransformer.scala`, line 146), which also did not change.
- [x] **Content Understanding test changes:** The named arguments match `ContentUnderstandingProtocol.Settings(..., sharedAnalyzer, sharedModels, ...)` (lines 94–101). When retries are disabled, `ContentUnderstandingThrottling.retry` runs the attempt once (lines 113–114). A new `attempts` counter is created on each loop iteration. In both the DNS case and the IO case, `exchangeBeforeDeadline` throws after one interceptor call, so the error causes `cause` and `attempts == 1` both hold.
- [x] **Other test changes:** In the new kill-reason test (lines 618–635), `Scope.cancellationMessage` passes through the owner's message, giving `"Synthetic task cancellation"` or `"The owning Spark task has completed."`. The detach test (lines 662–672) still confirms the owner is a `Scope`, because the first assertion expects `== 1`. All new test names are unique.
- [x] **Documentation:** The doc comment in `HTTPClients.scala` (lines 84–88) and the comments in `Clients.scala` and `CancellableRequests.scala` (line 353) match the code. The five-second default in `docs/Explore Algorithms/OpenAI/Unified AI prompting.md` is still correct because `DrainNanos` did not change.
- [ ] **Tests not run by me:** This was a read-only review, so I ran no tests. I relied on the supplied validation results (130 tests passed with no skips, plus the negative control). I did not open other reviewers' artifacts or the reviews directory.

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
