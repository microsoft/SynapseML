---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 13
stage_attempt: 1
round: 6
timestamp: "2026-12-07T19:27:15Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "7ab4b85c5c2281e01ff9d2a7c15fc4ddc159a6830b544bc681f3ffbf2cbea008"
---

I found no issues, so the verdict is CLEAN. I only read the code and did not run any builds or tests, so test results come from the validation evidence you supplied.

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-13-stage-attempt-1-review-6-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Original failure kept when the abort thread fails to start:** I traced `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`:
  - `startAbort` (L246-251) stores the `OutOfMemoryError` in `signalFailures`.
  - `Drain.record`/`priority` (L65-80) makes it the main error and attaches the watch failure to it.
  - `finish()` (L84-87) sets the thread's interrupt flag back, then throws.
  - The new `guarded` case (L365-367) attaches the iterator error to the `OutOfMemoryError` and rethrows it.
  - Before this patch, the `OutOfMemoryError` was already thrown, but without the iterator error. Ordinary exceptions are handled as before.
  - The two errors can never be the same object, and no error ends up attached to itself in a loop, because an ordinary exception never receives an `OutOfMemoryError` as a suppressed error.
- [x] **Which error wins:** An `OutOfMemoryError` outranks ordinary exceptions, and ordinary exceptions outrank `InterruptedException`. `guarded` now follows the same order, which also matches `scala.util.Using`. A repeated `close()` does nothing after the first attempt, so a task-completion listener cannot throw the same error a second time.
- [x] **Shared drain time limit across nested scopes:**
  - A child always takes the root's limit when it is created (L127).
  - So the old `cleanup.budget` always equalled the limit of every scope being drained. The new formula on L295 gives the same result, and it still compares `nanoTime` values by subtraction, which is safe if the clock value wraps around.
  - A child that closes itself uses the root's limit and does not restart its parent's deadline. `VerifyClients` L637-659 checks the "within 1500 ms" message and the time bounds.
- [x] **Count of unfinished async workers:** `activeAsync` is now read once, under the same lock that `cancel()` and `withAsyncAdmission` use (L139-149, L334-340). After close, new admissions are refused, so a count of zero now means the async latch has been released. The only change is that the old "(0 outstanding)" race is gone.
  - The "(1 outstanding)" test assertion (`VerifyClients` L424) is reliable. `AsyncUtils.bufferedAwait` waits inside `Try`, which does not catch `InterruptedException`, so the scope's pool worker stops on interrupt. The handler on the global pool stays counted.
- [x] **Encapsulation and leftover references:**
  - `Scope` and `cancelled` are now private, and `boundedScope` is removed.
  - The new `parent` check (L126) gives the same result as the removed `boundedScope` override.
  - `RequestCancellation.scala` no longer depends on `CancellableRequests`.
  - Its `withRegisteredRequest` (L18-22) gives the same result as before, because its only caller, `CancellableRequests.withRequest`, calls it on `RequestCancellation.current`.
  - Searching Scala and Python under core, cognitive, deep-learning, lightgbm, vw and opencv found no remaining use of `boundedScope`, `attachedChildren`, `drainNanos` or `CancellableRequests.Scope`.
- [x] **Downstream effects:**
  - Retry and registration code in `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala` (L137, L346-370, L635-647) still uses `CancellableRequests.check()`, which behaves as before.
  - `HTTPTransformer.scala` L146 is the only production caller of `sendCancellableRequestsWithContext`.
  - In `ContentUnderstandingThrottlingSuite`, the named arguments match `Settings` positions 7-8 (`ContentUnderstandingProtocol.scala` L94-101). The `attempts == 1` check holds because `retryThrottledRequests=false` and the client turns off automatic retries.
- [x] **Docs and the new tests:**
  - The doc comment in `HTTPClients.scala` L84-88, the `workerContext` comment in `Clients.scala` and the nested-limit comment at `CancellableRequests.scala` L353 all match the code.
  - The new `OutOfMemoryError` test is reliable: the list of active requests is taken before `shutdownNow`, and worker 1 fails only after worker 2 has registered its request.
  - The owner-message test does not depend on timing, because `cancellationMessage` uses the cancelled owner's message. The "Synthetic task cancellation" kill reason it checks comes from `TaskContextTestSupport.scala` L21.
- [ ] I did not run builds or tests, as this review lens is read-only. I relied on the supplied validation evidence: 130 tests passed, and removing the fix makes the new test fail.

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
