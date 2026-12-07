---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 6
stage_attempt: 1
round: 1
timestamp: "2026-12-07T03:13:10Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "9ad66d8a3edc9ae89efccfdd518804cd0165e9acde982994a8884446eb2db905"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-6-stage-attempt-1-review-1-claude-opus-5.5.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read all of `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` (L10-67).
  - `watch` (L19-37): only one caller can cancel the periodic handle under the Watch monitor, so `onCancel` runs at most once. It runs outside that monitor.
  - `withOwner` (L60-66) restores the previous owner, or removes it, in `finally`.
  - `current` and `isCancelled` (L47-58) use the propagated owner first and fall back to `TaskContext.get()`.
- [x] Read `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala` L1-360.
  - No in-flight request misses an abort. `withRegisteredRequest` adds the request and then checks for cancellation (L145-152). `cancel` sets `cancelled` and then snapshots `requests` (L219-246).
  - Async work cannot start after the drain sees zero active workers. Admission (L133-143) and `cancel` (L223) count under the same Scope monitor.
  - Locks are always taken parent before child: `attach` (L154-157) and the cancel cascade (L225). `close` never takes a child's `cleanupLock`.
  - Nested drains share one 5 s budget (L266-276).
  - `Drain` saves the interrupt flag and restores it on exit (L68-106).
  - A failed `attach` leaves no started threads.
- [x] Read `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala` L50-97.
  - `AsyncClient` captures the owner once per `sendRequestsWithContext` call.
  - Each future runs `withOwner(owner)`, then `check`, then `owner.runAsync`. An `InterruptedException` becomes a completed `CancellationException`.
  - The only production `AsyncHTTPClient` (`HTTPTransformer.scala` L113-116) already passes `ExecutionContext.global`.
- [x] Read `cognitive\...\contentunderstanding\ContentUnderstandingProtocol.scala`.
  - `DeadlineControl` (L116-148): the `claimed` flag lets exactly one of these happen: deadline abort, watch abort, or `releaseConnection`. This closes the old race between `fired.get()` and `releaseConnection`. Only the deadline sets `expired`.
  - The new `checkInterrupted()` at L364 runs inside the `try`, so `release` still runs in `finally` (L400). It covers the gap before the first 50 ms watch tick.
  - After an abort, the IOException path (L385-398) calls `checkInterrupted()`. That rethrows the cancellation instead of reporting a timeout or an Unknown result.
  - `ContentUnderstandingBudget.pause` (L32-54) and the DNS resolver checks (`ContentUnderstandingDnsResolver.scala` L43, L70, L132) check the same owner on the request thread.
- [x] Traced callers.
  - Checked `HTTPTransformer.scala` L110-151 (legacy `transform` and `transformCancellable`), `AIPrompt.scala` L136-138 and L601 (the only user of the bounded handler), and `ContentUnderstanding.scala` L463 and L474.
  - Every `CancellableRequests.check()` call in `HTTPClients.scala` (L133, L207, L342, L348, L366, L631, L643) is on a bounded-policy path. Broadening `check()` therefore does not change legacy handlers.
  - A grep shows `AsyncClient.currentTaskContext` and `isTaskCancelled` are now used only in `VerifyClients.scala`.
  - `DeadlineControl` users are the protocol, the new tests, and `ContentUnderstandingConcurrencySuite.scala` L564-609. That suite's double-`release` and occupied-abort-thread cases stay correct under the new `claimed` flag.
- [x] The changes match the resolved plan.
  - Normal exhaustion now closes the scope and cancels inherited async work. If that work does not stop within the shared 5 s budget, `close` fails (L311-315). The `VerifyClients.scala` test "closing a scope reports an inherited async handler still running at the shared deadline" pins this.
  - An interrupt no longer ends the pool or async waits early. They retry until the budget runs out (`Drain.await` L92-106). This is why `VerifyBoundedRequests.scala` now waits 10 s instead of 5 s at L249.
  - Content Understanding (CU) keeps per-operation clients and deadlines, and does not replay a request after cancellation.
- [x] Checked whether each new test would fail on the base commit.
  - `ContentUnderstandingSubmissionSuite.scala` L37-55 would fail: the old watch set `fired`, so `hasExpired` returned true.
  - SubmissionSuite L57-89 would fail: it needs the taskless scope to reach the async CU watch.
  - `ContentUnderstandingThrottlingSuite.scala` L32-56 would fail: it depends on the L364 guard.
  - ThrottlingSuite L58-77 would pass (Issue 1).
- [x] Style: `scalastyle-config.xml` enables `NullChecker` (L68) with its default allowance for null checks, and sets a 120-character limit (L6-7). The longest new line I checked, `RequestCancellation.scala` L49, is exactly 120 characters.
- [x] Treated the supplied validation (116 tests, style and compile, two negative controls) as the author's report. Both negative controls match tests I traced.
- [ ] Nothing was run: this lens is read-only, so no build, test, or scalastyle command was executed.
- [ ] The base sources were not checked directly. The supplied diff is cut off inside `CancellableRequests.scala`, and this lens has no git access. Base behavior was inferred from the diff's removed lines and from unchanged suites such as `VerifyCancellableRequests.scala`. I could not confirm that the `AsyncClient` helpers removed from `Clients.scala` were non-public.
- [ ] Lock ordering on older Spark versions is unchecked.
  - `runAsync` (L135-138) and `attach` (L154-155) call `owner.isCancelled`, which calls `TaskContext.isCompleted()`, while holding a Scope monitor. The completion listener's `close()` takes that same monitor.
  - As I understand it, Spark 3.4 and later run completion listeners outside the `TaskContextImpl` monitor, so Spark 3.5.0 (`build.sbt`) should not deadlock. A port branch on an older Spark could.
  - Spark sources and the port-branch list were out of scope. A cheap hardening is to check `owner.isCancelled` before taking the monitor and test only `cancelled` inside it.

## Issues

### Issue 1: New Retry-After completion test also passes on the base commit
- **Severity**: Low
- **File**: cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingThrottlingSuite.scala
- **Line(s)**: 58-77
- **Description**: The test does not exercise any code this change introduced.
  - It installs `ControlledContext` as the thread's `TaskContext`, then completes it from the `pause` `onTick` hook.
  - The next `checkInterrupted()` in `ContentUnderstandingBudget.pause` (L33-41) sees the ended task on the same thread.
  - The removed base guard (`AsyncClient.isTaskCancelled`, "The owning Spark task has ended.") already treated an ended task as cancelled and threw `CancellationException`.
  - The test only checks the exception type and that a single POST was sent, so it passes with or without this diff.
- **Risk**: It never runs under a taskless bounded scope or an owner propagated through `AsyncClient`, which is the new path. If that path regressed during a Retry-After wait, an inherited worker could send a second POST and this test would still pass. It also conflicts with the repo's guidance that new tests should fail without the change.
- **Suggested Fix**: Reuse the harness from `ContentUnderstandingSubmissionSuite` L57-89.
  1. Use a taskless `sendCancellableRequestsWithContext` around an `AsyncHTTPClient` whose handler calls `ContentUnderstandingProtocol.execute` with `retryThrottledRequests = true`.
  2. Have the stub return 429 with Retry-After, then close the scope from `onTick`.
  3. Assert `CancellationException` and `Seq("POST")`.

  Otherwise, remove the test and rely on the existing interruption test at L209.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

## Driver Decision

{
  "tier": "Medium",
  "source": "Retained Medium-tier six independent lenses and authorized alternate provider",
  "changeSize": "Nine Scala source and test files across core and cognitive",
  "cyclomaticComplexity": "Cross-thread ownership, cancellation races, deadline and no-replay invariants with bounded localized scope",
  "rationale": "OpenAI primary, complementary Anthropic. Anthropic models overview recommends Opus 5.5 for agentic coding; Fable is not offered in live catalog. Six independent lenses on one frozen source diff.",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": [
    "claude-opus-5.5"
  ],
  "reasoning": "Live harness low,medium,high,xhigh,max; max confirmed by successful model-specific CLI probe",
  "modelAccess": "Microsoft enterprise-managed session; installed authenticated GitHub Copilot CLI; verified lastLoggedInUser. No vendor API, no yolo.",
  "overrideSource": "User authorized up to two additional fix/review cycles using established Opus reviewer; stop on clean or repeated findings without progress.",
  "reviewedCommit": "Local index based on 00de4f93cea7a4668649018fc0b8fcc47153126e, identified by frozen source diff",
  "baseCommit": "9b35e1c2bc9f1deba9d3b3c8075a27c6c24cc4d4",
  "task": 5951865,
  "sourceDiffSha256": "E2E11F49A0C8F47FBFE3043E6B8E3C84081B885D3CB7EDB3C8CBA229DD3FFFF3",
  "validation": "116 targeted tests passed with none skipped or cancelled. Main/test style and compilation passed. Negative controls: a blocked inherited handler escaped close without tracking; exactly one POST reached loopback without the dispatch guard.",
  "gate": "Attempt 6 stage 1, additional cycle 1 of 2. Local review only, retain all six results; do not retry unchanged work."
}
