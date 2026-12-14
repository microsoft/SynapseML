---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 7
stage_attempt: 1
round: 1
timestamp: "2026-12-07T03:48:05Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "fc85c6ea71536f1092edfa1c36d7cbf13d16bd7a7d60edeb8c4545353f1a8e2e"
---

I found one Low-severity issue and no blocking ones. I could not run any tests in this read-only review, so the verdict rests on reading the code and the validation results you supplied. The one issue is an unlikely error-reporting fault: the wrong exception type can reach the caller in an unusual JVM configuration. Every requirement in the plan held up: close either stops inherited CU work or reports failure within the 5 s drain, deadlines still fire, each operation keeps its own client, and nothing is resent after cancellation.

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-7-stage-attempt-1-review-1-claude-opus-5.5.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **`RequestCancellation.scala` (lines 11-75), read in full:**
  - `Watch.run` cancels its own handle under the Watch monitor before it calls `onCancel` (37-41), so at most one cancel callback runs per watch.
  - `current` and `isCancelled` use the owner passed down through `Active` first, then fall back to `TaskContext` (55-66).
  - `withOwner` restores the previous owner or removes it (68-74).
  - `observeCancellation` takes the Scope lock and then the Watch lock (167-171). `run` releases the Watch lock before calling `cancel()`, so the two cannot deadlock.
- [x] **`CancellableRequests.scala`, cancellation races:**
  - `withRegisteredRequest` adds the request and then checks for cancellation (149-156). `cancel` sets the flag and then snapshots the request set (229-256). Because the flag is an `AtomicBoolean` and the set is a `ConcurrentHashMap` key set, each in-flight request is either aborted or rejected by the check.
  - `withAsyncAdmission` (137-147) shares the Scope lock with `cancel`. A queued async future cannot be admitted after the drain has seen zero active workers.
- [x] **`CancellableRequests.scala`, locking and drain timing:**
  - Locks are only ever taken parent before child: the cancel cascade is at 253, and `attach` (158-161) takes no child lock.
  - All drains share one 5 s deadline through `drainStarted` (278-288), so re-draining a child never extends it.
  - `Drain` (68-110) retries interrupted waits and restores the interrupt flag in `finish`.
- [x] **`Clients.scala` (50-92):**
  - The owner is captured when `sendRequestsWithContext` is called.
  - The `hasNext`/`next` guards plus `withAsyncAdmission` stop queued futures from dispatching after cancellation.
  - `runWorker` turns an `InterruptedException` into a completed `CancellationException`.
  - Dispatching on `ExecutionContext.global` (line 88) is unchanged upstream behavior.
- [x] **CU `ContentUnderstandingProtocol.scala`:**
  - In `DeadlineControl` (116-147), the deadline, the cancellation watch and `release` take exclusive ownership of the request through the `claimed` compare-and-set. Only the deadline sets `expired`.
  - The new `checkInterrupted()` at 364 runs before `client.execute`.
  - The `UnknownHostException` and `IOException` handlers call `checkInterrupted()` (381, 388) before classifying the failure. An abort caused by cancellation therefore surfaces as `CancellationException`, not as a retryable transport failure.
  - `exchange` checks again on every attempt (331).
- [x] **No resend after cancellation:**
  - `ContentUnderstandingThrottling.retry`, `ContentUnderstandingFabricAuth.exchange` and `rowHandler` (668-690) do not catch `CancellationException`, so it propagates out.
  - `ContentUnderstandingBudget.pause` (32-53) checks for cancellation every 50 ms, which matches the override in the new Retry-After test.
  - The DNS wait checks at `ContentUnderstandingDnsResolver.scala` 43, 70 and 132.
  - Fabric auth starts no threads of its own.
- [x] **Dispatch paths:**
  - CU builds a `SimpleHTTPTransformer` (`ContentUnderstanding.scala` 454-465), which uses the older non-cancellable `transform` path with a task owner (`HTTPTransformer.scala` 110-150).
  - Bounded scopes are used only by `transformCancellable` (`AIPrompt.scala` 601).
  - CU running inside a bounded scope occurs only in tests, and the CU watch still covers it through `RequestCancellation.current`.
- [x] **Existing tests still match the new semantics:**
  - `ContentUnderstandingConcurrencySuite.scala` 547-610: a zero-delay deadline claims the request first, so `release` never resets a request that is being aborted, and a second `release` does nothing.
  - `VerifyBoundedRequests.scala` 160-265: the interruption and drain-timeout assertions match the `Drain` retry-and-restore behavior.
  - `VerifyCancellableRequests.scala` 639-680: this existing test deliberately pins that a repeated `close()` does nothing.
- [x] **New tests traced against the implementation:**
  - `ContentUnderstandingSubmissionSuite.scala` 37-111: in the taskless bounded-scope case, closing does not interrupt the async thread, its admission is counted, the watch aborts the request, there is exactly one POST, and `finished` completes before the async workers are counted as stopped.
  - `ContentUnderstandingThrottlingSuite.scala` 32-77: a no-op `abort` and the default DNS resolver isolate the new check at line 364.
- [x] **Searches and build facts:**
  - Nothing still references `.fired`, the old "owning Spark task has ended" message, or the removed `CancellableRequests.Active` thread-local.
  - `AsyncClient.currentTaskContext` and `isTaskCancelled` remain as `private[ml]` compatibility accessors.
  - `build.sbt` (31-34) pins Spark 3.5.0 and Scala 2.12.17, and `scala.util.Using` is already used in both main and test code.
- [x] **Security:** No credential, header or log-content changes. `taskDescription` logs only stage, partition and attempt IDs, and the new exception messages contain no request data.
- [x] **Considered and dismissed:**
  - A repeated `close()` doing nothing after a failed drain is existing, intentional behavior.
  - An `OutOfMemoryError` from `thread.start()` at line 250 escapes `signal`, but it makes `close()` throw rather than report success.
  - If `DeadlineExecutor`'s 4 threads are all stuck in aborts, the CU watch is delayed, but the drain then reports failure within 5 s.
  - `HandlingUtils.retryPause` sleeping in one call is outside the diff and can only produce a reported worker-stop failure.
- [ ] Tests were not executed (read-only lens). I relied on the supplied validation evidence: 119 targeted tests, style and compile checks, and the negative controls.

## Issues

### Issue 1: A replayed signal failure can make `guarded` suppress an exception into itself and throw `IllegalArgumentException` instead
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 223-227, 264-270, 284, 289, 337-343 (same pattern at 76-86)
- **Description**:
  - When a cancellation step fails, `signal` keeps that exception object in `signalFailures` (225). Every `drain` of that scope rethrows the same object into its `Drain` (284).
  - A child scope whose close failed to stop its work stays attached to its parent (264-270). The parent's drain therefore re-drains the child and records the same exception object again (289).
  - **Trigger sequence:**
    1. A handler on a parent worker closes a nested `CancellableRequests.map` iterator, and that close throws a replayed signal failure `e`.
    2. `Scope.await` rethrows that same `e` (215).
    3. `guarded` calls `scope.close()`. If the parent had no signal failure of its own, its drain records the child's `e` first, so `close()` throws `e` as well.
    4. Line 340 then runs `e.addSuppressed(e)`, which throws `IllegalArgumentException("Self-suppression not permitted", e)`, and line 342 `throw error` is never reached.
  - `Drain.record` (81, 83) uses the same unguarded `addSuppressed`. Within a single `Drain` each scope is drained only once, so that copy is not reachable today.
  - **When this can happen:** `signal` only catches `Exception`s. In practice these come from a JVM SecurityManager that refuses thread creation or thread changes (`new Thread`, `setName`, `setDaemon`, `setContextClassLoader`, or `pool.shutdownNow`) for the child but not for the parent. Without such a SecurityManager, `signalFailures` stays empty, so this does not occur in default Spark deployments.
- **Risk**:
  - The caller receives `IllegalArgumentException`, with the original failure only as its cause. Handling that matches on exception type, such as treating `CancellationException` or `TaskKilledException` as cancellation, sees the wrong type. The "Self-suppression" message also hides the real "work did not stop" report.
  - Close still reports failure, and no extra traffic or resend results.
- **Suggested Fix**:
  - Check for the same object before suppressing: `if (cleanup ne error) error.addSuppressed(cleanup)` in `guarded`, and skip `addSuppressed` in `Drain.record` when `error eq original`.
  - Alternatively, record each signal failure once as a fresh wrapper, for example `new IllegalStateException("HTTP cancellation signalling failed", e)`, so no exception object is shared between drains.
  - The guard is a one-line check that can be verified by inspection. A regression test would need a test-only way to make a child's cancellation step throw.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending
- **How verified**: Pending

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
  "sourceDiffSha256": "ACF7ECAFBAE0ACC4D790C1318D0B932A12E9F0F8BF1DA901B9D178C7D9E86AE7",
  "validation": "119 targeted tests passed with no skips or cancellations: 66 core, 47 submission/throttling, 3 deadline, 2 replay, 1 Fabric refresh. Main/test style and compilation passed. Negative controls reproduced early close, post-cancellation POST and interruption masking worker shutdown failure.",
  "gate": "Attempt 7 stage 1, second and final authorized additional cycle. Local review only; no retries or additional passes."
}
