---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 12
stage_attempt: 1
round: 4
timestamp: "2026-12-07T18:57:19Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "2f840c684ebaa09cbecfc8a58212434f26f77627680495238e73fd0facf98756"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-12-stage-attempt-1-review-4-claude-opus-5.5.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] `withRequest` (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` 54-56) now dispatches virtually, and the result matches the old pattern match. The base `RequestCancellation.withRegisteredRequest` (`RequestCancellation.scala` 19-22) runs `check(); action`. The `Scope` override (`CancellableRequests.scala` 158-165) registers the request, checks, runs the action and deregisters. `cancel()` sets `cancelled` before it snapshots `requests`, so a request added late is rejected by `check()`, and an earlier one is aborted.
- [x] `Drain` priority (`CancellableRequests.scala` 71-87) is OOM 2 > other 1 > InterruptedException 0. It keeps the old rule that an interrupt never outranks a real failure. `suppressDistinct` prevents self-suppression. When a child stays attached, its `signalFailures` are recorded again, always in the same chronological order, so no suppression cycle can form.
- [x] Budget math is correct. `drainBudget` (133) is inherited from the root, so both terms of `remaining` (300-303) use the same budget. `drainStarted` (293-297) keeps a re-drained child on its original deadline. Both elapsed-time values are non-negative, so nothing overflows. The new "within N ms" text (336) matches the budget actually applied.
- [x] OOM handling: `startAbort` (250-258) sets `abortWork` only after a successful start. `signalFailures` is written only inside the synchronized `cancel()` (261-274) and read after `cancel()` returns (298-299). Failures are recorded through `record`, not `attempt`, so the OOM is not dropped.
- [x] Admission works. `withAsyncAdmission` (146-156) and `cancel()` use the same monitor, and once `closed` is set, `activeAsync` can only go down. I traced VerifyClients "prefetched async requests queued before close…" (`core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` 247-274) end to end: both queued runnables fail with "scope is closed" and `send` is never called. The `workerContext` seam (`Clients.scala` 76, 91) still resolves to `ExecutionContext.global` in production.
- [x] No lock-order inversion. The order is cleanupLock → scope monitor, and parent → child inside `cancel`. `attach` (167-170) takes only the parent's monitor, under the same check as `cancel`, so a child cannot attach after its parent is cancelled.
- [x] Message changes break nothing. `Scope.cancellationMessage` (141-142) uses the owner's kill or completion reason when the owner is cancelled. Grep of core and cognitive tests found only substring assertions ("workers did not stop", "abort did not stop", "quiescence is not confirmed"), and the new text still contains them. The `AsyncClient.currentTaskContext`/`isTaskCancelled` forwarders have no callers, so dropping `@deprecated` affects no call site.
- [x] Traced the new core tests against the code:
  - OOM startup test (VerifyClients 217-245): raw OOM from a direct `close()`, nothing suppressed, child interrupted before the child drain finishes.
  - `VerifyCancellableRequests` bounded-retry test.
  - Inherited-budget, detach and nested-abort timing tests.
- [x] Traced the CU tests:
  - Transport-cause test (`cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingThrottlingSuite.scala` 88-117): HttpClient runs request interceptors before connecting, so the server receives nothing. The DNS case yields `CancellationException(cause)` and the interrupt case yields `InterruptedException(cause)`.
  - Deadline/watch exclusivity (119-139): one abort, zero resets, not expired.
  - `ContentUnderstandingSubmissionSuite` 106-107: holds because the drain waits for `asyncStopped` before `close()` returns.
- [x] Downstream path: `HTTPTransformer.transformRequests` (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPTransformer.scala` 145-147) relies on the iterator's `guarded` path and the task-completion listener to close. This is the path behind Issue 1.
- [ ] No tests were executed; this was a read-only review. I did not reproduce the plan's validation evidence (215 Scala tests, the PySpark scenarios, the negative control). It is consistent with my code traces.

## Issues

### Issue 1: `guarded` loses the triggering failure now that `close()` can throw a raw `OutOfMemoryError`
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 361-367 (`guarded`), 250-258 (`startAbort`), 91-94 (`Drain.finish`)
- **Description**: Before this change, an abort-thread startup OOM was wrapped as `IllegalStateException("Could not start HTTP request abort", oom)`. `guarded` caught it with `case cleanup: Exception => suppressDistinct(error, cleanup)` and rethrew the original error.
  - Now `startAbort` stores the raw OOM and `Drain.finish` rethrows it.
  - `guarded` still catches only `Exception` from `scope.close()`, so the OOM escapes.
  - The error that started cleanup is then neither rethrown nor attached as suppressed. That error could be a `TaskKilledException` or `CancellationException` from `checkTask`, or a worker failure rethrown by `await`.
  - This contradicts the rule the diff adds in `Drain.record` (77-87): the OOM becomes the primary error but keeps earlier failures as suppressed.
  - The new OOM test (VerifyClients 217-245) calls `outer.close()` directly, so the `hasNext`/`next` path is untested. That is the path `HTTPTransformer` uses.
- **Risk**: This needs native-thread exhaustion during a kill or a request failure while another request is still in flight. In that case:
  - Spark receives a bare fatal OOM instead of a `TaskKilledException` with the OOM attached.
  - The executor's uncaught-exception handler terminates the executor instead of recording a KILLED task.
  - The original cause appears nowhere in the error.
- **Suggested Fix**:
  - In `guarded`, catch `Throwable` (or at least `OutOfMemoryError`) from `scope.close()` and apply the same priority as `Drain.record`. For an OOM, call `oom.addSuppressed(error)` and throw the OOM. For anything else, keep `suppressDistinct(error, cleanup)` and throw `error`.
  - Add a regression test using `mapWithAbortStarter(Iterator(1, 2), 2, …, _ => throw exhaustion)`. Item 1 waits until item 2 has registered a request, then throws a sentinel. Assert that `next()` exposes both the OOM and the sentinel, one suppressed on the other.

### Issue 2: The outstanding-async count can contradict the failure it annotates
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 339-346
- **Description**: The check `asyncStopped.getCount != 0L` reads the latch without holding the scope monitor. The new `outstanding` value is read later, in a separate `synchronized` block. If the last admitted handler exits between those two reads, the error still says the workers did not stop but reports "(0 outstanding)". That handler's exit decrements `activeAsync` to 0 and counts the latch down under the monitor (152-155). Cleanup is also marked failed, so the scope stays attached to its parent (282-285).
- **Risk**: The new diagnostic, added to help operators, can contradict itself. Operators cannot tell whether async work is still running. The false non-quiescence report has a narrow window, but this change gives it a misleading count.
- **Suggested Fix**: Decide and report from one locked snapshot. `cancel()` has already set `closed` and rejects further admission, so under the monitor `activeAsync == 0` holds exactly when the latch is released. For example: `val outstanding = synchronized { activeAsync }; if (outstanding != 0) throw new IllegalStateException(s"Asynchronous HTTP request workers did not stop ($outstanding outstanding); quiescence is not confirmed")`.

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
