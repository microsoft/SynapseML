---
producer: "review-code"
schema_version: 1
tier: "Low"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 8
stage_attempt: null
round: 0
timestamp: "2026-12-07T16:34:29Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "34e90658d829ac2310598efa2c7042425c34135fb264951e4808a3c0b0c8b3e6"
---

## Provenance Summary
- **Tier**: Low
- **Round**: 0 (harness, not a lens)
- **Outcome**: issues_found

## Provenance Checklist
- [x] Input snapshot recorded: SHA-256 `34e90658d829ac2310598efa2c7042425c34135fb264951e4808a3c0b0c8b3e6`.
- [x] Supplied harness response or failure diagnostic preserved below.

## Harness Response

## Review Summary
- **Round**: 0
- **Theme**: Low harness review
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-8-review-0-harness.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **Cancellation exceptions** (`core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala`, lines 23-31 and 75-81): Read `killReason`, `cancellationException` and the new object method `checkCancelled(cause)`.
  - The companion object can call the class's private `cancellationException`.
  - `initCause` is safe because each `CancellationException` or `InterruptedException` is newly created with no cause set.
  - Replacing the message with the kill reason is harmless. Spark reports a NonFatal error thrown after a task kill as TaskKilled.
- [x] **Scope.checkTask** (`CancellableRequests.scala`, lines 176-185): The unqualified `checkCancelled()` calls the inherited instance method. Once `isCancelled` becomes true it stays true, so the branch always throws.
  - The kill path still throws `TaskKilledException`, now with `killReason`.
  - Removing the `TaskContextUtils` and `CancellationException` imports is safe.
  - `check()` at lines 49-52 is behaviorally the same as before; only the message changed.
- [x] **suppressDistinct** (`CancellableRequests.scala`, lines 65-66, used in `Drain.record` at about line 83 and `guarded` at about line 345): I traced how self-suppression can happen.
  - A child scope stays attached after a failed cleanup. Its signal failure is rethrown through a parent worker and then recorded again.
  - Before this change, `addSuppressed(self)` threw `IllegalArgumentException`, which hid the original error.
  - The new test at `VerifyClients.scala` lines 200-215 covers the `guarded` path.
- [x] **startAbort and cancel** (`CancellableRequests.scala`, lines 229-245 and 247-260): `abortWork` is assigned only after `thread.start()` succeeds.
  - The converted `IllegalStateException` is an `Exception`. `signal` (lines 223-227) catches it and records it in `signalFailures`, and `drain` rethrows it (line 289).
  - Child scopes are still cancelled. The `finally` block also covers Errors that `signal` does not catch.
- [x] **`require` replaced by `IllegalStateException`** (`CancellableRequests.scala`, lines 325-326; `DrainSeconds` is defined at line 23): I checked the downstream catch sites for `IllegalArgumentException`:
  - CU `rowError` (`ContentUnderstanding.scala`, line 331)
  - AIPrompt and OpenAI validation
  - `VerifyFabricRetryAfter.scala`, line 60

  All of them wrap input or policy `require`s, not scope close. The test expectations were updated (`VerifyClients` lines 409, 509 and 511; `VerifyBoundedRequests` lines 251-252), and the `VerifyCancellableRequests` substring checks still match.
- [x] **Old messages**: I grepped `core`, `cognitive` and `docs` for "HTTP request canceled", "HTTP request task canceled", "The request owner was cancelled." and "workers did not stop". Nothing depends on the old messages.
  - `docs\Explore Algorithms\OpenAI\Unified AI prompting.md` (lines 540-553) describes drain behavior without naming an exception type.
- [x] **CU cause attachment** (`ContentUnderstandingProtocol.scala`, lines 255-263, 383 and 390): Owner cancellation is still checked before thread interruption.
  - The `InterruptedIOException`-while-interrupted branch (line 387) is unchanged.
  - A grep for `RequestCancellation.checkCancelled(` shows CU is the only caller that passes a cause.
  - A grep for `getCause` in the CU and `io.http` main code found no code that walks the cause chain. The walker in `OpenAIAttachmentUtils` only handles attachment reads.
  - `ContentUnderstandingTransport.RequestExecutor` (lines 40-47) passes exceptions through unchanged.
- [x] **Replay boundaries** (`ContentUnderstandingThrottlingSuite.scala`):
  - **Fabric test (lines 60-84):** The refresh completes the task, and the `checkInterrupted()` after the refresh throws before the replay POST, so the server sees one POST.
  - **Retry-After test (lines 86-118):** The pause tick runs `checkInterrupted()` on the global ExecutionContext thread. That thread carries the scope owner through `runWorker`/`withOwner` (`Clients.scala`, line 60 onward). Because `withAsyncAdmission` makes `close()` wait for the handler, the `Await.result(..., Duration.Zero)` call is deterministic.
- [x] **Build settings**: Scala 2.12.17, with no `scalacOptions` or `-Xfatal-warnings` in `build.sbt` or `project/`. The new deprecation warnings will not fail the build.
- [x] **Severity overall**: The delta introduces no Critical, High or Medium regressions in cancellation, exception propagation, no-replay boundaries, or downstream Spark and CU consumers.
- [ ] **Tests not executed**: I am a read-only reviewer. I relied on the supplied validation evidence ("All selected core, CU and Fabric gates passed").

## Issues

### Issue 1: No test checks that CU keeps the transport error as the cancellation cause
- **Severity**: Low
- **File**:
  - `cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingSubmissionSuite.scala`
  - `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala`
- **Line(s)**: SubmissionSuite lines 79-111 (the `intercept` is at line 107); Protocol lines 255-263, 383 and 390
- **Description**: The only CU production change in this delta attaches the transport `IOException` or `UnknownHostException` as the cause of the exception thrown by `checkInterrupted(Some(error))`.

  The renamed taskless-scope test runs exactly this path:
  1. The scope is closed.
  2. The `DeadlineControl` watch aborts the in-flight POST.
  3. The read fails with an `IOException`.
  4. The `IOException` branch calls `checkInterrupted(Some(error))`.
  5. A `CancellationException` is thrown.

  However, the test only checks the exception type with `intercept[CancellationException]`. The existing `getCause` assertions in CU tests (ConcurrencySuite line 714, RecoverySuite lines 57 and 745, SubmissionSuite line 212 for DNS) cover other paths, so no test would fail if the cause were dropped again.
- **Risk**: The cause, which is the diagnostic reason for this change, could be lost silently in a later edit. Runtime impact is low.
- **Suggested Fix**: Capture the exception and check its cause:
  ```scala
  val error = intercept[CancellationException](Await.result(finished.future, Duration.Zero))
  assert(error.getCause.isInstanceOf[java.io.IOException])
  ```
  Optionally add a focused case for the interrupted-thread branch: an interrupted thread plus an `IOException` should produce an `InterruptedException` whose cause is that `IOException`.

### Issue 2: The new `@deprecated` annotations use an imprecise `since` value, and this delta's own tests still call the deprecated accessors
- **Severity**: Low
- **File**:
  - `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala`
  - `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala`
- **Line(s)**: Clients.scala lines 51 and 56; VerifyClients.scala lines 163, 327 and 329
- **Description**:
  - `since = "1.1"` names a release line that has already shipped (README lists v1.1.3 as the latest release). It suggests the deprecation appeared in a published 1.1.x release, which it did not.
  - Repository precedent uses exact versions, for example `"1.0.16"` in `OpenAI.scala` around lines 212-230.
  - Both members are `private[ml]` and have no callers in main code. Their only callers are in `VerifyClients`, a file this delta also changes, so the delta adds new deprecation warnings to the core test compile.
- **Risk**:
  - The deprecation metadata is misleading.
  - The extra warnings add noise that can hide real warnings.
  - The build would break if fatal warnings were enabled (they are not today).
- **Suggested Fix**:
  - Set `since` to the actual next release version.
  - If these accessors were added by this PR and never released, delete them instead of deprecating them.
  - Change VerifyClients lines 163, 327 and 329 to use `RequestCancellation.current.task` and `RequestCancellation.isCancelled`. If the compatibility accessors must stay tested, keep one assertion under `@nowarn("cat=deprecation")`.

### Issue 3: The new path for a failed abort-thread start is untested
- **Severity**: Low
- **File**: `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala`
- **Line(s)**: 229-245 (`startAbort`) and 255-257 (`cancel`, `try`/`finally`)
- **Description**: The delta adds explicit behavior for when no new native thread can be created:
  - An `OutOfMemoryError` from `thread.start()` becomes `IllegalStateException("Could not start HTTP request abort")`.
  - `signal` records it, and `close()` reports it through `signalFailures`.
  - Child scopes are still cancelled.

  No test covers this path: neither the message nor `startAbort` appears in any test. Thread creation also has no hook a test could replace.

  Two likely regressions would go unnoticed:
  - **Ordering:** if `abortWork` were assigned before `start()`, `drain` would wait the full 5 s budget for a task that never started. It would then interrupt a thread that never ran and report "abort did not stop" instead of the real start failure.
  - **Child cancellation:** children might no longer be cancelled after the start failure.
- **Risk**: Low. This path only runs when the JVM cannot create new threads, but that is exactly when accurate cleanup reporting matters most.
- **Suggested Fix**: Add a narrow `private[http]` hook for starting the abort thread, such as an overridable factory on `CancellableRequests` that a test resets in `try`/`finally`. Then add one `VerifyClients` case that makes the start fail and checks that:
  - a child scope is still cancelled;
  - `close()` throws `IllegalStateException` whose cause is an `OutOfMemoryError`;
  - `close()` does not wait on an abort task that never started.

  If a hook is not worth adding, record in the Resolution Log that this path was verified by inspection only.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driver remediation
- **How verified**: Pending

### Issue 2
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driver remediation
- **How verified**: Pending

### Issue 3
- **Status**: Open
- **What changed**: Pending
- **Why**: Pending driver remediation
- **How verified**: Pending

## Driver Decision

{
  "tier": "Low",
  "source": "Human review scope; driver single focused harness tier",
  "changeSize": "Focused remediation delta across eight Scala files only, not the complete PR",
  "cyclomaticComplexity": "Cross-thread ownership, cancellation races, deadline and no-replay invariants with bounded localized scope",
  "rationale": "User explicitly requested focused review of the new changes and their impact, not a new complete check. Use one independent scoped harness reviewer.",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": [
    "claude-opus-5.5"
  ],
  "reasoning": "Live harness low,medium,high,xhigh,max; max confirmed by successful model-specific CLI probe",
  "modelAccess": "Microsoft enterprise-managed session; installed authenticated GitHub Copilot CLI; verified lastLoggedInUser. No vendor API, no yolo.",
  "overrideSource": "Driving user requested narrowed scope and fix/review loop. Retain previously authorized complementary Opus provider.",
  "reviewedCommit": "Local index tree 2919b7ee524814d244fbc0a632518a0e395bdfde; reviewed delta from previous reviewed tree 79f40c52934cccb7c313e5e980f4b8b37ede5e4d",
  "baseCommit": "9b35e1c2bc9f1deba9d3b3c8075a27c6c24cc4d4",
  "task": 5951865,
  "sourceDiffSha256": "30283235247E62234E17ACCCE1E6247FF6EDC2B1B3EE1972ACB903040A4A0100",
  "validation": "All selected core, CU and Fabric gates passed; exact named regression tests confirmed. Previous implementation transformed the original exception into IllegalArgumentException.",
  "gate": "Focused attempt 8; do not review the whole PR. Stop on clean, unchanged findings without progress or existing cycle limit."
}
