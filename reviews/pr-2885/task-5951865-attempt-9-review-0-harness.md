---
producer: "review-code"
schema_version: 1
tier: "Low"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 9
stage_attempt: null
round: 0
timestamp: "2026-12-07T16:48:35Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "4e1e60a2efa10e172aa326918a134838e7d375cdcd1b494f62d8f6f75c63b7e6"
---

## Provenance Summary
- **Tier**: Low
- **Round**: 0 (harness, not a lens)
- **Outcome**: issues_found

## Provenance Checklist
- [x] Input snapshot recorded: SHA-256 `4e1e60a2efa10e172aa326918a134838e7d375cdcd1b494f62d8f6f75c63b7e6`.
- [x] Supplied harness response or failure diagnostic preserved below.

## Harness Response

I'm returning **ISSUES_FOUND** with two Low findings, both in test code. The three things you asked me to confirm in the source hold up, though the cause check only covers the Content Understanding (CU) path. I did not run any tests.

## Review Summary
- **Round**: 0
- **Theme**: Low harness review
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-9-review-0-harness.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] **The abort-thread start hook is scoped to one scope, not global.**
  - `startThread` is a constructor parameter of each `Scope` (CancellableRequests.scala:112). Only `startAbort` uses it (:241).
  - `map` keeps its signature and passes the real `_.start()` (:337-339).
  - The object holds only `val`/`lazy val` state (:21-35).
  - A search for `startThread|AbortStarter|@volatile var` in core and cognitive `src` finds the hook used only at VerifyClients.scala:223.
  - `TaskContextTestSupport.scala` has no abort or thread-start hook. Child scopes created with `map` still use the real starter.
- [x] **The new test (VerifyClients.scala:217-243) behaves deterministically.**
  - The list of active requests is copied (:254) before `pool.shutdownNow()` (:255). So `startAbort` always runs while worker `i == 2` is still waiting.
  - The OutOfMemoryError is wrapped in an `IllegalStateException` (:243) and collected by `signal` (:223-225).
  - Child scopes are still cancelled in the `finally` (:258).
  - `drain` records the error (:289), drains the child (:294) and both pools (:323), and `Drain.finish` rethrows it (:92).
  - No other cleanup failure can occur, so both `getSuppressed.isEmpty` and `childInterrupted.getCount == 0L` are deterministic. The second `close` does nothing because of `cleanupAttempted` (:264).
- [x] **The CU transport exception keeps its cause.**
  - The cancellation watch in `DeadlineControl.schedule` (ContentUnderstandingProtocol.scala:134-136) aborts the in-flight loopback request.
  - The async thread is not interrupted, so the `InterruptedIOException` guard (:387) is skipped.
  - Execution then reaches `case error: IOException` → `checkInterrupted(Some(error))` (:388-390) → `initCause` (RequestCancellation.scala:75-78).
  - ContentUnderstandingFabric.scala:111 rethrows the exception unchanged. `ClientLifecycle` only catches errors while closing (:76-82).
  - `finished.complete` runs inside `withAsyncAdmission` (Clients.scala:60-62), and `close` waits for `asyncStopped`. So `.value` is always set when the test reads it.
  - `.value.get.get` is exactly as strict as the old `Await.result(..., Duration.Zero)`. A Scala 2.12 `Promise` stores a `CancellationException` without wrapping it.
- [x] **The deprecation version is now accurate.**
  - README.md:17,87 shows 1.1.3 is already released, so the old `"1.1"` claimed a version that never carried this deprecation.
  - `since = ""` (Clients.scala:51,56) claims no version.
  - Other annotations in the repo use real versions (OpenAI.scala:212, LightGBMParams.scala:86, VowpalWabbitBase.scala:50). The empty value differs from that convention but is not wrong; it can be filled in at release.
- [x] **No callers trigger deprecation warnings.**
  - A search for `currentTaskContext|isTaskCancelled` in core, cognitive, lightgbm, vw, deep-learning and opencv `src` finds only the definitions (Clients.scala:52,57).
  - VerifyClients.scala:163,355,357 now call the accessors' exact bodies, so the assertions mean the same thing.
  - `build.sbt` sets no `scalacOptions`.
- [x] **Style is consistent.**
  - `{InterruptedIOException, IOException}` follows ImportOrderChecker's case-insensitive ordering (scalastyle-test-config.xml:71-76).
  - All new lines are within the 120-column limit (scalastyle-config.xml:6-7).
- [ ] **Cause chaining in the core bounded HTTP path was not assessed as a finding**, because it is outside this diff. For the record, two places raise a `CancellationException` without the aborted `IOException` as its cause:
  - `HandlingUtils.boundedWithFabricAuth` (HTTPClients.scala:642-643).
  - `keepTrying` → `retryPause` → `CancellableRequests.check()` (HTTPClients.scala:153-158, 133).
- [ ] **No tests were run.** This was a read-only review; compile, style and suite results come from the validation evidence supplied with the task.

## Issues

### Issue 1: Unused `Await` import left behind after replacing `Await.result`
- **Severity**: Low
- **File**: cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala
- **Line(s)**: 25 (import), 107 (replaced usage)
- **Description**: The diff replaced the file's only `Await.result(finished.future, Duration.Zero)` with `finished.future.value.get.get`. The import `scala.concurrent.{Await, ExecutionContext, Promise}` still lists `Await`. A search for `\bAwait\b` finds only the import line.
- **Risk**: The import is dead code. Nothing catches it: `build.sbt` enables no unused-import warning and scalastyle has no unused-import rule. Any later unused-import lint would flag it. There is no runtime effect.
- **Suggested Fix**: Change the import to `import scala.concurrent.{ExecutionContext, Promise}`.

### Issue 2: The test's cleanup `close()` can hide an earlier assertion failure behind the fake startup error
- **Severity**: Low
- **File**: core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: 233-242
- **Description**: Suppose `outer.next()` or the latch assertion (line 235) fails before the `outer.close()` at line 236. Then the `close()` in the `finally` (line 241) is the first real close.
  - `release.countDown()` (line 240) runs immediately before it. Worker `i == 2` may still be inside `withRegisteredRequest`, so `cancel()` copies a non-empty request list (CancellableRequests.scala:254).
  - The injected `_ => throw exhaustion` then makes `close()` throw `IllegalStateException("Could not start HTTP request abort", OutOfMemoryError("synthetic native thread startup failure"))`.
  - Because it is thrown from `finally`, it replaces the original test failure.
- **Risk**: On a slow CI agent where a 5-second latch wait times out, the report would show a fake OutOfMemoryError instead of the timeout. That could send someone looking for real native-thread exhaustion or a production regression. Passing runs are unaffected.
- **Suggested Fix**: Make the cleanup close ignore only the expected fake failure, for example `finally { release.countDown(); try outer.close() catch { case e: IllegalStateException if e.getCause eq exhaustion => () } }`. Other cleanup failures still surface. Alternatively, record whether line 236 was reached and attach the cleanup error to the original failure as suppressed.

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
  "tier": "Low",
  "source": "Human review scope; driver single focused harness tier",
  "changeSize": "Four-file delta only; follow-up to three findings on the immediately preceding scoped review",
  "cyclomaticComplexity": "Cross-thread ownership, cancellation races, deadline and no-replay invariants with bounded localized scope",
  "rationale": "User explicitly requested focused review of the new changes and their impact, not a new complete check. Use one independent scoped harness reviewer.",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": [
    "claude-opus-5.5"
  ],
  "reasoning": "Live harness low,medium,high,xhigh,max; max confirmed by successful model-specific CLI probe",
  "modelAccess": "Microsoft enterprise-managed session; installed authenticated GitHub Copilot CLI; verified lastLoggedInUser. No vendor API, no yolo.",
  "overrideSource": "Driving user requested narrowed scope and fix/review loop. Retain previously authorized complementary Opus provider.",
  "reviewedCommit": "Index tree e8345d4f39af96897d9324e7dbd7f15ec20960b8; incremental baseline 2919b7ee524814d244fbc0a632518a0e395bdfde",
  "baseCommit": "9b35e1c2bc9f1deba9d3b3c8075a27c6c24cc4d4",
  "task": 5951865,
  "sourceDiffSha256": "E8DD6E6A82DD2C4308292BEADA4FEAE6A5BB6A58AFC2FB0C1BE83DD07D27DD8C",
  "validation": "Style and compilation passed; affected core and CU suites passed, including injected abort startup failure and cause assertion on real loopback exchange.",
  "gate": "Focused attempt 9: inspect only supplied follow-up and direct impacts, not the complete PR. Stop on clean or no progress."
}
