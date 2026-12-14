---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 11
stage_attempt: 1
round: 2
timestamp: "2026-12-07T17:42:15Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "e212f65340f3c16fa5b2f7575dad7b9e0e1fdd0c5fea30bc423def248948c7be"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-11-stage-attempt-1-review-2-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the new owner abstraction in full: `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`.
  - `canCancel` (line 15), `withAsyncAdmission` (lines 17-21), `watch` (lines 33-53), the `Active` ThreadLocal and `Unowned` (lines 57-58), `current`, `checkCancelled(cause)` and `withOwner`.
  - `watch` fires `onCancel` at most once: it runs only when `handle.cancel(false)` succeeds. `withOwner` restores or removes the previous owner.
- [x] Read `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` in full.
  - Covered: `check`/`withRequest` (lines 49-61), `Drain` (lines 68-110), `Scope` (lines 112-335), `startAbort` (lines 229-246), `cancel` (lines 248-261), `close` (lines 263-278), `drain` (lines 282-334), and `map`/`mapWithAbortStarter`/`guarded` (lines 337-352).
- [x] Read `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`.
  - Covered: the deprecated shims (lines 51-58), `runWorker` (lines 60-70), and the `AsyncClient` iterator's owner checks (lines 79-94).
- [x] Traced production callers.
  - `HTTPClients.scala` lines 85-90 route `sendCancellableRequestsWithContext` through `CancellableRequests.map`.
  - The bounded handlers call `CancellableRequests.check`/`withRequest` (lines 342-348 and 631-643).
  - The only production `transformCancellable` caller is `cognitive/.../services/ai/AIPrompt.scala:607`.
  - CU main sources never call `transformCancellable` or `sendCancellableRequestsWithContext`. CU therefore inherits an owner only through `AsyncClient.runWorker`.
- [x] Checked the CU changes in `cognitive/.../contentunderstanding/ContentUnderstandingProtocol.scala`.
  - In `DeadlineControl` (lines 116-148), the `claimed` compare-and-set makes abort and `releaseConnection` mutually exclusive. The separate `expired` flag keeps a cancellation from being reported as a timeout.
  - The new `checkInterrupted()` at line 366 sits inside the `try` whose `finally` calls `DeadlineControl.release`. Neither the deadline nor the watch leaks on cancellation, and no request is dispatched after cancellation.
  - In `ContentUnderstandingLogging.scala:38`, `taskDescription` now reads `RequestCancellation.current.task`.
- [x] Read the new and changed tests.
  - `VerifyClients.scala` lines 158-579.
  - `io/split1/VerifyBoundedRequests.scala` lines 225-262.
  - `ContentUnderstandingSubmissionSuite.scala` lines 37-111 and `ContentUnderstandingThrottlingSuite.scala` lines 34-140.
  - `ContentUnderstandingConcurrencySuite.scala` lines 550-612 calls only `schedule`/`release`, so it is compatible with the new claim semantics and the 4-field `Deadline`.
- [x] Searched for usages:
  - `currentTaskContext|isTaskCancelled` across every module's `src` tree and `docs`, all file types: only the definitions in `Clients.scala`.
  - `mapWithAbortStarter`: only `CancellableRequests.scala:339` and `VerifyClients.scala:223`.
  - `OutOfMemoryError`: main sources catch it only at `CancellableRequests.scala:243`.
  - `@deprecated(`: every other main-source use gives a release.
- [x] Checked conventions and compatibility.
  - AGENTS.md: no RDD usage. Visibility of the changed types: `RequestCancellation` is `private[ml]`, `CancellableRequests` is `private[http]`, `Deadline` is `private[contentunderstanding]`.
  - `build.sbt`: Scala 2.12.17. `scala.util.Using` in the new tests is already established in `core/src/test/.../io/split1/VerifyCancellableRequests.scala` and many cognitive suites.
  - `pipeline.yaml:1102` runs `VerifyClients` in the `misc` split.
- [ ] Builds and tests were not executed (read-only lens). Supplied evidence, not re-run: rebased main/test Scala style and compile passed; 123 targeted tests passed with zero skipped (68 core, 49 submission/throttling, 3 deadline, 2 replay, 1 Fabric refresh).

## Issues

### Issue 1: Deprecated compatibility shims have an empty `since` and no callers
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala
- **Line(s)**: 51-58
- **Description**: `AsyncClient.currentTaskContext` and `AsyncClient.isTaskCancelled` are kept as `private[ml]` deprecated forwarders with `since = ""`.
  - Every other `@deprecated` in main sources gives a release:
    - `"1.0.16"` in `cognitive/.../services/openai/OpenAI.scala:212-230`
    - `"0.11.1"` in `lightgbm/.../params/LightGBMParams.scala:86-89`
    - `"0.9.6"` in `vw/.../VowpalWabbitBase.scala:50-52`
    - `"v1.0.4"` in `FormRecognizer.scala` and `"v0.11.3"` in `TextAnalytics.scala`
  - Nothing calls either member in any module's `src` tree (Scala, Python or other files) or in `docs`, so both are dead code.
  - `isTaskCancelled` also has new semantics: it now reports bounded-owner cancellation outside Spark, as the line-55 comment says. The name no longer describes what it returns.
- **Risk**: A deprecation with no version gives no removal horizon. A misnamed accessor with wider semantics invites misuse by future internal callers, for example treating a closed local scope as a Spark task kill. Impact is low because both members are package-private and unused.
- **Suggested Fix**: Delete both members; they are Scala `private[ml]` with no callers. If they are kept on purpose as JVM binary surface under the AGENTS.md signature rule:
  - set `since` to the release that introduces `RequestCancellation`;
  - reword the `isTaskCancelled` deprecation message to say it now includes bounded-owner cancellation.

### Issue 2: The owner contract is split between overridden hooks and `Scope` type tests
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala
- **Line(s)**: CancellableRequests.scala 54-61, 163-174, 271-274, 302-321; RequestCancellation.scala 15-21
- **Description**: `RequestCancellation` adds overridable owner hooks (`canCancel`, `withAsyncAdmission`, `isCancelled`) that `Scope` overrides. Request registration and nesting still dispatch by runtime type, though:
  - `withRequest` matches `RequestCancellation.current` against `case scope: Scope`.
  - `Scope` repeats `owner match { case parent: Scope => ... }` in `observeCancellation`, `close` and `drain`.

  The meaning of "owner" is therefore spread across virtual methods plus four pattern matches on a private subclass.
- **Risk**: This hurts maintainability and extensibility. A future owner type, such as a deadline-bound or bridge owner, would compile and could return `canCancel = true`. It would then silently skip push-abort registration, detachment from its parent, and nested-drain handling. Understanding the contract requires reading four separate matches.
- **Suggested Fix**:
  - Add a `private[http] def withRegisteredRequest[T](request: HttpRequestBase)(action: => T): T` hook on `RequestCancellation` (default: check, then run) and override it in `Scope`. `CancellableRequests.withRequest` then reduces to the thread check plus `RequestCancellation.current.withRegisteredRequest(request)(action)`.
  - In `Scope`, compute `private val parent: Option[Scope]` once from `owner` and use it in `observeCancellation`, `close` and `drain` instead of repeating the type tests.

### Issue 3: An abort-thread `OutOfMemoryError` is turned into a non-fatal exception, using a test-only seam in production code
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: CancellableRequests.scala 112, 223-261, 337-352; VerifyClients.scala 217-245
- **Description**:
  - `startAbort` catches the `OutOfMemoryError` from `Thread.start` and rethrows it as an `IllegalStateException`. `signal` then stores that as an ordinary cleanup failure.
  - This is the only `OutOfMemoryError` catch in main sources. The same file otherwise filters with `NonFatal` (line 233).
  - The comment's justification ("without skipping cancellation of the children") is already guaranteed by the `try … finally` in `cancel()` (lines 256-258).
  - To test the conversion, the change adds `mapWithAbortStarter(..., startThread: Thread => Unit)` and a `Scope` constructor parameter. Production only ever passes `_.start()`, so this sibling entry point exists for a single test.
- **Risk**:
  - On the `guarded` path (lines 346-352), the converted exception becomes a suppressed exception on the primary iterator failure. Spark's executor fatal-error check walks the cause chain (`spark.executor.killOnFatalError.depth`) but not suppressed exceptions.
  - As a result, native-thread exhaustion can surface as a routine task failure, and the executor keeps scheduling work in a degraded JVM.
  - The seam also enlarges the internal API with a method only tests use.
- **Suggested Fix**:
  - Keep the `finally` that signals children. Capture the original `Error` separately from `signalFailures` (for example in a `fatal: Option[Throwable]` field), finish the drain, then rethrow the original error from `close()` with the drain failures attached as suppressed.
  - Replace `mapWithAbortStarter` with a `private[http]` default parameter on `map`, or with a small internal settings object shared with the drain budget from Issue 4.

### Issue 4: New lifecycle tests depend on the fixed 5-second production drain budget
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: CancellableRequests.scala 23-24; VerifyClients.scala 314-340, 416-449 (assertion at 442), 527-547 (assertion at 542), 549-579
- **Description**: `DrainSeconds = 5` is a private constant that tests cannot override.
  - Four new tests must wait out the real budget to observe their "did not stop" failures.
  - Two of them assert absolute wall-clock bounds: `< 8.seconds`, which leaves only about 3 s of headroom over the budget, and `< 3.seconds`.
  - `VerifyClients` runs in the pipeline `misc` split (`pipeline.yaml:1102`).
- **Risk**: The four tests add roughly 20 s of fixed wall time to the `misc` split. The absolute timing bounds can flake on contended CI agents. Any future change to the budget means editing several test expectations.
- **Suggested Fix**:
  - Pass the drain budget into `Scope` through a `private[http]` parameter with a 5-second default, ideally in the same internal settings object as the abort-thread starter from Issue 3.
  - Use a short budget (a few hundred milliseconds) in these four tests.
  - Express the timing assertions relative to the injected budget.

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

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending