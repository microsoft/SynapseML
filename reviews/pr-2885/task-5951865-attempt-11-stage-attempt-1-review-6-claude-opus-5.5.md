---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 11
stage_attempt: 1
round: 6
timestamp: "2026-12-07T17:39:30Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "d45e78d843b14d6b0f1600594fb877a30029b0afb738158f9ae11287c3facddb"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-11-stage-attempt-1-review-6-claude-opus-5.5.md
- **Issues Found**: 5
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the post-change `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`, `CancellableRequests.scala` and `Clients.scala` in full and confirmed they match the supplied diff.
- [x] Traced CU production dispatch:
  - The path is `ContentUnderstanding.buildInternalTransformer` → `SimpleHTTPTransformer` → `AsyncHTTPClient`/`AsyncClient.runWorker`, running under a plain Spark-task owner.
  - `ContentUnderstandingProtocol.exchangeBeforeDeadline` (line 367) is the only `client.execute` site.
  - The new pre-dispatch `checkInterrupted()` at line 366 is not swallowed. The catch block only handles `ResponseTooLarge`, `UnknownHostException` and `IOException`, and `ContentUnderstandingFabricAuth.token` (`ContentUnderstandingFabric.scala` lines 107-114) rethrows `CancellationException`.
- [x] Checked the CU `DeadlineControl` split into `claimed` and `expired` (`ContentUnderstandingProtocol.scala` lines 116-148):
  - An abort caused by cancellation no longer reports `hasExpired`.
  - `release` takes the claim before calling `releaseConnection`.
  - Existing callers in `ContentUnderstandingConcurrencySuite.scala` (lines 564-609) only use `schedule`/`release`, so the removed `cancellation` default doesn't affect them.
- [x] Searched core, cognitive and the other modules for `currentTaskContext`, `isTaskCancelled`, "The owning Spark task has ended." and "HTTP request canceled". There are no remaining callers or assertions. The repo's `@deprecated` convention puts a release version in `since` (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAI.scala` lines 212-230).
- [x] Checked concurrency in `CancellableRequests.scala`:
  - Lock ordering is parent → child monitor, and the `Watch` lock is released before `onCancel` runs.
  - `withAsyncAdmission` and `cancel()` account for `asyncStopped` correctly.
  - The shared-deadline math in `drain` (lines 281-333) is sound.
  - No deadlock or unbounded wait found.
- [x] Checked performance:
  - The per-element `owner.checkCancelled()` in `AsyncClient.sendRequestsWithContext` and the per-exchange CU watch add only ThreadLocal, volatile or short-monitor reads. The CU watch now starts after 50 ms instead of 0, with the same 50 ms poll.
  - On the normal path, `close()` stays immediate because `cancel()` releases `asyncStopped` when `activeAsync == 0`.
  - Production `transformCancellable` and AIPrompt paths create no nested scopes or async admissions.
- [x] Confirmed `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyBoundedRequests.scala` lines 246-254 encode the new interrupted-close behaviour: close keeps draining after an interrupt, `join` was raised to 10 s, and the test now expects a suppressed `InterruptedException` under "workers did not stop".
- [x] Checked `build.sbt` (Scala 2.12.17, Spark 3.5.0). `scala.util.Using` is already imported in many main and test files, so the new test imports are consistent. `docs/Explore Algorithms/AI Services/Content Understanding.md` (lines 443-450, 743-748) is still accurate for task-owned cancellation.
- [ ] Test execution: not run, because this lens is read-only. I relied on the supplied validation evidence (style and compile passed; 123 targeted tests passed).

## Issues

### Issue 1: Deprecated compatibility accessors carry an empty `since`
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala
- **Line(s)**: 51, 56
- **Description**: Both `@deprecated` annotations pass `since = ""`. That is the annotation's default value and records no version. Elsewhere the repo puts the release in `since`, for example `@deprecated("Use setMaxCompletionTokens instead", "1.0.16")` in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAI.scala`. The search found no remaining callers of `currentTaskContext` or `isTaskCancelled`.
- **Risk**: Deprecation warnings and docs don't say when the shim was introduced, so maintainers can't tell when it's safe to remove. Writing `since = ""` explicitly looks deliberate but carries no information.
- **Suggested Fix**: Set `since` to the release that ships `RequestCancellation`, matching the `OpenAI.scala` style. Keep the shims unless removal is approved, because `private[ml]` members are public in JVM bytecode.

### Issue 2: Non-kill cancellations collapse into one message that hides what cancelled the request
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala
- **Line(s)**: 26-31, 75-81
- **Description**: Before this change, CU raised "The owning Spark task has ended." and bounded scopes raised "HTTP request canceled". Now one `cancellationException` covers several different sources, and all of them report "The request owner was cancelled.":
  - a Spark task that completed normally;
  - a bounded scope closed by exhaustion, timeout, failure or an explicit `close()`;
  - a cancellation cascading from a parent scope.

  Only Spark kills keep a specific message, the kill reason. `Scope` can't refine the text because `cancellationException` is `private` on the base class. Both CU `checkInterrupted` (`ContentUnderstandingProtocol.scala` lines 255-263) and `CancellableRequests.check()` now go through this path.
- **Risk**: Executor logs, causes and suppressed chains can't tell an abandoned or timed-out bounded iterator from a finished Spark task. Examples are CU async workers failing after a bounded close, and `TaskCompletionListenerException` chains. "Cancelled" is also misleading after a normal task completion, such as early termination from `limit`.
- **Suggested Fix**: Add an overridable `private[http] def cancellationMessage`:
  - In the base class, return the kill reason for a killed task, or "The owning Spark task has completed." for a completed one.
  - In `Scope`, return something like "The bounded HTTP request scope was closed." when its own `cancelled` flag is set, and otherwise defer to the owner.

  Existing tests only assert on kill reasons, so this is low-risk.

### Issue 3: Cancellation-signal and drain diagnostics don't identify the failing step or the outstanding work
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: 223-227, 253-258, 309-312, 329-332
- **Description**:
  - `signal` logs the same line, "HTTP cancellation signalling failed (<SimpleName>)", for four different steps: cancelling the watch, `pool.shutdownNow()`, starting the abort thread, and cancelling a child scope.
  - The most serious case is a failed abort-thread start, which leaves registered in-flight requests unaborted. It is wrapped as `IllegalStateException`, so the log only says "(IllegalStateException)".
  - When the CancellationMonitor triggers `cancel()` after a task kill, this warning is the only immediate trace until a later `close()` rethrows `signalFailures`.
  - The drain failure messages are inconsistent. The worker-pool message names the budget ("within 5 seconds"). The nested-abort and async-handler messages give neither the budget nor a count of outstanding work (`activeAsync`, or the number of requests being aborted).
- **Risk**: Stuck or hung tasks take longer to diagnose from executor logs, especially with nested scopes, where every level emits identical text.
- **Suggested Fix**:
  - Pass a step label to `signal`, for example `signal("abort-thread start") { ... }`, and include it in the warning. For the abort step, also log `activeRequests.size`.
  - Add `$DrainSeconds` and the `activeAsync` count (read under the scope lock) to the async-handler and nested-abort failure messages.

### Issue 4: Changed close() contract for bounded request iterators isn't documented where callers see it
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: HTTPClients.scala 84-90; CancellableRequests.scala 279-280, 337-345
- **Description**: After this refactor, `close()`:
  1. Waits for inherited async handlers and nested child scopes within one shared 5-second drain budget.
  2. Keeps waiting after the closing thread is interrupted, and restores the interrupt flag at the end. `VerifyBoundedRequests.scala` lines 246-254 now raises `join` to 10 s and expects "workers did not stop" with the `InterruptedException` suppressed. Previously, close returned promptly on interrupt.
  3. Throws `IllegalStateException` when it can't confirm quiescence.
  4. Leaves a child that failed to stop attached to its parent.

  Callers only see "Outside a Spark task, callers must close the iterator if they do not consume it fully." The details live in a private comment above `drain`. `mapWithAbortStarter` is a test seam (it injects abort-thread start failures), but it sits next to the production `map` with no doc comment.
- **Risk**: Future internal callers, such as AIPrompt, CU or new transformers, may assume `close()` returns promptly when interrupted or never throws. With uncooperative workers, a task kill can now take up to the drain budget, and that latency isn't documented.
- **Suggested Fix**: Add scaladoc to `CancellableRequests.map` and `sendCancellableRequestsWithContext` covering:
  - the shared drain budget;
  - how interrupts are handled during close;
  - the exception thrown when quiescence isn't confirmed;
  - inclusion of inherited async and child work.

  Also mark `mapWithAbortStarter` as test-only, for example "Visible for tests: lets suites simulate abort-thread start failure".

### Issue 5: `Drain.await` hides retry-through-interrupt semantics and shares a name with `Scope.await`
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala
- **Line(s)**: CancellableRequests.scala 95-109, 203-221; RequestCancellation.scala 15
- **Description**: `Drain.await(remaining)(action)` doesn't wait by itself. It reruns `action` after each `InterruptedException` while budget remains. That is the behaviour change behind the longer interrupted close in Issue 4. `Scope.await(future, started, timeout)` in the same file is a polling `get` with different semantics. Similarly, `canCancel` actually means "this owner has an observable cancellation source worth polling", but it reads as "this object can cancel something".
- **Risk**: Maintainers changing cleanup timing may assume the drain stops on interrupt, or confuse the two `await` helpers.
- **Suggested Fix**: Rename `Drain.await` to something like `retryThroughInterrupts` or `awaitUninterruptibly`. Consider renaming `canCancel` to `isCancellable` or `hasCancellationSource`. Both are `private[http]`, so there is no compatibility impact.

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

### Issue 5
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending