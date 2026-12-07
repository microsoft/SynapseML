---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 11
stage_attempt: 1
round: 5
timestamp: "2026-12-07T17:51:00Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "2ffce2541ba75b2e10d4aa9b0b1736ce246e94ab6ddb111bc17da88ef90864fe"
---

## Review Summary
- **Round**: 5
- **Theme**: Testing & coverage
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-11-stage-attempt-1-review-5-claude-opus-5.5.md
- **Issues Found**: 9
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read these post-change files in full and mapped each new branch either to a test or to one of the gaps below:
  - `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`
  - `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` (`check`, `withRequest`, `Drain`, `Scope`, `drain`, `map`/`mapWithAbortStarter`)
  - `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala` (deprecated shims, `runWorker`, `sendRequestsWithContext`)
- [x] Read these parts of `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala`: `DeadlineControl` (~116-147), `checkInterrupted` (~255-264) and `exchangeBeforeDeadline` (~350-404). Also read the `checkInterrupted` call sites in `ContentUnderstandingDnsResolver.scala` and `ContentUnderstandingBudget.scala`, and the logging change in `ContentUnderstandingLogging.scala`.
- [x] Traced every new or changed test against the new code:
  - Tests covered:
    - 16 new tests in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala` (~158-580).
    - 3 new tests in `ContentUnderstandingSubmissionSuite.scala` (~37-111).
    - 4 new tests in `ContentUnderstandingThrottlingSuite.scala` (~34-140).
    - The modified test in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyBoundedRequests.scala` (~217-265).
  - Assertion failures inside async handlers surface through `Await`/`ExecutionException`; nothing swallows them.
  - "task completion during Retry-After prevents a second submission" would also pass through the `TaskContext.get()` fallback, so it guards against regressions but does not prove the new path.
- [x] Checked the existing coverage the new tests rely on:
  - The root-scope abort-timeout and interrupted-wait paths are in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala`. Every `HandlingUtils.bounded` use there runs inside `sendCancellableRequestsWithContext`.
  - `Drain.record` precedence matches the updated VerifyBoundedRequests expectation.
  - Owner propagation into `ContentUnderstandingLogging` is covered at concurrency 1 and 2 by "shared-stop warnings identify connector categories and available task context" (SubmissionSuite ~417-440).
- [x] Grep results across every module's `src` tree:
  - Nothing still calls `AsyncClient.currentTaskContext` or `isTaskCancelled`.
  - No test asserts the old cancellation messages.
  - `transformCancellable` is used only by `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIPrompt.scala` (~607).
  - In production, `HandlingUtils.bounded` is used only as AIPrompt's `DefaultHandler` (~136).
- [x] Found the existing Spark-level cancellation regression tests for the refactored paths and compared them with the supplied validation breakdown:
  - `AIPromptCancellationSuite.scala` (~44-127)
  - `AIPromptPreflightSuite.scala` (~662-690)
  - `OpenAIPromptMultimodalRequestSuite.scala` (~468-530)
  - `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstanding.py` (`test_job_cancellation_stops_async_polling_and_blocked_responses`, ~313-432)
- [x] `ContentUnderstandingStub` records each request before replying, so the no-replay assertions on `server.requests` are reliable.
- [ ] Tests were not executed by this reviewer, because this lens is read-only. All build and test results come from the caller's evidence: main/test scalastyle and compile passed, and 123 targeted tests passed with 0 skipped (68 core, 49 submission/throttling, 3 deadline, 2 replay, 1 Fabric refresh).

## Issues

### Issue 1: Async admission after a scope closes is only tested sequentially, and no cancellation test uses an AsyncClient with concurrency of 2 or more
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: CancellableRequests.scala ~137-147, ~247-261; Clients.scala ~60-69, ~79-95; VerifyClients.scala ~158-340, ~515-525
- **Description**: The new promise that "closing a scope confirms inherited async work has stopped" depends on `Scope.withAsyncAdmission` taking the same lock as `cancel()`. That lock is what stops queued futures from entering after the drain has seen zero active workers. Current tests don't exercise this race:
  - **Only a sequential rejection test.** The single test that rejects admission is "a closed owner rejects attachment without consuming the child input". It calls `owner.withAsyncAdmission(...)` directly on an owner that is already closed.
  - **No queued Future.** No test creates a Future before `close()` whose `runWorker` body starts afterwards. "deferred async requests cannot start…" stops at the iterator's `hasNext` check, so no Future is ever created.
  - **Concurrency is always 1.** Every new AsyncClient cancellation test uses `TestAsyncClient(1, …)`, as do the CU tests (`AsyncHTTPClient(..., 1, ...)`). At concurrency 1, `AsyncUtils.bufferedAwaitSafe` creates each Future lazily and awaits it immediately. The `sliding(concurrency - 1)` prefetch path is never tested under cancellation, yet it is the path that creates Futures ahead of consumption and now calls `owner.checkCancelled()` inside `span`'s predicate.
  - **No way to hold a Future.** `sendRequestsWithContext` hard-codes `ExecutionContext.global`, so a test cannot keep a Future in the queued state.
- **Risk**: Several regressions would pass every current test:
  - moving `checkCancelled()` out of the synchronized block;
  - counting admission only after `action` starts;
  - letting prefetched Futures bypass `runWorker`.

  In each case a prefetched CU/HTTP request could be dispatched after `close()` reported success. That breaks both the "close confirms local inherited work has stopped" invariant and the rule that nothing is submitted after cancellation.
- **Suggested Fix**:
  1. Add a small `private[http]` seam for the worker execution context, for example `protected def workerContext: ExecutionContext = ExecutionContext.global`, that tests can override with a manually driven executor.
  2. Using that seam, queue a Future under a taskless scope, close the scope, and assert `close()` returns cleanly. Then run the queued task and assert that `sendRequestWithContext` never ran and the Future failed with `CancellationException`.
  3. Add `TestAsyncClient(2)` and `TestAsyncClient(3)` variants of the task-completion and scope-close tests. Assert both that a `CancellationException` surfaces and how many handlers started.

  If a seam is unwanted, a repeated stress test gives some protection without false failures: set a flag once `close()` returns and fail if any handler starts after it.

### Issue 2: The supplied validation leaves out the existing Spark-level cancellation regression tests for the refactored paths
- **Severity**: Medium
- **File**: cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptCancellationSuite.scala; cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/ai/AIPromptPreflightSuite.scala; cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/openai/OpenAIPromptMultimodalRequestSuite.scala; cognitive/src/test/python/synapsemltest/services/test_ContentUnderstanding.py
- **Line(s)**: AIPromptCancellationSuite.scala ~44-127; AIPromptPreflightSuite.scala ~662-690; OpenAIPromptMultimodalRequestSuite.scala ~468-530; test_ContentUnderstanding.py ~313-432
- **Description**: The new unit tests simulate cancellation with `TaskContextTestSupport.ControlledContext` and with taskless scopes. The only tests of the changed code under a real Spark scheduler are in suites this PR did not touch:
  - **Root-scope cancellation** now runs `RequestCancellation.watch` → `cancel()` and passes the kill reason through `checkTask`. `AIPromptCancellationSuite` runs this path with `interruptOnCancel = false`. It asserts that the watch stops the workers, that task completion did not supply the cancellation signal, and that the kill reason is kept.
  - **Bounded retry cancellation at concurrency 1 and 2**, including the `retryPause` → `CancellableRequests.check()` path, is covered by `AIPromptPreflightSuite`'s "Spark job cancellation stops bounded retry workers…".
  - **The CU `DeadlineControl` watch on AsyncHTTPClient workers**, whose owner `runWorker` now propagates, runs under real job-group cancellation only in the Python CU test at `setConcurrency(2)`.

  The supplied breakdown (68 core, 49 submission/throttling, 3 deadline, 2 replay, 1 Fabric refresh) lists no AIPrompt or OpenAI cancellation suite and no Python test. It also doesn't show whether the normal async path at concurrency above 1 (for example `SimpleHTTPTransformerSuite` ~191) was run.
- **Risk**: A real executor differs from `ControlledContext` in ways that matter here: how kills are delivered, `interruptOnCancel = false`, how the kill reason is looked up, monitor-thread scheduling, and workers on the global execution context. A regression in any of these would only show up in post-push CI or in production, after the pre-commit pass was declared clean.
- **Suggested Fix**: Before sign-off, run and record the results of these tests, with pass counts and zero skipped:
  - the cancellation tests in `*AIPromptCancellationSuite`, `*AIPromptPreflightSuite` and `*OpenAIPromptMultimodalRequestSuite` (cognitive);
  - `*SimpleHTTPTransformerSuite` and `*HTTPTransformerSuite` (core);
  - the CU job-cancellation test in `test_ContentUnderstanding.py`, after codegen and packaging.

  Otherwise, state explicitly that these runs are deferred to the full pipeline.

### Issue 3: No test asserts that a cleanly closed child scope is detached from its parent
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: CancellableRequests.scala ~158-161, ~263-277; VerifyClients.scala ~527-547
- **Description**: "a child that fails to stop stays attached…" covers the failure branch, where the child stays attached. Nothing covers the success branch: `children.clear()` and `parent.children.remove(this)` after a clean close. Every nested test closes the inner and outer scopes in `finally` blocks without looking at the parent's child set.
- **Risk**: If detachment regresses, a long-lived root scope keeps every nested `CancellableRequests.map` scope from the partition until the root closes. Each retained scope holds a pool reference, a request set and latches, and the root's close then re-drains all of them. No test would fail.
- **Suggested Fix**: Expose a child count to tests, for example as `private[http]`. In a nested test, assert it is 1 while the inner scope is open, 0 after `inner.close()` succeeds, and still 1 after an inner close fails (complementing ~527-547).

### Issue 4: The DeadlineControl tests never let the deadline and the cancellation watch compete, and two assertions are weak
- **Severity**: Low
- **File**: cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingSubmissionSuite.scala
- **Line(s)**: ~37-56, ~57-77, ~107 (code under test: ContentUnderstandingProtocol.scala ~116-147)
- **Description**: The change split `fired` into `claimed` and `expired` so that exactly one party aborts the request and a cancellation is never reported as a deadline expiry. The tests don't fully exercise this:
  - **One claimer at a time.** Each scenario lets only one party claim the request: the watch with a 1-minute deadline, the deadline while the task is still running, or the release itself. No test has the deadline fire after the watch has already claimed, or any concurrent firing.
  - **Double aborts are invisible.** `aborted` is a `CountDownLatch(1)`, so a second `abort()` call can't be detected.
  - **Misleading failure message.** At ~107, `finished.future.value.get.get` turns a promise that hasn't completed into a `NoSuchElementException` inside `intercept[CancellationException]`. The test still fails, but the message hides the real cause: `close()` returned before the CU worker stopped.
- **Risk**: A regression that sets `expired` or aborts outside the compare-and-set would pass, even though it misreports cancelled operations as expired and aborts twice. Moving `expired.set(true)` ahead of `compareAndSet` is one example. The key "waits for in-flight submission" failure would also be hard to diagnose.
- **Suggested Fix**:
  1. Count `abort()` calls with an `AtomicInteger`.
  2. Add a case that completes the task and schedules the deadline slightly longer than `CancellationPollMs`. Wait for the watch to abort and then for `deadline.future.isDone`. Assert exactly one abort, `!hasExpired(budget)`, and no `releaseConnection`.
  3. At ~107, assert `finished.isCompleted` with a clue message before unwrapping.

### Issue 5: The CU transport branches that keep the original cause on cancellation and interruption are untested
- **Severity**: Low
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala
- **Line(s)**: ~257-264, ~381-386, ~388-390
- **Description**: `checkInterrupted(Some(error))` now attaches the transport failure as the cause, both on the `CancellationException` from `RequestCancellation.checkCancelled(cause)` and on the `InterruptedException` via `initCause`. The only case with an asserted cause is an IOException combined with cancellation (SubmissionSuite ~107). Two branches are never reached:
  - **`UnknownHostException` with cancellation.** Nothing cancels the request during DNS resolution.
  - **`InterruptedException` with a cause.** This needs an interrupted thread plus an `IOException` that is not an `InterruptedIOException`. `ContentUnderstandingSuite`'s "interruption stops requests…" (~437) interrupts the thread before dispatch, so it hits a check that has no cause.
- **Risk**: The diagnostic cause, and the ordering in the DNS branch (the `CancellationException` comes before the diagnostic), can regress silently. Reverting either branch to `checkInterrupted()` would drop the transport cause from task-failure reports without any test noticing.
- **Suggested Fix**: Call `ContentUnderstandingProtocol.exchange`, as the Throttling tests already do, with two custom clients:
  1. **DNS case.** Build the client with `HttpClients.custom().setDnsResolver(r).build()`, where `r` completes a `ControlledContext` and then throws `UnknownHostException` for a URL with a hostname. Assert a `CancellationException` whose cause is that exception, and that `server.requests` is empty. Don't use `BudgetedDnsResolver` here: its own polling makes the outcome depend on timing.
  2. **Interrupt case.** Use a client whose `execute` sets the thread's interrupt flag and throws `java.net.SocketException`. Assert an `InterruptedException` whose cause is that exception and that the interrupt flag is preserved, then clear the flag in `finally`.

### Issue 6: `CancellableRequests.check()` outside a bounded scope is tested only directly, not at the HandlingUtils call sites
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/HTTPClients.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: HTTPClients.scala ~133, ~207, ~342-366, ~631-646; VerifyClients.scala ~341-363
- **Description**: `check()` now delegates to `RequestCancellation.checkCancelled()`. That call finds a propagated owner, such as the task owner that `AsyncClient.runWorker` installs on global-pool workers, or falls back to `TaskContext.get()`. As a result, four call sites can now throw `CancellationException` outside any `Scope`:
  - `retryPause`
  - the `IOException` fallback in `bufferAndClose`
  - `sendWithRetryPolicy`
  - `boundedWithFabricAuth`, whose post-retry `IOException` handler (~643-646) now throws instead of returning `null`

  Current coverage doesn't reach these call sites:
  - The only assertion calls `CancellableRequests.check()` directly (VerifyClients ~361).
  - Every `HandlingUtils.bounded` use in `VerifyCancellableRequests` runs inside `sendCancellableRequestsWithContext`.
  - VerifyBoundedRequests' "bounded policy propagates cancellation before performing HTTP" (~644) covers only thread interruption.
- **Risk**: If one of these call sites stops consulting the owner, work whose task has ended or whose owner was cancelled could keep retrying, or return a misleading `null` transport failure, with no test failing. Examples are a catch-all that maps `CancellationException` to `null`, or a revert to a scope-only check.
- **Suggested Fix**: Add two tests to VerifyBoundedRequests that reuse its `client(...)` stub:
  1. Run `HandlingUtils.bounded(0, 0)` under `TaskContextTestSupport.withContext(ctx)` with no scope. Have the stub complete `ctx` and then throw `IOException`. Assert a `CancellationException` and exactly one send.
  2. Run the same handler through an `AsyncHTTPClient` on a completed task, and assert that no retry is sent.

### Issue 7: The fixed 5-second drain budget makes the new deadline tests slow and timing-sensitive
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyBoundedRequests.scala
- **Line(s)**: CancellableRequests.scala ~23-24; VerifyClients.scala ~313-340, ~416-449, ~527-547, ~549-580; VerifyBoundedRequests.scala ~217-265
- **Description**: `DrainSeconds = 5` is a private constant. Every test that proves a "did not stop" or "abort did not stop" branch has to wait out the full budget, which adds roughly 20–25 seconds of wall time. Some tests also assert wall-clock bounds tied to that budget, leaving only about 3 seconds of headroom on shared CI agents:
  - ~416-449: `Await.result(close, 8.seconds)` with `< 8.seconds`, and `signalled.await(3s)`.
  - ~542: `< 3.seconds` for the parent close.
- **Risk**: The suite is slower and can flake on a loaded agent. Any later change to the production budget forces every timing assertion to be retuned.
- **Suggested Fix**: Pass the drain budget through the existing `mapWithAbortStarter` seam, for example as a `drainNanos` parameter that defaults to `DrainNanos`. Tests can then use about 500 ms and assert bounds relative to that budget.

### Issue 8: The watch's deliver-once contract and its inline-registration branch are only weakly tested
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: RequestCancellation.scala ~34-52; VerifyClients.scala ~247-264
- **Description**: "a cancellation watch stops polling before delivering the callback" checks that the handle is cancelled while the one delivery is blocked. It can't catch a second delivery: `scheduleWithFixedDelay` never overlaps runs, and the scheduler is shut down afterwards. Two other paths are also untested:
  - **Inline registration.** The code explicitly comments on a scheduler that runs `run` inline during `start()`, while `handle` is still `None`, so that the next tick has to claim. No test covers it.
  - **No cancellation possible.** The `canCancel == false` → `None` path is exercised only indirectly.
- **Risk**: Low today, because both production callbacks are idempotent: Scope's `cancel()` checks `closed`, and DeadlineControl uses a compare-and-set. But `watch` is a reusable `private[ml]` building block, and no test enforces its "observe cancellation once" contract.
- **Suggested Fix**:
  1. Count callback invocations, release the callback immediately, wait several poll periods, and assert exactly one.
  2. Add a stub `ScheduledExecutorService` whose `scheduleWithFixedDelay` runs the task inline before returning. Assert there is no delivery until a later manual tick, and then exactly one.
  3. Assert that `new RequestCancellation(None).watch(...)` returns `None`.

### Issue 9: The deprecated `AsyncClient` forwarders have no callers, no tests and an empty `since`
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala
- **Line(s)**: ~51-58
- **Description**: `currentTaskContext` and `isTaskCancelled` are kept as `@deprecated(..., since = "")` forwarders scoped `private[ml]`. A grep of every module's `src` tree finds no callers. Their meaning has also changed: `isTaskCancelled` now also reports cancellation of a propagated taskless scope, not only task end. No test pins that.
- **Risk**: This is untested code with undocumented compatibility meaning, and an empty `since` makes the deprecation impossible to track. If the forwarders are meant to keep separately built modules binary-compatible, nothing checks that they do.
- **Suggested Fix**: Pick one:
  - Keep them, set `since` to the next release version, and add one test that pins the new meaning (true under a closed taskless scope, false on a thread with no owner).
  - Remove them, given no in-repo callers. Get explicit approval first, because `private[ml]` members are public in the JVM bytecode.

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

### Issue 6
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 7
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 8
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending

### Issue 9
- **Status**: Open
- **What changed**: pending
- **Why**: pending
- **How verified**: pending