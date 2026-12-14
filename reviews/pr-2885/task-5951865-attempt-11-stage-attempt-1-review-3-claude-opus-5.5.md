---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 11
stage_attempt: 1
round: 3
timestamp: "2026-12-07T17:49:30Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "478f9d62d6ab39f765578e2b5e343d4f4143cbfe212bbb3c3ec2884f34ebb1dc"
---

## Review Summary
- **Round**: 3
- **Theme**: Edge cases & robustness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-11-stage-attempt-1-review-3-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Who cleans up a CU request.** In `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala` lines 116-148, three paths can clean up a request: the deadline runnable, the owner-cancellation watch, and `release`. Each must first win `claimed.compareAndSet(false, true)`, so `abort()` and `releaseConnection()` can never both run. This removes the old race between the shared `fired` flag and `releaseConnection`.
  - Only the deadline sets `expired`, and it does so before calling `abort()`. As a result, `hasExpired` no longer reports owner cancellation as a timeout.
  - `release` cancels both scheduled futures. `DeadlineExecutor` uses `setRemoveOnCancelPolicy(true)` (line 73), so a cancelled long deadline does not keep the request entity in memory.
- [x] **Dispatch guard and no replay.** In the same file, lines 255-264 and 349-404:
  - The new `checkInterrupted()` at line 366 runs inside the `try`, after `DeadlineControl.schedule`. Cancellation during `toHTTPCore` or during a Fabric token refresh therefore throws before `client.execute`, and the `finally` still calls `release`.
  - In both the `UnknownHostException` and `IOException` handlers, `checkInterrupted(Some(error))` runs before any `WireResponse` is built. An aborted submission whose outcome is uncertain becomes a `CancellationException` with the transport error as its cause. It never becomes a retryable transport failure.
  - Nothing later turns that exception back into row data:
    - `rowHandler` (lines 670-689) catches only `ContentUnderstandingException`.
    - `ContentUnderstandingFabric.scala` line 111 and `HTTPClients.scala` line 364 rethrow `CancellationException`.
  - The CU waits keep watching for cancellation. `ContentUnderstandingBudget.pause` (lines 32-55) and the waits in `ContentUnderstandingDnsResolver.scala` (lines 43, 70, 132) call `checkInterrupted()` at least every 50 ms.
- [x] **Passing the owner between threads.** In `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`:
  - `watch` (lines 34-52) claims the callback by cancelling its own scheduled handle while holding the `Watch` monitor. This stays correct even if the scheduler runs the first tick during registration. `onCancel` then runs exactly once, outside that monitor.
  - `checkCancelled(cause)` (lines 75-81) builds a new exception before calling `initCause`.
  - `withOwner` (lines 83-89) restores or removes the `ThreadLocal` in `finally`, so global execution-context (EC) threads and pool threads do not keep a stale owner.
- [x] **Async admission and request registration.** In `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala` lines 137-161 and 248-261:
  - `withAsyncAdmission` admits work under the same monitor that `cancel()` uses. A queued future that starts after close is rejected, and `asyncStopped` counts down exactly when `closed && activeAsync == 0`.
  - Registration adds the request and then calls `check()`, while `cancel()` sets `cancelled` and then snapshots the requests. With that ordering, no request can slip past both.
  - `attach` checks the parent while holding the parent's monitor, so an owner that is already closed rejects new child scopes.
  - Children are cancelled in a `finally` block, so they are still cancelled when starting the abort thread fails.
- [x] **Lock order (no deadlock found).**
  - A parent close takes its `cleanupLock`, then its own monitor, then the child's monitor.
  - A child close takes its `cleanupLock`, then its own monitor.
  - A Scope monitor can lead to the `TaskContextImpl` monitor through `isCompleted`.
  - `observeCancellation` registers the task completion listener outside the Scope monitor (line 166). Spark on master and on the spark4.0 and spark4.1 ports runs completion listeners outside the context lock.
  - No code path takes these locks in the reverse order.
- [x] **Close finishes within a bounded time.** Covered by the `Drain` class (lines 68-110) and `close`/`drain` (lines 263-335):
  - Nested drains share the earliest start time, so an outer close reports failure within a single 5 s budget.
  - A child that fails to stop stays attached, and its parent re-checks it against a deadline that has already passed instead of starting a new one.
  - An interrupt during a wait is recorded and the wait is retried until the deadline. The thread's interrupt flag is restored in `finish()`.
  - Only failures other than interrupts mark cleanup as failed.
  - When an abort does not stop in time, a root scope interrupts it, while a child scope leaves that to its ancestor.
  - The `VerifyBoundedRequests.scala` changes are consistent with this: the join timeout was raised to 10000 and the expected suppressed-exception structure was updated.
- [x] **AsyncClient behaviour.** In `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala` lines 50-94:
  - The owner is captured once, then checked before each input is pulled and before each future is created.
  - `runWorker` converts `InterruptedException` into `CancellationException` and clears the interrupt flag on shared EC threads.
  - `core/src/main/scala/com/microsoft/azure/synapse/ml/core/utils/AsyncUtils.scala` lines 11-17 rethrows failures rather than emitting them as rows.
  - The broadened `isCompleted` check cannot reject legitimate work. The only task completion listeners in core and cognitive main code are `CancellableRequests.scala:166` and `BinaryFileFormat.scala:166`, and neither sends HTTP requests.
- [x] **Callers and regressions.**
  - Nothing still calls the deprecated `AsyncClient.currentTaskContext` or `isTaskCancelled`.
  - `Deadline(` is only constructed inside `DeadlineControl`.
  - No main or test code depends on the old cancellation messages.
  - The only production user of a bounded scope is AIPrompt, through `HandlingUtils.bounded`. It registers its requests through `withRequest` (`HTTPClients.scala` lines 625-650).
- [x] **New tests.**
  - The new CU tests in `ContentUnderstandingSubmissionSuite.scala` (lines 37-111) and `ContentUnderstandingThrottlingSuite.scala` (lines 34-140) would each fail without this change.
    - The request-construction test replaces `abort()` with a no-op, so only the new guard before `client.execute` can stop the dispatch.
    - The tests that close a scope with no Spark task rely on such scopes now being watchable.
  - The core tests in `VerifyClients.scala` (lines 158-580) cover:
    - rejecting admission after close;
    - the shared drain budget;
    - an interrupted child close racing a parent close;
    - rejecting attachment to a closed owner;
    - an outer close interrupting a nested abort.
  - Their timing margins look adequate, for example a drain of about 5 s against an 8 s bound.
- [x] **Edge cases considered and judged not to be defects of this change.**
  - **An `Error` thrown inside `cancel()` after `closed` is set.** In practice this needs a JVM-fatal out-of-memory error, and a later close still reports that the workers did not stop.
  - **Shared signal-failure exceptions re-recorded by both the parent and child drains.** This only adds duplicate suppressed entries, so it affects diagnostics only.
  - **CU watch aborts sharing the 4-thread `DeadlineExecutor`.** This was already true for Spark task owners, and no production path runs CU under a bounded scope.
  - **`hasNext` throwing after the owner is cancelled.** This is intended, and a test covers it.
- [x] **Validation came from the caller; I did not run it.** Main and test Scala style checks and compiles passed. 123 targeted tests passed, with none skipped or cancelled.
- [ ] **Behaviour before the change was not checked against git history.** I only had read-only view, grep and glob tools, so I inferred the old behaviour from the supplied diff hunks.