---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 5
stage_attempt: 1
round: 6
timestamp: "2026-12-04T21:53:15Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "64e2da6996aa758255b11eac091cd07482e77f20218282c4c76b8654378b3dcc"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-5-stage-attempt-1-review-6-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read in full and traced every caller of the new `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` (L10-64). Also read `Clients.scala` L50-96, `CancellableRequests.scala` L20-300, `ContentUnderstandingProtocol.scala` L115-147, L250-257 and L344-393, and `ContentUnderstandingLogging.scala` L38-40. All match the frozen diff.
- [x] **Nested scopes are signalled immediately and share one cleanup budget (holds):**
  - `Scope.cancel()` cancels every child under the parent's lock before `pool.shutdownNow()` (`CancellableRequests.scala` L204-210).
  - Child drains reuse one `Drain`, and `remaining` measures against a single `DrainNanos` from the earlier of the scope's first drain and the current cleanup (L250-261, L290).
  - Locks are always taken parent before child (`attach` L139-142, `cancel` L209). `Watch.run` releases its lock before `onCancel` (`RequestCancellation.scala` L26-30). I found no lock-order inversion.
- [x] **CU per-operation clients, deadlines and no replay (hold):**
  - Clients are still created per operation (`withClient` L396+), and the operation deadline is still `budget.remainingMs` (L350).
  - The deadline timer and the owner watch share one `claimed` compare-and-set, and only the timer sets `expired` (L121-136). Owner cancellation is therefore never reported as an expired deadline.
  - `release` calls `releaseConnection` only if it wins the claim (L139-146).
  - The new `checkInterrupted()` before dispatch (L356) covers the gap before the watch's 50 ms initial delay.
- [x] **No-replay tests:**
  - `ContentUnderstandingThrottlingSuite.scala` L30-49: one POST when the task completes during Retry-After.
  - `ContentUnderstandingSubmissionSuite.scala` L37-55: owner abort with no deadline expiry and no `releaseConnection`.
  - L57-89: one POST after a taskless bounded scope is closed.
  - L91-110: zero requests when cancellation happens during request construction.
- [x] **Performance and lifecycle:**
  - The static `RequestCancellation.isCancelled` (L49-55) allocates nothing.
  - Nested scopes no longer register task listeners or monitor polls (`CancellableRequests.scala` L144-145).
  - Grep shows `HTTPTransformer.scala` L146 is the only production caller of `sendCancellableRequestsWithContext`, so there is one root scope and one completion listener per partition, with no per-row growth.
  - The only other production `addTaskCompletionListener` (`BinaryFileFormat.scala` L166) closes a file reader and sends no HTTP.
  - The per-exchange CU watch on `DeadlineExecutor` existed before this diff.
- [x] **Docs:** `docs\Explore Algorithms\OpenAI\Unified AI prompting.md` L540-553 and `docs\Explore Algorithms\AI Services\Content Understanding.md` L413-421 match the root scope's shared 5 s cleanup and its interruption of the abort pass. Neither says that async-client futures are not awaited during cleanup (Issue 3).
- [x] Grep confirms that `AsyncClient.currentTaskContext` and `isTaskCancelled` are referenced only by `VerifyClients.scala` L161 and L260-262. `scala.util.Using` in SubmissionSuite has precedent under Scala 2.12.17 (`build.sbt` L34; `OpenAIPrompt.scala` L29).
- [ ] I did not run any tests (read-only plan). I rely on the supplied validation evidence: JDK 11 style checks and main/test compilation passed, and 63 core, 29 submission, 3 deadline, 2 replay and 1 throttling tests passed.

## Issues

### Issue 1: Cancellation exceptions drop owner context and the original I/O cause, and mix spellings
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala; cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala
- **Line(s)**: Clients.scala 58-59; CancellableRequests.scala 43-54, 157-166; ContentUnderstandingProtocol.scala 250-257, 371-373, 378-380
- **Description**: All owner cancellation now goes through `RequestCancellation`, but the resulting exceptions carry generic text.
  - `AsyncClient.check` and CU `checkInterrupted` throw "The request owner was cancelled."
  - `CancellableRequests.check` and the non-kill branch of `checkTask` throw "HTTP request canceled". Only `checkTask`, on the thread consuming results, keeps the Spark kill reason.
  - The CU message used to say "The owning Spark task has ended.", which was more specific, even though `RequestCancellation.task` still holds the task.
  - No message says whether a task kill, a normal task completion (for example a downstream `limit`) or a closed taskless scope caused it. None includes stage, partition or attempt IDs.
  - In the CU `UnknownHostException` and `IOException` handlers, `checkInterrupted()` runs after `request.abort()` and replaces the caught I/O error without `initCause`. That error was the evidence of how far the request got. The pattern predates this diff, but these lines were touched.
  - The new text spells "cancelled", while `CancellableRequests` keeps "canceled".
- **Risk**: Operators cannot tell whether an aborted HTTP or CU call came from a kill, a completion or an early consumer close. A log search for one spelling misses the other. Control flow is correct, so the impact is diagnostic only.
- **Suggested Fix**:
  - Add one factory to `RequestCancellation`, for example `cancellation(detail: String, cause: Throwable = null): CancellationException`.
  - Have it describe the owner: "scope closed", "task <attemptId> killed: <reason>" (via `TaskContextUtils.getKillReason`), or "task <attemptId> completed".
  - Call it from `AsyncClient.check`, `CancellableRequests.check`/`checkTask` and CU `checkInterrupted`.
  - In the CU handlers, pass the caught I/O error as the cause.
  - Standardize on one spelling.

### Issue 2: `RequestCancellation` has no documented contract, and its names no longer match its role as the request owner
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala; cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala; core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala
- **Line(s)**: RequestCancellation.scala 10-35 (comment L27), 43-47; Clients.scala 51-56; ContentUnderstandingProtocol.scala 116-118; VerifyClients.scala 161, 260-262
- **Description**:
  - **Missing contract.** The class is now shared by core and cognitive but has no class-level documentation. It should say:
    - which owner wins: a propagated `Active` owner, then the current `TaskContext`, then `Unowned`;
    - that task completion, not only interruption, now counts as cancellation. This widens `CancellableRequests` behavior: the old `Scope.isCancelled` and its watch checked only `isInterrupted()`;
    - that `canCancel` means "has an observable owner", which is why `Scope` returns true even without a task;
    - that `onCancel` runs at most once, on the scheduler thread.
  - **Naming.** Every caller treats the type as an owner (`owner: RequestCancellation`, `withOwner`, "request owner was cancelled"). A name like `RequestOwner` would fit, and because the class is `private[ml]`, renaming it is cheap now.
  - **Stale shims.** `AsyncClient.currentTaskContext` and `isTaskCancelled` have no production callers left. `isTaskCancelled` also returns true for a closed scope with no task, so its name is now wrong.
  - **Lock comment and binding.** The L27 comment does not give the real reasons for the lock. `handle` is written on the registering thread and read on the scheduler thread, and a poll that runs before `handle` is assigned sees `None` and waits for the next one. Inside `Watch.run`, `synchronized` locks the `Watch`, but the unqualified `isCancelled` calls the outer owner's method, which subclasses override. A reader can easily confuse the two.
  - **CU field names.** In `Deadline(future, …, cancellation)`, the deadline timer is called `future` and the owner watch is called `cancellation`.
- **Risk**: Maintainers may misuse `watch` (for example, by expecting a callback when there is no owner), treat `isTaskCancelled` as task-only, remove the lock as unnecessary, or mix up the two CU scheduled handles.
- **Suggested Fix**:
  - Add class Scaladoc covering owner precedence, completion counting as cancellation, `canCancel`, and the single-call callback thread.
  - Consider renaming the class to `RequestOwner`.
  - Delete the two `AsyncClient` shims and point `VerifyClients` at `RequestCancellation` (or rename the shim to `isOwnerCancelled`).
  - Reword the L27 comment and write `RequestCancellation.this.isCancelled` explicitly in `Watch.run`.
  - Rename `Deadline.future` and `cancellation` to something like `timer` and `ownerWatch`.

### Issue 3: Cleanup timing, interrupt and "quiescent" rules are undocumented, and the fixed 5 s budget slows tests and ties them to a private constant
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\HTTPClients.scala; cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala; core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala; core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyBoundedRequests.scala; cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingSubmissionSuite.scala
- **Line(s)**: CancellableRequests.scala 23-24, 67-106, 232-247, 249-295; HTTPClients.scala 85-89; ContentUnderstandingProtocol.scala 132-134, 356; VerifyClients.scala 339-343; VerifyBoundedRequests.scala 249; ContentUnderstandingSubmissionSuite.scala 70
- **Description**: `Drain` follows rules that are visible only by tracing the code:
  - Its constructor clears the closing thread's interrupt flag, and `finish()` restores it.
  - Waits for a nested scope's abort (L269-280) and for the worker pool (L290) keep retrying through interrupts until the shared budget runs out. The wait for the root scope's abort (L281-287) stops at the first interrupt.
  - An interrupt never marks cleanup as incomplete. "Quiescent" therefore means "bounded workers have stopped", not "the abort pass finished".
  - Cleanup does not wait for `AsyncClient` futures running on `ExecutionContext.global` under a `Scope`. They are told to cancel but not awaited, and only a test comment (SubmissionSuite L70) says so.
  - The code explains all of this with only one-line comments (L249, L270).
  - The duplicated "abort did not stop" messages (L267, L278) and the "workers did not stop" message (L293) give no scope depth or request or worker counts.
  - The new CU check before dispatch (L356) exists because the watch now first polls after 50 ms (L132-134), but no comment connects them.
  - `DrainSeconds` is private, so each test with uncooperative workers waits about 5 s. VerifyBoundedRequests had to raise a join timeout to 10 s, and VerifyClients hard-codes an 8 s limit derived from the hidden 5 s value.
- **Risk**:
  - A later change could quietly weaken these guarantees. For example, letting nested waits stop on interrupt would let parents detach children before they stop, and deleting L356 as redundant would reopen a 50 ms window in which a request can still be sent.
  - Callers may assume `close()` also waits for async-client work.
  - CI time grows with every new cleanup test, and the timing assertions break silently if the budget changes.
- **Suggested Fix**:
  - Add Scaladoc to `Drain` and `Scope.close`, plus a note on `sendCancellableRequestsWithContext`. Cover the shared deadline, how root and nested waits handle interrupts, what "quiescent" means, and that async futures are not awaited.
  - Add a one-line comment linking L356 to the watch's delayed first poll.
  - Include scope depth or request and worker counts in the cleanup failure messages.
  - Expose the cleanup budget as a `private[http]` parameter so tests can use about 500 ms and derive their limits from it.

### Issue 4: Owner-triggered cancellation leaves no log trail, and `watch` callback failures are silently dropped
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala; cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala
- **Line(s)**: RequestCancellation.scala 26-30; CancellableRequests.scala 150-152, 204-229 (L225-226); ContentUnderstandingProtocol.scala 133-135
- **Description**:
  - **Callback errors are dropped.** `Watch.run` cancels its own periodic task and then calls `onCancel`. If `onCancel` throws, the scheduler tries to record the error on a task that is already cancelled, so the error is discarded. Nothing logs, rethrows or retries it, even for a fatal `Error`.
  - **Misleading timeout.** For a root `Scope`, `onCancel` is `cancel()`, which saves `abortWork` (L225) before calling `thread.start()` (L226). If the thread cannot start (for example, `OutOfMemoryError: unable to create native thread`), the abort task never runs and in-flight requests are never aborted. The next `close()` waits the full 5 s and reports "HTTP request abort did not stop", which hides the real cause.
  - **No record of success.** A successful owner-triggered cancellation logs nothing; only failed per-request aborts are logged (L216-217). There is no record that in-flight HTTP or CU work was aborted because the task ended.
  - The pattern predates this diff, but `watch` now concentrates it for both modules, so it can be fixed in one place.
- **Risk**: Failures are rare, but when they happen the logs point to a cleanup timeout instead of the real error, and routine owner cancellations leave no trace. This worsens Issue 1.
- **Suggested Fix**:
  - Mix `Logging` into `RequestCancellation`, and in `Watch.run` wrap `onCancel` so non-fatal errors are logged as warnings and fatal errors are logged and rethrown.
  - In `Scope.cancel()`, record a thread-start failure on the scope so that `close()` rethrows it as the cause.
  - Log one info- or debug-level line per owner-triggered root cancellation, with the owner description and the number of active requests.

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