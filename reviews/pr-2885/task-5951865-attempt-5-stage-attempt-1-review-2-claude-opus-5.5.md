---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 5
stage_attempt: 1
round: 2
timestamp: "2026-12-04T21:54:59Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "0a6de67b07d04e084e787aaec0ad78902ce8518454241b6c4a31e5beec17a044"
---

I found seven Low-severity issues and no blocker or correctness defect. The stated close invariants hold, and Content Understanding (CU) keeps its per-operation clients and deadlines without replaying requests. This review was read-only: I did not run builds or tests and relied on the validation results you supplied.

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-5-stage-attempt-1-review-2-claude-opus-5.5.md
- **Issues Found**: 7
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the repository conventions: AGENTS.md (supplied), `.github\skills\scala-code\SKILL.md` and `.github\skills\code-review\SKILL.md`.
- [x] Read the new `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` (1-64):
  - The MIT header is present.
  - The class is `private[ml]` with a `private[http]` constructor.
  - `watch` fires its callback once, claimed through `handle.cancel(false)` (26-29).
  - `withOwner` restores the previous owner in `finally` (57-63).
- [x] Read `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala` (1-343):
  - **Lock order:** locks are only taken parent before child, in the `cancel()` cascade (209). `attach` (139-142) runs without the child's monitor held. Child drains (261) do not take the child's `cleanupLock`. I found no lock-order inversion.
  - **Shared deadline:** `remaining` (257-260) counts from the earlier of the scope's drain start and this cleanup's start, so nested scopes share one bounded cleanup time.
  - **Immediate signal:** `cancel()` cascades to children (209) before any wait.
  - **Registration race:** `withRegisteredRequest` (130-137) adds the request before checking, so a request cannot miss the abort snapshot.
- [x] Read `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala` (50-96). The owner is captured once (83) and passed to each future through `withOwner` (61-71, 92).
- [x] Confirmed the CU invariants in `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala`:
  - Separate `claimed` and `expired` flags (115-147) mean owner cancellation is no longer reported as an expired deadline.
  - `release` calls `releaseConnection` only if it wins the claim (143).
  - `DeadlineControl.schedule(request, budget.remainingMs)` (350) and the per-operation `withClient` are unchanged.
  - The synchronous `checkInterrupted()` before `client.execute` (356) covers the watch's new 50 ms initial delay.
  - New tests cover this: `ContentUnderstandingSubmissionSuite.scala` 37-109 and `ContentUnderstandingThrottlingSuite.scala` 30-49.
- [x] Searched for callers across the core, cognitive, lightgbm, vw, deep-learning and opencv `src` trees:
  - `isTaskCancelled` and `currentTaskContext` are only defined in `Clients.scala` 51-56 and only used in `VerifyClients.scala` 161, 260 and 262.
  - The hand-written Python sources reference none of these names.
  - `build.sbt` and `project` have no binary-compatibility (MiMa) configuration.
- [x] Traced the production entry points:
  - CU runs through `HTTPTransformer.transform`, so its owner is the Spark task.
  - The bounded `Scope` is reached only through `transformCancellable` (`HTTPTransformer.scala` 125-126, 146) and `HTTPClients.scala` 85-90, used by AIPrompt with `HandlingUtils.bounded`, which registers requests through `withRequest` (`HTTPClients.scala` 637).
  - All `CancellableRequests.check()` calls (`HTTPClients.scala` 133, 207, 342, 348, 366, 631, 643) are on the bounded path (127, 347), so default handlers are unaffected.
  - I found no `addTaskCompletionListener` in the core `http` or `stages` packages or in the OpenAI package other than the new one at `CancellableRequests.scala` 147.
- [x] Checked conventions:
  - No public stage, param or serialized-shape changes; `Deadline` is `private[contentunderstanding]`.
  - No RDD use and no edits under `target\`.
  - Spark-internal access stays in the `org.apache.spark` test helper. `core\src\test\scala\org\apache\spark\TaskContextTestSupport.scala` `ControlledContext` extends `TaskContextImpl`, so `complete()` runs Spark's real completion-listener path.
- [x] Checked CI and test placement:
  - `pipeline.yaml` legs: `contentunderstanding` (1015-1016), `io1` with `FLAKY` (1075-1077), and `misc` (1118-1142), which includes `VerifyClients` at 1128.
  - The Unit Test task retry is at 1156 and the in-script `FLAKY` retry at 1168-1169.
  - `scalastyle-test-config.xml` 3-4 sets `maxFileLength` to 800; `ContentUnderstandingSubmissionSuite.scala` is now 799 lines.
- [x] Checked the docs: `docs\Explore Algorithms\AI Services\Content Understanding.md` 414-421 and 583 still describe production behavior accurately (owning Spark task cancellation, best-effort aborts).
- [x] Cited the validation evidence you supplied (JDK 11 style checks and main/test compiles passed; 63 core, 29 submission, 3 deadline, 2 replay and 1 throttling tests passed). I did not rerun it.
- [ ] I did not run any build or test; this lens is read-only and commands were prohibited.
- [ ] I intentionally did not read `reviews\pr-2885`, sibling reviews or prior review artifacts, to keep this review independent.

## Issues

### Issue 1: The drain mixes two interrupt policies, and root close now ignores an interrupt until the deadline
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 69, 91-105, 263-294 (also core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyBoundedRequests.scala 217-262, join at 249)
- **Description**: One `drain` treats a caller interrupt in two different ways across three waits:
  - The root abort wait (281-287) stops on interrupt and interrupts the abort thread.
  - The nested abort wait (271-280) keeps retrying through `cleanup.await` until the shared deadline.
  - The pool wait (290) also retries until the deadline, for root and nested scopes alike.

  Only the nested-abort rule has a comment (270). As a result, an interrupted root closer blocked in `pool.awaitTermination` now waits out the full 5 s drain budget instead of returning after recording the interrupt. The diff shows this: `consumer.join(5000)` became `consumer.join(10000)` in "cancellable HTTP preserves interruption while draining a worker after timeout". The root abort wait's early stop also saves little. It interrupts the abort thread, which can leave I/O-blocked workers stuck, and the pool wait then runs to the deadline anyway.
- **Risk**: A Spark task killed while closing a root scope, including through the new completion-listener close, can take up to 5 s longer to finish. With no single stated rule, later edits can change interrupt behavior by accident, as happened here for the root pool wait. The test name still says the drain "preserves interruption", but it now waits through it.
- **Suggested Fix**: Pick one documented policy.
  - If the drain is meant to be bounded but not interruptible, say so on `drain`, explain why the root abort wait may stop early, and make the affected test assert the 5 s bound by name.
  - Otherwise, retry on interrupt only when `owner` is a `Scope`, restore the root pool wait's prompt return, and revert the 10000 ms join.

### Issue 2: `Scope` behavior is selected with type tests instead of `RequestCancellation` hooks
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 57-58, 126-137, 144-145, 240-241, 269-271
- **Description**: `Scope` extends `RequestCancellation` and overrides `isCancelled` and `canCancel` polymorphically. Its other behavior is chosen by matching on the private subclass:
  - request registration (`case scope: Scope`, 57-58);
  - child attachment (144-145);
  - child detachment (240-241);
  - the nested abort-wait policy (269-271).

  `withRegisteredRequest` (130-137) also calls the shared `check()`, which reads the thread-local owner, instead of `this.isCancelled` or `checkTask()`. That is correct today only because its one caller got `scope` from that same thread-local. It also drops the Spark kill reason that `checkTask()` keeps.
- **Risk**: Every new owner kind needs four match sites updated, and the compiler will not catch a missed one. A method on `Scope` that depends on hidden thread-local state is easy to misuse. These type tests also leave `RequestCancellation` a read-only token for other modules (see Issue 6).
- **Suggested Fix**: Move these variation points onto `RequestCancellation` as `private[http]` hooks, for example `register(request): AutoCloseable`, `adopt(child)`/`release(child)` and `isNested`. Give them no-op or default base implementations and override them in `Scope`. Have `withRegisteredRequest` check `this` through `checkTask()`.

### Issue 3: Converting cancellation into an exception is duplicated in four places with different order, types and messages
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: CancellableRequests.scala 43-54 and 157-166; Clients.scala 58-71; ContentUnderstandingProtocol.scala 250-257
- **Description**: Four helpers turn the same `RequestCancellation` state into exceptions:
  - `CancellableRequests.check` checks the thread interrupt first, then the owner, and throws `CancellationException("HTTP request canceled")`.
  - `Scope.checkTask` checks the thread first, then throws `TaskKilledException(reason)` for a killed task or `CancellationException` otherwise.
  - `AsyncClient.check` checks only the owner and throws `CancellationException("The request owner was cancelled.")`. `withOwner` maps `InterruptedException` to a third message.
  - CU `checkInterrupted` checks the owner first, then the thread.

  The message "The request owner was cancelled." is copied between core and cognitive, the spellings "canceled" and "cancelled" are mixed, and only `checkTask` keeps the Spark kill reason.
- **Risk**: There is no single order or exception contract. When a thread is interrupted and its owner is also cancelled, CU and `CancellableRequests` throw different exception types. Error messages differ by path, and any future owner rule (for example, a reason for taskless scopes) must be repeated in every copy.
- **Suggested Fix**: Add one `private[ml]` helper, for example `RequestCancellation.throwIfCancelled(owner, interruptFirst)`, that keeps the kill reason. Delegate all four sites to it, keep a CU-specific message only if CU's contract needs one, and use one spelling.

### Issue 4: The retained `AsyncClient` accessors have a misleading name and only test callers
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala
- **Line(s)**: Clients.scala 50-56; VerifyClients.scala 161, 260, 262
- **Description**: `currentTaskContext` and `isTaskCancelled` are now one-line aliases for `RequestCancellation.current.task` and `RequestCancellation.isCancelled`, marked "Compatibility accessor". No production code in any module's `src` tree calls them; only the new `VerifyClients` tests do. `isTaskCancelled` also changed meaning: it now returns true for a closed scope that has no Spark task, which its name no longer describes.
- **Risk**: The same concept now has two names, and new code may pick the misleading alias. Tests that go through the alias do not exercise the API that production code uses.
- **Suggested Fix**: `private[ml]` members compile to public JVM methods, so keeping them is defensible under the AGENTS.md signature rule. If you keep them:
  - add `@deprecated("Use RequestCancellation", ...)`, matching the repository's migration pattern (for example, `OpenAI.scala` 212-230);
  - describe the wider meaning in the doc comment;
  - point `VerifyClients` 161, 260 and 262 at `RequestCancellation` directly.

  Otherwise, remove them in an approved follow-up.

### Issue 5: Timing-heavy cancellation tests are placed in suites that don't follow the existing pattern
- **Severity**: Low
- **File**: core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala
- **Line(s)**: VerifyClients.scala 156-456 (especially 319-349 and 426-456); ContentUnderstandingSubmissionSuite.scala 37-109 (file now 799 lines); pipeline.yaml 1075-1077, 1118-1142, 1156, 1168-1169; scalastyle-test-config.xml 3-4
- **Description**: The existing scope and abort timing suites (`VerifyCancellableRequests`, `VerifyBoundedRequests`) live in `io.split1`, which runs on the `io1` leg with `FLAKY: "true"`.
  - The 11 new owner and scope tests went into `VerifyClients` instead. It is a fast unit suite on the non-FLAKY `misc` leg, which also gates the param, logging, fabric, search and speech suites.
  - Two of these tests run to the 5 s drain deadline on purpose and assert wall-clock limits: `signalled.await(3 s)` at 339, `< 8.seconds` at 343 and `interrupted.await(2 s)` at 450. Others poll thread stack traces inside 2 s windows.
  - Separately, `ContentUnderstandingSubmissionSuite` grew to 799 lines against a scalastyle limit of 800.
- **Risk**: A timing flake under coverage instrumentation fails the `misc` leg, which gets only the task-level retry, not the `FLAKY` in-script retry. The next CU submission test will fail scalastyle for an unrelated reason.
- **Suggested Fix**:
  - Keep the pure unit tests in `VerifyClients` (owner restore, one-shot watch, attachment rejection).
  - Move the deadline and drain tests to `io.split1`, nesting the public `sendCancellableRequestsWithContext` the way the CU bounded-scope test already does. This needs no `pipeline.yaml` change.
  - Move the new CU cancellation tests into a dedicated `ContentUnderstandingCancellationSuite` in the same package, which the `contentunderstanding` leg already covers by package wildcard.

### Issue 6: Work propagated to other modules gets a weaker cancellation contract than HTTP-package requests
- **Severity**: Low
- **File**: cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala
- **Line(s)**: ContentUnderstandingProtocol.scala 121-137 (watch 132-135); CancellableRequests.scala 56-63, 204-230, 290-294; ContentUnderstandingSubmissionSuite.scala 57-88 (close 83, wait 84); VerifyClients.scala 216-243 (contrast)
- **Description**: `RequestCancellation` reaches any module through `AsyncClient` and `withOwner`. But only HTTP-package code can join a scope's abort set, because `withRequest` is `private[http]` and `Scope` is reached by downcast (Issue 2). That gives two contracts under one owner:
  - A request registered through `withRequest`, even on an async worker, is aborted before `close()` returns (`VerifyClients` 237-238).
  - A CU request is aborted only by its own 50 ms polling watch, after `close()` has already returned with quiescence reported as confirmed.

  The new CU test encodes this: it calls `pending.close()` (83) and then waits up to 5 s for the handler to finish (84). No production path runs CU or `AsyncClient` under a bounded scope today, so this is latent.
- **Risk**: A future caller that runs CU, or another module's client, under `transformCancellable` will treat `close()` as proof that nothing is still on the wire. In fact, CU sockets can stay open for one poll interval, or longer if the abort stalls. The invariant "close signals nested scopes immediately" holds for scopes but not for propagated requests, and the API does not say so.
- **Suggested Fix**: Expose a `private[ml]` registration hook on `RequestCancellation` (the same hook as in Issue 2) so `DeadlineControl.schedule` can register its request with the owner. `Scope.cancel()` would then abort it immediately, while CU's `claimed` compare-and-set still decides who calls `releaseConnection`. Alternatively, document on `RequestCancellation` and `Scope.close` that propagated work outside the HTTP package is only signalled by polling and is not covered by the quiescence check.

### Issue 7: A cleanup failure in the new root-scope completion listener fails an otherwise successful Spark task
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 144-147, 215-217, 232-247, 263-268, 275-279, 290-294
- **Description**: Root scopes now register `addTaskCompletionListener(_ => close())` (147). This fixes a real leak: the base `HTTPTransformer.transformRequests` (128-154) registered no listener, so early termination (`show`, `take`, `limit`) left the fixed thread pool and in-flight requests open.
  - However, `close()` keeps the strict contract meant for consumers. `Drain.finish()` rethrows the first drain failure: `IllegalStateException` ("abort did not stop") or `IllegalArgumentException` ("workers did not stop").
  - On the success path, Spark's `TaskContextImpl.markTaskCompleted(None)` collects listener exceptions into a `TaskCompletionListenerException`, which fails the task.
  - `ControlledContext` makes this testable, but no test covers a listener close that fails.
- **Risk**: Consider an early-terminated task that otherwise succeeded, where an abort stalls past the 5 s budget (for example, a blocking SSL close). Spark now fails that task with a listener error and retries it. The retry resends that partition's requests, which for AIPrompt means duplicate billed LLM calls. Before this change, the same case leaked resources but did not fail the task. Elsewhere, `cancel()` treats background cleanup as best-effort and only logs abort failures (215-217).
- **Suggested Fix**: Make the lifecycle close best-effort, for example `_ => try close() catch { case e: Exception => logWarning(...) }`; `Drain.finish()` already restores the interrupt flag. Keep strict exceptions for an explicit consumer `close()`. Add a `ControlledContext` test where an uncooperative abort outlives the drain and `context.complete()` does not throw. If failing the task is intended, document that on the listener.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: Pending driving-agent triage of the drain interrupt policy.
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: Pending driving-agent triage; may be combined with the Issue 6 hook.
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: Pending driving-agent triage of a single cancellation helper.
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: Pending decision to deprecate or remove the compatibility accessors.
- **How verified**: pending

### Issue 5
- **Status**: Open
- **What changed**: pending
- **Why**: Pending driving-agent triage of test placement and suite size.
- **How verified**: pending

### Issue 6
- **Status**: Open
- **What changed**: pending
- **Why**: Pending decision to add a registration hook or document the contract.
- **How verified**: pending

### Issue 7
- **Status**: Open
- **What changed**: pending
- **Why**: Pending decision on the failure policy for the completion-listener close.
- **How verified**: pending