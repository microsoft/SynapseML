---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 6
stage_attempt: 1
round: 6
timestamp: "2026-12-07T03:04:58Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "3b9c1aeef9524b02b5a0732649d9d2a94c2b1dccdeda6742a84942439538bc08"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-6-stage-attempt-1-review-6-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the changed core sources in full. `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` (lines 1–67). `CancellableRequests.scala`: `check`/`withRequest` 44–64, `Drain` 68–107, `Scope` 109–317 (`runAsync` 133–143, `checkTask` 172–181, `cancel` 219, `close` 248–263, `drain` 265–316). `Clients.scala`: `AsyncClient` object 50–72, `sendRequestsWithContext` 81–96.
- [x] Read the changed CU sources. `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala`: `DeadlineControl` 116–147 (`claimed`/`expired` split, owner watch at 134, `release` 140), `checkInterrupted` 255–262, the new check before dispatch at 364. Also `ContentUnderstandingLogging.scala` line 38 and `ContentUnderstandingBudget.scala` (`CancellationPollMs`).
- [x] Read the new and changed tests: `ContentUnderstandingSubmissionSuite.scala`, `ContentUnderstandingThrottlingSuite.scala` and `TaskContextTestSupport.scala`. `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala`: `intercept[IllegalArgumentException]` at 266 and 372. `core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyBoundedRequests.scala` 222–256: `consumer.join(10000)` at 249, suppressed `InterruptedException` asserted at 251. `VerifyCancellableRequests.scala` 290–360 and 650–672.
- [x] Traced callers and checked the migration. I searched `core\src` and `cognitive\src` for `AsyncClient.currentTaskContext`, `AsyncClient.isTaskCancelled`, `RequestCancellation` and `CancellableRequests.`; production uses were all migrated.
  - The remaining compatibility accessors (`Clients.scala` 51–56) are documented.
  - Root bounded scopes are created only once per partition, through `HTTPTransformer.scala` 146 → `HTTPClients.scala` 85–89.
  - The only `addTaskCompletionListener` in `io.http` is at `CancellableRequests.scala` 162, so listener and watch registration does not build up per row.
- [x] Checked who consumes the exception type for Issue 2. I searched `core\src\main` and `cognitive\src\main` for `case …: IllegalArgumentException`: 22 matches in 14 files. The ones on request paths (`AIPrompt.scala` 163 and 495, `ContentUnderstanding.scala` 331, `ContentUnderstandingProtocol.scala` 771) wrap template, row or operation-location validation, not `Scope.close`. Nothing currently reports this failure as a user-input error.
- [x] Docs are still accurate. `docs\Explore Algorithms\AI Services\Content Understanding.md` 438–450 still matches the code: the `Retry-After` wait stays cancellable, cancelling the owning task stops work, already-accepted operations are not cancelled, and the DNS worker caveat holds. A search of `docs`, `core\src` and `cognitive\src` finds no remaining reference to the removed message "The owning Spark task has ended.".
- [x] Performance review, no finding. The costs below are negligible next to HTTP latency:
  - `RequestCancellation.current` allocates one small object per request.
  - The CU owner watch is one 50 ms fixed-delay task per in-flight request on `DeadlineExecutor`, cancelled in `release`.
  - The root scope watch polls every 100 ms on `CancellationMonitor`.
  - `Scope.runAsync` takes the `Scope` monitor twice per async request.
- [x] Lock-ordering check. `build.sbt` line 31 sets Spark 3.5.0, and the branch skill lists master, spark4.0 and spark4.1 as active targets. These Spark versions call completion listeners without holding the `TaskContext` monitor, so taking the `Scope` monitor and then `TaskContext.isCompleted` cannot deadlock. I dropped this candidate.
- [x] Read the supplied validation evidence as given; I did not run it. It reports 116 targeted tests passing (none skipped or cancelled) and main/test style and compilation passing. It also reports two negative controls: a blocked inherited handler escaped close without tracking, and exactly one POST reached loopback without the dispatch guard. The new tests' assertions match the behavior those results claim.
- [x] Independence: I did not open `reviews\pr-2885`, other reviewers' artifacts, session files or checkpoints. Searches stayed within `core\src`, `cognitive\src` and `docs`.
- [ ] Running the tests myself: not applicable. This lens is read-only, so I ran no commands.

## Issues

### Issue 1: How the drain handles interrupts, and what "quiescent" means, is undocumented
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: 68–107 (`Drain`: 70, 74, 76–83, 87–90, 92–106); 248–263 (`close`, quiescent branch 254–260); 288–290, 306, 311 (`cleanup.await` call sites)
- **Description**: Three behaviors here have no comment:
  - **Interrupts don't end the wait.** `Drain` clears the closer's interrupt flag when constructed (line 70) and again in `record` (77). On `InterruptedException`, `Drain.await` (92–106) records it and retries the same wait while the shared `DrainNanos` budget lasts. `finish()` (88) restores the flag at the end. In the base code, an interrupt during `pool.awaitTermination` ended the wait; now it doesn't shorten it. That is why `VerifyBoundedRequests.scala` 249 had to raise `consumer.join` to 10000 ms.
  - **`quiescent` (74) ignores interrupt-only failures**, because the interrupted wait was retried.
  - **A non-quiescent scope deliberately stays in its parent's `children`** (254–260), so ancestor drains wait on it again.

  The only comment in this area (265) is about lock independence.
- **Risk**:
  - An interrupted closer can block for up to `DrainSeconds` (5 s) behind an uncooperative worker, with nothing logged. In thread dumps this looks like a task that ignores its kill. Examples: a Spark kill that arrives while the task thread is in the completion-listener `close()`, or a notebook cancel of a driver-side bounded call.
  - Because the deferral is implicit, a maintainer may "fix" what looks like a swallowed interrupt by rethrowing early. Scopes would then report quiescence while workers still run, which the no-replay guarantee depends on never happening.
  - The runtime cost itself is bounded and small.
- **Suggested Fix**: Add short scaladoc to `Drain`, `Drain.await` and `Scope.close` stating:
  - interrupts are recorded and restored on exit but do not shorten the shared `DrainSeconds` wait;
  - `quiescent` excludes interrupt-only failures because each wait is retried;
  - non-quiescent scopes stay attached so ancestor drains wait on them again.

  Optionally, rename `await` to something like `awaitDeferringInterrupts`, and log a warning when an interrupted closer keeps waiting so the delay shows up in executor logs.

### Issue 2: The async quiescence failure throws IllegalArgumentException (via `require`)
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala; core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala
- **Line(s)**: CancellableRequests.scala 312–315 (new check), 307–310 (existing pool check), compare 282–283 and 294; VerifyClients.scala 266, 372
- **Description**: The new async-work check is `require(asyncStopped.getCount == 0L, ...)`, so it throws `IllegalArgumentException: requirement failed: Asynchronous HTTP request workers did not stop; ...`. This is a runtime state failure, not a bad argument. The same `drain` reports the equivalent abort failure as `IllegalStateException` (282, 294). The new tests also lock in the misleading type with `intercept[IllegalArgumentException]` (VerifyClients.scala 266, 372).
- **Risk**: Task failure reasons and driver stack traces will say `IllegalArgumentException: requirement failed`, which sends triage looking for a bad parameter instead of an uncooperative handler. Code or monitoring that wants to detect "quiescence not confirmed" has to match two unrelated exception types. The new tests would also make a later correction look like a regression. No production catch site currently turns this into a user-input error (see the evidence checklist), so the cost is in diagnosis.
- **Suggested Fix**: Throw `IllegalStateException` for the new check, for example `if (asyncStopped.getCount != 0L) throw new IllegalStateException("Asynchronous HTTP request workers did not stop; request quiescence is not confirmed")`. Ideally, change the adjacent existing pool check the same way for consistency. Change VerifyClients.scala 266 and 372 to `intercept[IllegalStateException]`. The `VerifyCancellableRequests.scala` assertions at 302, 355 and 668 match only on the message or on `Exception`, so they need no change.

### Issue 3: The names `runAsync` and the two `withOwner` methods hide the admission/drain contract
- **Severity**: Low
- **File**: core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: RequestCancellation.scala 10, 15–16, 60–66; Clients.scala 61–71, 92; CancellableRequests.scala 109–110, 133–143
- **Description**:
  - **`runAsync`:** `runAsync[T](action: => T): T` runs `action` synchronously on the caller's thread. In `Scope` it is an admission counter: it refuses work once the scope is cancelled, and it releases `asyncStopped` when the last admitted body exits. The name reads like `CompletableFuture.runAsync`, which hands work to another thread — the opposite of what this does.
  - **Two `withOwner` methods:** `AsyncClient.withOwner` (Clients.scala 61) sets the owner, checks it, admits the work through `runAsync`, and turns `InterruptedException` into `CancellationException`. `RequestCancellation.withOwner` (60–66) has the same name but only sets the thread-local.
  - **Type name vs. vocabulary:** the type is called `RequestCancellation`, but every parameter, comment and message calls it an "owner", e.g. `Scope(concurrency, owner: RequestCancellation) extends RequestCancellation(owner.task)`.
- **Risk**: A future async path in `io.http` could pass the owner along with `RequestCancellation.withOwner` (visible as `private[http]`) instead of the admitted helper. That work would silently escape `asyncStopped` tracking — the same "inherited handler escaped close" failure the supplied negative control shows. Nothing in the current names tells a maintainer which helper is safe.
- **Suggested Fix**:
  - Rename `runAsync` to something like `admitAsyncWork`, with a one-line doc: "runs `action` on the calling thread as admitted async work that `close()` drains".
  - Rename `AsyncClient.withOwner` to `runAdmitted`, or move it next to `RequestCancellation.withOwner` as `withAdmittedOwner`. Note on the plain `withOwner` that it does not register work for draining.
  - Consider renaming the type to `RequestOwner`. It is new and `private[ml]`, so now is the cheapest time.

### Issue 4: Cancellation messages lose the cause and use two spellings
- **Severity**: Low
- **File**: cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala; core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala
- **Line(s)**: ContentUnderstandingProtocol.scala 256–257; Clients.scala 59; CancellableRequests.scala 46, 53, 136, 172–181
- **Description**:
  - **Less specific text.** The CU message changed from "The owning Spark task has ended." to the generic "The request owner was cancelled.", and that exact text now appears in three places.
  - **The cause is lost.** `RequestCancellation.isCancelled` is true for three different events: a Spark kill, a normal or early task completion (for example a downstream `limit` ending the task), and a closed bounded scope. Only `Scope.checkTask` (176) reports the Spark kill reason.
  - **Two spellings.** The new text uses "cancelled", while nearby existing messages in the same flow use "canceled" (46, 53, 176, 179).
- **Risk**: Executor logs and suppressed exceptions can't tell a user or speculative kill apart from an early task completion or a scope close. That matters when judging whether CU may already have accepted an abandoned submission; the CU docs (448–449) tell users to keep saved handles for recovery. Log searches for one spelling miss the other.
- **Suggested Fix**: Add a small helper on `RequestCancellation`, for example `cancellationReason: String`, and use it in the three messages:
  - "Spark task killed: <reason>" when the task was killed (reason from `TaskContextUtils.getKillReason`);
  - "Spark task completed" when the task ended normally;
  - "bounded HTTP request scope closed" from the `Scope` override when `cancelled` is set.

  Keep the internal "owner" wording out of user-facing text, and settle on one spelling (the CU docs use "cancelled").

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