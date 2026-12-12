---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 6
stage_attempt: 1
round: 2
timestamp: "2026-12-07T03:08:35Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "16cb5892ed5f7a34f523b9d24dbb5937c2db70845093471e58f79a1c74040204"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-6-stage-attempt-1-review-2-claude-opus-5.5.md
- **Issues Found**: 6
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read the changed core sources in full or by the relevant range:
  - `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` (new): lines 1-67.
  - `CancellableRequests.scala`: lines 1-364.
  - `Clients.scala`: lines 40-97.
  - Callers: `HTTPClients.scala`, `HTTPTransformer.scala` 110-175 and `AsyncUtils.scala`.
- [x] Read the Content Understanding (CU) sources:
  - `ContentUnderstandingProtocol.scala`: `DeadlineControl` 116-148, `checkInterrupted` 255-262, and the guard before dispatch at 363-365.
  - `ContentUnderstandingLogging.scala` 38-40, `ContentUnderstandingBudget.scala` and `TaskContextTestSupport.scala`.
- [x] Traced production callers with rg over the module `src` trees:
  - `CancellableRequests.map` is called only from `HTTPClients.scala:89`.
  - `sendCancellableRequestsWithContext` is called only from `HTTPTransformer.scala:146`.
  - `transformCancellable` is reached only from `AIPrompt.scala:601`, with the default bounded handler at `AIPrompt.scala:135-137`.
  - `new AsyncHTTPClient` appears only at `HTTPTransformer.scala:116`.
  - `runAsync` is called only from `Clients.scala:64`, and `.attach(` appears only at `CancellableRequests.scala:160`.
  - No Python callers exist.
- [x] Confirmed that production CU runs through the non-cancellable `SimpleHTTPTransformer` (`cognitive/.../ContentUnderstanding.scala:456-465`).
- [x] Found existing cancellation coverage through the public path:
  - `cognitive/src/test/python/synapsemltest/services/test_ContentUnderstanding.py:313-440` uses `cancelJobGroup` at concurrency 2, with `interruptOnCancel` both false and true, across the polling, blocked and throttled scenarios.
  - `AIPromptCancellationSuite.scala:73-113` is the Scala precedent for job-group cancellation tests.
- [x] Inspected the new and changed tests:
  - `VerifyClients.scala` 158-490: twelve new tests, with compatibility-accessor uses at 163, 290 and 292.
  - `ContentUnderstandingSubmissionSuite.scala` 37-89 and `ContentUnderstandingThrottlingSuite.scala` 32-77.
  - `VerifyBoundedRequests.scala` 216-261, where the timeout was widened at 249.
  - The existing root abort-interrupt tests in `VerifyCancellableRequests.scala` (~372-455).
- [x] Checked where the tests run in CI (`pipeline.yaml`):
  - The `io1` leg (`io.split1`, `FLAKY: "true"`) is at 1049-1051.
  - The `misc` leg is at 1092-1116, listing `VerifyClients` at 1102 without `FLAKY`.
  - The task-level retry is at 1130, coverage is enabled at 1139-1140, and the FLAKY rerun is at 1142-1143.
- [x] Checked repository conventions (`AGENTS.md`, `.github/skills/scala-code/SKILL.md`, `.github/skills/code-review/SKILL.md`):
  - The new file has its license header.
  - All files are within the 800-line limit: Protocol 795, SubmissionSuite 778, VerifyClients 519 and CancellableRequests 364.
  - There is no RDD use, and the new tests clean up with `Using` or try/finally.
  - No public JVM signature changes; `RequestCancellation` is `private[ml]`.
- [x] Listed every site that throws on cancellation, using rg over `io/http` and `contentunderstanding` main sources: CancellableRequests 46/53/136/177/179, Clients 59/69 and Protocol 257/260.
- [x] Reviewed lock ordering and found no inversion; locks are taken parent before child only:
  - `cancel` (219-246) cancels `children` while holding the parent's monitor.
  - `attach` (154-157) holds only the parent's monitor.
  - `drain` (266-316) walks the children without taking their `cleanupLock`.
- [x] Reviewed the CU `DeadlineControl` ownership protocol (CAS on `claimed`, separate `expired`) and the guard before dispatch at 364. Both are consistent with the per-operation-client and no-replay invariants; no finding.
- [x] Checked that the CU docs (`docs/Explore Algorithms/AI Services/Content Understanding.md` 444-449) are still accurate for the production task-owner path.
- [ ] Tests were not executed: this lens is read-only and allows no commands. I relied on the supplied validation evidence without reproducing it: 116 targeted tests passed, style and compilation passed, and two negative controls.
- [x] Independence: I did not list, search or open `reviews\pr-2885` or any other reviewer's artifact. Searches stayed within module `src` trees, `pipeline.yaml`, `docs` and `.github/skills`.

## Issues

### Issue 1: Nested-scope and async-admission drain logic has no production caller
- **Severity**: Medium
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala
- **Line(s)**: CancellableRequests.scala 113, 121-122, 126, 133-143, 154-160, 255-259, 267-277, 285-296, 311-315; RequestCancellation.scala 15-16; Clients.scala 61-64
- **Description**: Replacing the two ThreadLocals with the `RequestCancellation` owner is justified. Production reads the propagated owner in three places: request registration in the bounded path, the CU deadline watch, and CU logging.

  The diff also adds a second layer that only matters when a `Scope` is nested inside another `Scope`, or when an `AsyncClient` runs inside a `Scope`. That layer consists of:
  - `children` and `attach`;
  - the recursive child drain, sharing one `drainStarted` budget;
  - the nested-abort branch;
  - removing the child from its parent in `close`;
  - `runAsync` admission (`activeAsync`, `asyncStopped`) and its drain wait.

  No production code builds either combination:
  - `map` is reached only through `HTTPTransformer.scala:146`, on the Spark task thread.
  - `transformCancellable` is used only by `AIPrompt.scala:601`, and its default bounded handler never nests clients.
  - CU uses `SimpleHTTPTransformer`.

  So every production `Scope` is a root, and `runAsync` does nothing extra in production.

  The tests build these combinations themselves:
  - Ten of the twelve new `VerifyClients` tests: 158, 178, 218, 247, 299, 320, 349, 384, 448 and 459.
  - `ContentUnderstandingSubmissionSuite.scala:58-89`, which nests `SingleThreadedHTTPClient` → `AsyncHTTPClient` → the CU `rowHandler`.

  Production task-owner cancellation through the public transformer is already covered by the existing `test_ContentUnderstanding.py:313-440`. The concern is therefore not missing coverage. It is general-purpose concurrency code that no caller uses, in the most intricate part of the class. The plan's requirement that close must stop inherited CU work is noted, but today no caller builds the arrangement it protects.
- **Risk**: A large share of `Scope`'s concurrency logic is maintained without any production workload exercising it: parent/child lock ordering, a shared deadline budget, and a separate interrupt policy. Defects will only appear once someone wires up a nested composition. The shared `Drain` added with this logic already changes root behavior (Issue 3). Readers also cannot tell whether nesting is a supported contract or test scaffolding.
- **Suggested Fix**: Choose one:
  - (a) Land the intended consumer in this PR, for example CU or another stage behind `transformCancellable`. Add a transformer-level job-group cancellation test following `AIPromptCancellationSuite.scala:73-113`.
  - (b) Fail fast on unsupported combinations: reject a `Scope` owner in `observeCancellation` and keep `runAsync` as a pass-through. Remove the nesting and admission logic until a caller exists.
  - (c) At minimum, and compatible with the plan, add class-level Scaladoc to `RequestCancellation` and `Scope` covering:
    - the owner kinds (task, scope, unowned);
    - the propagation rules;
    - the contract for nesting and async admission;
    - the shared drain budget;
    - the intended consumer.

### Issue 2: Owner behavior is split between Scope-only virtual hooks and four `Scope` type tests
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: RequestCancellation.scala 10, 13, 15-16; CancellableRequests.scala 57-63, 109-110, 131, 133-143, 159-161, 256-259, 285-297
- **Description**: The base class has two hooks, `canCancel` and `runAsync`, that only `Scope` meaningfully overrides. Four other owner-dependent behaviors are chosen by pattern-matching on `Scope` instead:
  - request registration in `withRequest` (58-59);
  - attaching to a parent versus registering a task listener and watch in `observeCancellation` (159-161);
  - removing the child from its parent in `close` (256-259);
  - the abort-wait policy in `drain` (285-297).

  `RequestCancellation` cannot be `sealed`, because `Scope` lives in a different file. The `case _` branches therefore assume no other subclass exists. A new owner type would silently take the root branches: no request registration, a task completion listener, and an abort wait that honors interrupts.

  The type also works as a general owner context: CU logging reads `RequestCancellation.current.task` to describe the task. Its name, however, describes only cancellation. `Scope` itself bundles six concerns: cancellation signaling, the request registry, the worker pool, async admission, the abort thread and the drain.
- **Risk**: Understanding how an owner behaves requires reading both the virtual overrides and the scattered type tests. Extending the hierarchy is error-prone because the compiler cannot flag a missed match.
- **Suggested Fix**: Use one dispatch style:
  - Compute `private val parent: Option[Scope]` once and use it in `observeCancellation`, `close` and `drain`.
  - Add a virtual `private[http] def register[T](request)(action: => T): T` hook. Its default runs `check(); action`, and `Scope` overrides it with `withRegisteredRequest`, so `withRequest` no longer needs a type test.
  - Document that `Scope` is the only subclass.

  If Issue 1 removes nesting, three of the four type tests disappear.

### Issue 3: `drain` mixes three interrupt policies and changed how root `close()` responds to interrupts, without a test asserting the new behavior
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyBoundedRequests.scala
- **Line(s)**: CancellableRequests.scala 68-107 (70), 278-305, 306-315; VerifyBoundedRequests.scala 216-261 (249)
- **Description**: A single `drain` applies three different interrupt policies:
  1. The root abort wait honors interrupts: `waitForAbort` rethrows `InterruptedException` and interrupts the abort thread (297-303).
  2. The nested abort wait ignores interrupts until the deadline (`cleanup.await`, 287-296).
  3. The pool and async waits ignore interrupts until the deadline for every scope, roots included (306, 311).

  `Drain` also clears the caller's interrupt flag when it is constructed (70). As a result, the root abort wait only reacts to interrupts that arrive during the wait.

  On the production AIPrompt root path, an interrupted thread closing the scope used to return from `awaitTermination` promptly. It now blocks for up to `DrainSeconds` (5s). The existing test "cancellable HTTP preserves interruption while draining a worker after timeout" absorbs this by raising `consumer.join(5000)` to `join(10000)` (249) instead of asserting the new behavior.
- **Risk**: Callers that interrupt a closing thread, such as a task kill with `interruptOnCancel` or executor shutdown, get behavior that depends on the layer and the wait, and none of it is documented. The widened timeout passes whether close returns at once or waits the full deadline, so a regression in either direction would go unnoticed.
- **Suggested Fix**: Adopt one documented policy for every wait in `drain`:
  - (i) Keep waiting until the deadline everywhere, including the root abort wait. Update the existing `VerifyCancellableRequests` abort-interrupt test (~372-455) accordingly.
  - (ii) Honor interrupts everywhere, and rely on the existing `require(pool.isTerminated)` and `require(asyncStopped.getCount == 0L)` checks to report that workers did not stop.

  Either way:
  - Remove the `owner match`/`waitForAbort` split.
  - Document the contract on `close()`.
  - Make the `VerifyBoundedRequests` test assert it, for example that the consumer is still blocked shortly after the interrupt and that the "workers did not stop" failure is attached as suppressed.

### Issue 4: Cancellation checks are duplicated across five sites with different exception types and messages
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala; core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala; cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala
- **Line(s)**: CancellableRequests.scala 50-55, 136, 172-181; Clients.scala 58-59, 66-70; ContentUnderstandingProtocol.scala 255-262
- **Description**: The new abstraction unifies the cancellation signal but not the response to it. Each site throws its own exception:
  - `CancellableRequests.check` throws `CancellationException("HTTP request canceled")`.
  - `Scope.runAsync` throws `CancellationException("The request owner was cancelled.")`.
  - `Scope.checkTask` throws `TaskKilledException(reason)` when the task was killed, otherwise `CancellationException("HTTP request canceled")`.
  - `AsyncClient.check` throws `CancellationException("The request owner was cancelled.")`.
  - `AsyncClient.withOwner` turns an interrupt into `CancellationException("The asynchronous request was interrupted.")`.
  - CU `checkInterrupted` throws `CancellationException("The request owner was cancelled.")`.

  The spelling also varies between "canceled" and "cancelled". Only `checkTask` keeps the Spark kill reason, so the same killed task produces a different exception type depending on which layer notices first.
- **Risk**: Diagnostics, error-column text and log text for the same event vary by code path. Tests and callers that match on exception type or message come to depend on the layer. Any future policy change must touch five places. Spark still reports TaskKilled whenever a kill reason is set, so the impact is consistency and maintainability, not task status.
- **Suggested Fix**: Add `RequestCancellation#throwIfCancelled()`, plus a static form for the current owner. It should throw `TaskKilledException(reason)` when the owning task was killed, and one consistently worded `CancellationException` otherwise. Route `CancellableRequests.check`, `Scope.runAsync`, `Scope.checkTask`, `AsyncClient.check` and CU `checkInterrupted` through it, and keep thread-interrupt handling as a separate, explicit step.

### Issue 5: The retained `AsyncClient` compatibility accessors are test-only, and `isTaskCancelled` misdescribes its behavior
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala; core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala
- **Line(s)**: Clients.scala 50-56; VerifyClients.scala 163, 290, 292
- **Description**: After CU moved to `RequestCancellation`, the `private[ml]` accessors `AsyncClient.currentTaskContext` and `AsyncClient.isTaskCancelled` have no production caller in any module. I searched `core`, `cognitive`, `lightgbm`, `vw`, `deep-learning` and `opencv`. Only the new tests call them.

  `isTaskCancelled` now reports the active owner rather than the Spark task:
  - It returns true for a cancelled `Scope` that has no task.
  - It returns false inside a completed Spark task once an owner without a task is propagated. `VerifyClients.scala:292` asserts exactly this.

  The tests therefore lock in, as a contract, a name that contradicts the behavior.
- **Risk**: There are two APIs for one concept. Future callers may pick the misleading name and assume it reports the Spark task. Merges into port branches carry an alias that nothing uses.
- **Suggested Fix**: Delete both accessors and switch the three test assertions to `RequestCancellation.current.task` and `RequestCancellation.isCancelled`. Because they are `private[ml]`, they are not public Scala API; first confirm that no active port branch references them. If port-branch merges require keeping them, mark them `@deprecated` and point to `RequestCancellation`, describe the owner-based behavior in their doc comments, and add no new tests against them.

### Issue 6: Deadline-bound concurrency tests were added to a suite in the non-FLAKY `misc` CI leg
- **Severity**: Low
- **File**: core/src/test/scala/com/microsoft/azure/synapse/ml/io/http/VerifyClients.scala; pipeline.yaml (context only)
- **Line(s)**: VerifyClients.scala 158-490 (247, 349, 371, 375, 423, 428, 459, 483); pipeline.yaml 1049-1051, 1092-1116 (1102), 1130, 1139-1143
- **Description**: Before this change, `VerifyClients` held only fast client unit tests (up to line 156). The diff adds twelve concurrency tests for scopes and owners:
  - Three of them wait out the full 5s drain deadline (247, 349, 459).
  - Several assert wall-clock bounds: `signalled.await(3s)` at 371, `< 8.seconds` at 375, `eventually(Span(2, Seconds))` at 423 and 428, and `interrupted.await(2s)` at 483.

  `VerifyClients` runs in the `misc` leg (`pipeline.yaml:1102`), which has no `FLAKY` rerun. The established home for timing-sensitive cancellation tests is `io.split1` (`VerifyCancellableRequests`, `VerifyBoundedRequests`), which runs with `FLAKY: "true"` (1049-1051). PR builds also run with coverage instrumentation (1139-1140).
- **Risk**: One timing miss fails the whole `misc` leg, and only the task-level `retryCountOnTaskFailure: 1` (1130) reruns it, together with every other misc suite. The leg also gains at least 15s of fixed waiting. Both cut against the repository's practice of isolating timing-sensitive cancellation tests.
- **Suggested Fix**:
  - Move tests that can be written against `sendCancellableRequestsWithContext` (reachable from `io.split1`) into `VerifyCancellableRequests`.
  - Keep only fast, deterministic owner tests in `VerifyClients`, such as 199 and 275.
  - Replace wall-clock upper bounds with latch or event assertions.
  - For tests that need `private[http]` access and the deadline, add a `private[http]` drain-budget parameter so they finish in well under a second.
  - Do not edit `pipeline.yaml` (for example, to mark `misc` FLAKY) without asking first; AGENTS.md requires it.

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