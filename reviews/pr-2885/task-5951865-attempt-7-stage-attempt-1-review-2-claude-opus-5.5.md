---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 7
stage_attempt: 1
round: 2
timestamp: "2026-12-07T03:41:45Z"
outcome: "issues_found"
reviewer_model: "claude-opus-5.5"
input_sha256: "3ba6d8f012e977936c705195cbcbd4e6984ce1cfc603f29d2400af774183a64f"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-7-stage-attempt-1-review-2-claude-opus-5.5.md
- **Issues Found**: 4
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Read every changed main source at the reviewed state:
  - `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala` (L1-75).
  - `CancellableRequests.scala` (L1-340), including `checkThread`/`check`/`withRequest` (L44-64), `AbortWork`/`Drain` (~L66-110) and `Scope` (L112-330).
  - `Clients.scala` (L1-93).
  - `cognitive/.../contentunderstanding/ContentUnderstandingProtocol.scala`: `DeadlineControl` (L116-148), `checkInterrupted` (L255-262) and the new check before execute (~L364).
  - `ContentUnderstandingLogging.scala` (L38).
- [x] Read the changed and related tests:
  - `core/src/test/.../io/http/VerifyClients.scala` (L158-528), in particular L163, L282-283, L291-313, L315-334, L388-389, L476-496 and L498-525.
  - `io/split1/VerifyBoundedRequests.scala` (L217-264).
  - `io/split1/VerifyCancellableRequests.scala` (L280-330 and L630-680).
  - The new CU cases in `ContentUnderstandingSubmissionSuite.scala` (~L37-111) and `ContentUnderstandingThrottlingSuite.scala` (~L32-77).
  - `TaskContextTestSupport.scala`.
- [x] Checked callers and production reachability:
  - Grep for `currentTaskContext|isTaskCancelled` across the `src` trees of core, cognitive, deep-learning, lightgbm, vw and opencv (Scala and Python). It found only the definitions at `Clients.scala` L51/L55 and test uses at `VerifyClients.scala` L163/L306/L308.
  - CU reaches HTTP through `HTTPTransformer.transform` (`HTTPTransformer.scala` L100-190) and `HTTPClients.scala` (L85-90, L133, L207, L342-366, L631-643).
  - The only production caller of `transformCancellable` is AIPrompt (`AIPrompt.scala:601`).
- [x] Grep for `new CancellationException(` in the `io/http` and `contentunderstanding` main sources found four different messages (`CancellableRequests.scala` L53 and L183, `Clients.scala` L65, `ContentUnderstandingProtocol.scala` L257). `RequestCancellation.scala` L23 uses a fully qualified throw.
- [x] Checked which exception types the tests require for quiescence failures: `VerifyClients.scala` L282, L388, L488, L490 and L520, and `VerifyBoundedRequests.scala` L252.
- [x] Checked repository conventions:
  - AGENTS.md: public JVM signature rule, no RDDs, Scala-first.
  - `.github/skills/scala-code/SKILL.md`.
  - `scalastyle-config.xml`: NullChecker at L68, method length 60, cyclomatic complexity 10, line length 120.
  - `build.sbt`: Scala 2.12.17 at L34 and no fatal-warnings `scalacOptions`.
  - `scala.util.Using` already appears in main code, so its use in the new tests matches existing practice.
- [x] Traced the plan's invariants:
  - Owner propagation goes through `withOwner` (`RequestCancellation.scala` L68-74), `AsyncClient.runWorker` (`Clients.scala` L58-67) and `Scope.submit` (L187-201).
  - Async admission takes the same lock as `cancel` (L137-147 and L229-256).
  - All drains share one deadline (L277-329). Locks are taken parent before child, and I found no deadlock path.
  - `watch` claims cancellation only once (`RequestCancellation.scala` L26-45).
  - CU's separate `claimed` and `expired` flags (`ContentUnderstandingProtocol.scala` L117-147) mean a cancellation is no longer classified as a deadline expiry.
  - The check before execute and the single-POST assertions preserve the no-replay guarantee.
  - The diff does not change how per-operation clients are created.
- [x] Checked documentation: `docs/Explore Algorithms/AI Services/Content Understanding.md` L444-450 and `docs/Explore Algorithms/OpenAI/Unified AI prompting.md` L540-553 are still accurate for the documented Spark-task and root-scope paths. Neither names an exception type.
- [x] Checked CI placement: the misc leg of `pipeline.yaml` (~L1093-1143) runs `VerifyClients`.
- [x] Validation evidence: I relied on the results supplied with the plan and did not execute any commands or tests. Those results report:
  - 119 targeted tests passed with no skips: 66 core, 47 submission/throttling, 3 deadline, 2 replay and 1 Fabric refresh.
  - Main and test style checks and compilation passed.
  - The negative controls reproduced the targeted failures.
- [ ] Not checked, because this review was read-only:
  - Whether the `AsyncClient` accessors exist on master. I had no git history access, so Issue 4 offers both deprecation and removal.
  - Branch targeting. Globbing did not find the `synapseml-branches` skill.

## Issues

### Issue 1: Owner behavior is split between overridable methods and `Scope` type checks, and `Scope` drops the Spark kill reason on async paths
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: L57-64, L137-147 (L140), L163-174, L176-185, L258-273, L297-316 (CancellableRequests.scala); L14-24 (RequestCancellation.scala); L82, L86 (Clients.scala); L315-334 (VerifyClients.scala)
- **Description**: `RequestCancellation` makes some owner behavior overridable: `canCancel` and `withAsyncAdmission`, which `Scope` overrides. Other behavior is chosen by checking whether the owner is a `Scope`: `withRequest` (L59), `observeCancellation` (L163-164), `close` (L266-269) and `drain` (L297-316).
  - One override is also missing. `Scope` inherits the base `checkCancelled`, which throws `CancellationException("The request owner was cancelled.")`.
  - `Scope.checkTask` handles the same interrupted task by throwing `TaskKilledException(reason)` (L179-181).
  - So the same kill reaches callers differently depending on where it is noticed. A nested `CancellableRequests.map` keeps the kill reason, and the new test at `VerifyClients.scala` L315-334 makes this an explicit goal. An `AsyncClient` iterator (`Clients.scala` L82/L86) or an async admission (L140) inside the same scope gets the generic exception without the reason.
  - An `AsyncClient` running directly under a Spark task also uses the base `checkCancelled`, so it never reports the kill reason either.
- **Risk**: For now, only diagnostics are affected. Spark still marks the task KILLED, because `reasonIfKilled` is set when it handles a NonFatal failure. Executor logs and in-process callers, however, see a `CancellationException` without the reason on async paths. Any new owner type would need changes in four `match` sites rather than one override, so the abstraction is easy to extend inconsistently.
- **Suggested Fix**:
  - Move the kill-reason handling (the `TaskContextUtils.getKillReason` branch of `checkTask`, L178-184) into the base `RequestCancellation.checkCancelled`, so every owner, including `Scope`, throws `TaskKilledException(reason)` for an interrupted task. Then define `checkTask` as `checkThread()` followed by `checkCancelled()`.
  - Replace the `Scope` type checks with overridable methods, for example `registerRequest`, `attachChild` and `detachChild`, with no-op defaults on the base class.
  - Add one `VerifyClients` case where an `AsyncClient` inside a killed bounded scope throws `TaskKilledException` with the reason.

### Issue 2: Equivalent quiescence failures in one drain throw different exception types, and the new tests require both
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala
- **Line(s)**: L294-295, L306, L319-322, L324-328 (CancellableRequests.scala); L282, L388, L488, L490, L520 (VerifyClients.scala); L252 (VerifyBoundedRequests.scala)
- **Description**: `drain` reports the same kind of runtime failure ("quiescence is not confirmed") with two exception types:
  - Pool workers that do not stop go through `require(pool.isTerminated, ...)`, which throws `IllegalArgumentException`. That type signals a bad caller argument, not a runtime state.
  - The new async-handler check (L326) and both abort checks (L294-295 and L306) throw `IllegalStateException`.

  The diff adds the async check with a different type than its pool-worker counterpart and adds tests that require each type:
  - `VerifyClients.scala` L388, L488 and L490 and `VerifyBoundedRequests.scala` L252 expect `IllegalArgumentException` for "workers did not stop".
  - `VerifyClients.scala` L282 and L520 expect `IllegalStateException` for the async and abort cases.

  The documented contract (`Unified AI prompting.md` L548-549) only promises "an execution error".
- **Risk**: Code that needs to recognize "quiescence not confirmed" must match message text or two unrelated types. Because the new tests require the accidental `IllegalArgumentException`, replacing `require` later will break tests. Grep found no production code that catches these by type, so the impact is consistency and maintainability only.
- **Suggested Fix**: Replace the `require` at L320-321 with `throw new IllegalStateException(...)`, or add one private `QuiescenceNotConfirmed extends IllegalStateException` and use it for all three checks. Update `VerifyClients.scala` L388/L488/L490 and `VerifyBoundedRequests.scala` L252 to expect the single type.

### Issue 3: The cancellation check is duplicated across modules, with different messages, check order and spelling
- **Severity**: Low
- **File**: cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala
- **Line(s)**: L255-262 (ContentUnderstandingProtocol.scala); L22-24 (RequestCancellation.scala); L44-55, L183 (CancellableRequests.scala)
- **Description**: `RequestCancellation.checkCancelled` is `private[http]`, so CU's `checkInterrupted` cannot call it and repeats its message, "The request owner was cancelled.", word for word (L257).
  - `CancellableRequests.check()` checks the thread's interrupt flag first and throws "HTTP request canceled". CU checks owner cancellation first. When both conditions hold, the two paths therefore throw different exception types.
  - One feature mixes the spellings "cancelled" and "canceled".
  - `RequestCancellation.scala` L23 fully qualifies `java.util.concurrent.CancellationException`, although L8 already imports from that package.
  - CU's old message, "The owning Spark task has ended.", was replaced with a generic owner message. A Spark task is the only owner on CU's production path (`HTTPTransformer.transform`).
- **Risk**: The new shared abstraction has no single cancellation check, so each module's wording and check order will keep drifting. Users get a less specific CU error. The CU copy will fall out of date when core's behavior changes, for example when the kill reason from Issue 1 is added.
- **Suggested Fix**:
  - Expose one `private[ml]` check, either a new `RequestCancellation.check()` or `checkCancelled` widened to `private[ml]`. Give it a documented order for the interrupt and owner checks, and a message that names the owner type or kill reason.
  - Make `CancellableRequests.check()` and CU's `checkInterrupted` delegate to it. CU can keep its own `InterruptedException` wording if needed.
  - Use one spelling, and import `CancellationException` in `RequestCancellation.scala` instead of fully qualifying it.

### Issue 4: The `AsyncClient.currentTaskContext` and `isTaskCancelled` aliases are kept without deprecation and have no production callers, and `isTaskCancelled` no longer matches its name
- **Severity**: Low
- **File**: core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala
- **Line(s)**: L8, L50-56 (Clients.scala); L163, L306, L308 (VerifyClients.scala)
- **Description**: After the migration, only `VerifyClients` uses these accessors (see the grep in the Evidence Checklist). CU logging now uses `RequestCancellation.current.task`.
  - The API now has two equivalent entry points, and neither is marked as the one to use. Only `isTaskCancelled` carries a "Compatibility accessor" comment.
  - That comment points at the mismatch: `isTaskCancelled` now returns true when a bounded scope without a Spark task is cancelled, so it no longer describes a task.
  - The `TaskContext` import at L8 exists only for these aliases.
- **Risk**: New code may keep using the misleading `AsyncClient` aliases, which brings back the split ownership this diff removes. The tests at L306 and L308 assert through the aliases, so they test the aliases rather than the main API.
- **Suggested Fix**:
  - If these members existed before this branch and their bytecode compatibility matters under the AGENTS.md signature rule, mark both `@deprecated`, pointing to `RequestCancellation.current.task` and `RequestCancellation.isCancelled`. This is safe because `build.sbt` does not turn warnings into errors.
  - Otherwise, remove the aliases and the import, and change `VerifyClients.scala` L163, L306 and L308 to use `RequestCancellation` directly.

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: pending
- **Why**: pending driving-agent triage
- **How verified**: pending

### Issue 2
- **Status**: Open
- **What changed**: pending
- **Why**: pending driving-agent triage
- **How verified**: pending

### Issue 3
- **Status**: Open
- **What changed**: pending
- **Why**: pending driving-agent triage
- **How verified**: pending

### Issue 4
- **Status**: Open
- **What changed**: pending
- **Why**: pending driving-agent triage
- **How verified**: pending