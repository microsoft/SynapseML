---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 2
round: 2
timestamp: "2026-12-04T19:00:17Z"
outcome: "issues_found"
reviewer_model: "gemini-4-carbon"
input_sha256: "fbea55b96c30af1d54bd7f3fc648452e8b341b4583662d8b118b359e93e26038"
---

## Review Summary
- **Round**: 2
- **Theme**: Architecture & patterns
- **Mode**: resolved-plan
- **Model**: gemini-4-carbon
- **Artifact**: reviews\pr-2885\task-5951865-attempt-1-stage-attempt-2-review-2-gemini-4-carbon.md
- **Issues Found**: 3
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Inspected the new `RequestCancellation` abstraction (`core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala`) and verified visibility, thread-local restoration, and conventions against `.github\skills\scala-code\SKILL.md` and `scalastyle-config.xml`.
- [x] Audited hierarchical ownership, request registration, and cancellation propagation across `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala`, `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala`, and `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\HTTPClients.scala`.
- [x] Verified cross-module `RequestCancellation` consumers in `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingProtocol.scala` and `cognitive\src\main\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingLogging.scala`.
- [x] Checked all repository call sites of `RequestCancellation`, `AsyncClient.currentTaskContext`, and `AsyncClient.isTaskCancelled` across module source and test trees to evaluate API cohesion and backwards-compatibility boundaries.
- [x] Inspected unit and regression coverage in `core\src\test\scala\com\microsoft\azure\synapse\ml\io\http\VerifyClients.scala`, `core\src\test\scala\com\microsoft\azure\synapse\ml\io\split1\VerifyCancellableRequests.scala`, and `cognitive\src\test\scala\com\microsoft\azure\synapse\ml\services\contentunderstanding\ContentUnderstandingSubmissionSuite.scala` alongside supplied validation evidence (no commands executed in this read-only review).

## Issues

### Issue 1: `RequestCancellation.watch` repeatedly invokes `onCancel` on every poll tick instead of enforcing one-shot observer semantics
- **Severity**: Medium
- **File**: `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala`
- **Line(s)**: 18-23
- **Description**: `RequestCancellation.watch` is exposed as a cross-module (`private[ml]`) cancellation observer taking `(onCancel: => Unit)` over a monotonic `isCancelled` signal, but it schedules `executor.scheduleWithFixedDelay` with `if (isCancelled) onCancel` without guarding for single execution or self-cancelling its `ScheduledFuture`. Every caller currently has to supply its own external idempotency guard (`fired.compareAndSet(false, true)` in `ContentUnderstandingProtocol.DeadlineControl.schedule` at lines 129-132; `synchronized { if (!closed) ... }` in `CancellableRequests.Scope.cancel`). Even with `fired.compareAndSet(false, true)` in `ContentUnderstandingProtocol`, once cancellation triggers, the task remains scheduled on `DeadlineExecutor` (`MaxConcurrentDeadlineAborts = 4`) and keeps waking up every 50ms (`CancellationPollMs`) until `DeadlineControl.release` runs. Moreover, when `initialDelayMs == 0L` and `isCancelled` is already `true`, `onCancel` can run before `watch` returns `Some(future)`, preventing callers from reliably self-cancelling the returned handle inside `onCancel`.
- **Risk**: Future `private[ml]` callers that expect `watch(...)(onCancel)` to fire once on cancellation will execute side effects repeatedly every `pollMs`, and slow socket/stream teardowns after `request.abort()` keep generating unnecessary periodic wakeups on `DeadlineExecutor` until `release` executes.
- **Suggested Fix**: Enforce single-fire, self-cancelling semantics inside `RequestCancellation.watch` using an `AtomicBoolean` and an `AtomicReference[ScheduledFuture[_]]`: when `isCancelled && triggered.compareAndSet(false, true)` succeeds, invoke `onCancel` inside `try ... finally Option(ref.get()).foreach(_.cancel(false))`, and after `ref.set(future)` on the scheduling thread, check `if (triggered.get()) future.cancel(false)` to close the `initialDelayMs = 0L` publication race.

### Issue 2: `CancellableRequests.Scope.withRegisteredRequest` omits owner delegation and splits its post-registration cancellation check across classes
- **Severity**: Medium
- **File**: `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\CancellableRequests.scala`
- **Line(s)**: 56-63, 85-88
- **Description**: `CancellableRequests.Scope` models hierarchical ownership by extending `RequestCancellation(owner.task)`, chaining `isCancelled` (`cancelled.get() || owner.isCancelled`), and chaining `owner.watch(...)`. However, `Scope.withRegisteredRequest` breaks this composite pattern in two ways: (1) it registers `request` only in `this.requests` without delegating to `owner.withRegisteredRequest(request)`, so if an outer `Scope` cancels or times out while an inner `Scope` has an in-flight `HttpRequestBase` (especially if the inner iterator was deferred/returned out of the outer worker), `outer.cancel()` snapshots an empty `outer.requests` set and does not immediately abort the active HTTP request; and (2) `Scope.cancel()` relies on a lock-free protocol (`cancelled.set(true)` before snapshotting `requests`), which requires checking `isCancelled` *after* `requests.add(request)` and *before* running `action`. Leaving `check()` in `CancellableRequests.withRequest` while exposing `withRegisteredRequest` as `private[http]` splits a single thread-safety invariant across two classes.
- **Risk**: Outer-scope cancellation in nested `CancellableRequests` scopes delays or misses immediate `HttpRequestBase.abort()` during `outer.close()`, and any direct `private[http]` caller of `RequestCancellation.current.withRegisteredRequest` bypasses the post-registration `check()` fence and can run an unabortable request on an already-closed `Scope`.
- **Suggested Fix**: Have `Scope.withRegisteredRequest` chain `owner.withRegisteredRequest(request)` and enforce the post-registration cancellation check internally (e.g., `owner.withRegisteredRequest(request) { requests.add(request); try { check(); action } finally requests.remove(request) }`, preserving thread interruption around the call in `withRequest`).

### Issue 3: Task-specific helper naming and hardcoded `"The owning Spark task has ended."` messages contradict taskless `RequestCancellation` ownership
- **Severity**: Low
- **File**: `core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\Clients.scala`
- **Line(s)**: 50-59
- **Description**: `RequestCancellation` generalizes request ownership beyond Spark `TaskContext` so bounded `CancellableRequests.Scope` owners without a Spark task also cancel downstream async work (as tested in `VerifyClients.scala` lines 172-180). However, `AsyncClient.isTaskCancelled` (`Clients.scala:54-55`, `private[ml]`, with zero external callers in the repository) delegates to `RequestCancellation.current.isCancelled`, returning `true` when a taskless `CancellableRequests.Scope` closes even though `AsyncClient.currentTaskContext` is `None` (or when a bounded scope closes while its Spark task is still active). For the same reason, `AsyncClient.withOwner` (`Clients.scala:59`) and `ContentUnderstandingProtocol.checkInterrupted` (`ContentUnderstandingProtocol.scala:247-250`) unconditionally throw `CancellationException("The owning Spark task has ended.")` whenever `RequestCancellation.current.isCancelled` is `true`, even when no Spark task ended or existed. Additionally, `VerifyClients.scala:157` asserts `AsyncClient.currentTaskContext` rather than `RequestCancellation.current.task` directly.
- **Risk**: Driver-side or bounded-scope timeouts/closures surface misleading `CancellationException("The owning Spark task has ended.")` diagnostics that misattribute local scope cancellation to Spark executor/task failures, while leaving a semantically inaccurate `AsyncClient.isTaskCancelled` helper in `private[ml]` scope.
- **Suggested Fix**: Let `RequestCancellation` supply an owner-accurate cancellation message or `checkCancelled()` helper (e.g., `"The owning Spark task has ended."` when `task` is interrupted/completed, overridden in `CancellableRequests.Scope` when `cancelled.get() && !owner.isCancelled` to report bounded request/scope cancellation) and use it in `Clients.scala` and `ContentUnderstandingProtocol.scala`. Update `VerifyClients.scala:157` to check `RequestCancellation.current.task` (and either align `AsyncClient.isTaskCancelled` with `currentTaskContext.exists(...)` or retire the unused internal shim if `private[ml]` bytecode retention is unnecessary).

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