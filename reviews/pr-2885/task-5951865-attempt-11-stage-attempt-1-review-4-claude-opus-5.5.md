---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 11
stage_attempt: 1
round: 4
timestamp: "2026-12-07T18:01:59Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "75960971947fdbb8f8066981a603d11c1a7bc47ea050e846aa018c38712ae385"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-11-stage-attempt-1-review-4-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Ownership and cancellation primitives** (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`, lines 12–90):
  - `current` (62–65) uses the propagated owner first, then the Spark task, then `Unowned`.
  - `withOwner` (83–89) restores or removes the thread-local on every exit.
  - `checkCancelled(cause)` (75–81) sets the cause on a new exception, so `initCause` cannot throw.
  - `watch` (34–52) assigns `handle` under the same monitor it uses to claim, and it claims with `ScheduledFuture.cancel(false)`. The callback therefore runs at most once, and it cannot also run after an outside `cancel` wins.
- [x] **Bounded scope** (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`):
  - Admission (137–147) and `cancel` (248–261) use the same scope monitor. No async handler can start after the drain sees zero active handlers, and `asyncStopped` counts down exactly once.
  - Registration (149–156) adds the request before checking for cancellation. `cancel` sets its flag before copying the request list, and a parent sets its flag before cancelling its children. Each request is therefore either rejected or aborted.
  - Locks are always taken parent before child. `cleanupLock` is never acquired while a scope monitor is held, so there is no lock cycle.
  - `close` (263–278) runs once and keeps a failed child attached so an ancestor drains it again.
  - The drain budget (282–334) starts at the scope's first drain, before `cancel()` propagates. The message "did not stop within 5 seconds" (326) is therefore accurate even for a child drained after a sibling used up the budget.
  - Off-by-one checks found no errors: `remaining` is clamped at 0, retries happen only while `remaining > 0`, and the `Scope.await` timeout path (203–220) is correct.
- [x] **Async client** (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`, lines 50–95):
  - The deprecated accessors delegate with the same semantics.
  - `runWorker` turns `InterruptedException`, which would otherwise leave the future's promise incomplete, into a `CancellationException` that keeps the cause. It also clears the interrupt on the pooled thread.
  - The owner is captured when the iterator is created, and `hasNext`/`next` check it before pulling more input.
  - Production executor behaviour is unaffected: `HTTPTransformer.scala` (112–117) passes `ExecutionContext.global`.
- [x] **Content Understanding (CU) protocol** (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala`):
  - In `DeadlineControl` (116–148), the `claimed` compare-and-set lets only one of the deadline, the watch or `release` act on the request. Only the deadline path sets `expired`, so a cancellation abort is no longer reported as a timeout. `releaseConnection` can no longer race an abort that is in progress.
  - The new check before dispatch (366) is inside the `try`, so `release` still runs. It covers the watch's 50 ms initial delay and a replay after request construction or a Fabric token refresh.
  - The failure paths at 383 and 390 attach the transport error as the cause.
- [x] **No replay after an uncertain submission:**
  - `ContentUnderstandingThrottling.retry` catches only `SubmissionStopped`, and `rowHandler` catches only `ContentUnderstandingException`.
  - Fabric `token` rethrows cancellation and interruption (`ContentUnderstandingFabric.scala`, 106–113).
  - `readBounded` aborts the request on `CancellationException` (`ContentUnderstandingProtocol.scala`, 269–300).
  - The per-operation client and deadline handling are unchanged.
- [x] **Thread affinity:**
  - The `checkInterrupted()` calls in `ContentUnderstandingDnsResolver.scala` (43, 70, 132) run on the request thread, so they see the propagated owner.
  - The DNS waiter is removed in `finally` (145–152).
  - `ContentUnderstandingLogging.scala` (38) finds the task the same way as before.
- [x] **New and changed tests**, each traced against the code:
  - `ContentUnderstandingSubmissionSuite.scala` (37–111) and `ContentUnderstandingThrottlingSuite.scala` (34–140):
    - The compare-and-set outcomes are checked for both the expiring and the normal branch.
    - The no-op `abort` override isolates the check at 366.
    - The outer `asyncStopped` latch guarantees the inner worker finished before `pending.close()` returns, so reading `finished.future.value` right after it is safe.
  - `VerifyClients.scala` (199–556) and `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyBoundedRequests.scala` (150–265) match the drain logic. They cover:
    - an interrupted child close;
    - a retained child that does not get a fresh deadline;
    - a budget shared across siblings;
    - an abort thread that fails to start because of an `OutOfMemoryError`.
- [x] **Impact searches:**
  - Nothing still calls the deprecated `AsyncClient.currentTaskContext` or `isTaskCancelled`.
  - No test or document asserts the removed message "The owning Spark task has ended."
  - The only task-completion listeners are `core/src/main/scala/com/microsoft/azure/synapse/ml/io/binary/BinaryFileFormat.scala:166`, which makes no HTTP calls, and `CancellableRequests.scala:166`.
  - The only production `AsyncHTTPClient` is in `HTTPTransformer.scala` (116, 147), and its results are consumed on the task thread.
  - `CancellableRequests.check()` now also stops when a plain task ends or is killed. Its call sites in `HTTPClients.scala` (133, 207, 342–366, 631–643) are either bounded-policy paths or after-failure paths whose results are thrown away once the owner ends.
  - On this branch's Spark line (`build.sbt`), completion listeners run outside the `TaskContextImpl` lock, so a listener that is draining does not block the shared cancellation monitor's polling.
- [x] **Candidate concerns checked and rejected:**
  - The drain-message wording is accurate (see the bounded-scope item).
  - Ancestors re-reporting a retained child's signalling failure follows the keep-on-failure design. It is covered by "abort thread startup failure is reported after signalling child scopes".
  - A parent close cancelling child iterators it has not consumed yet is intended. It is covered by "closing a taskless outer scope aborts a request owned by a deferred inner scope".
  - An interrupted closer waiting out the shared budget is documented at lines 280–281.
  - `finish()` can only mask another error if an `Error` is thrown mid-drain.
  - A worker closing its own scope, and root scopes on async workers adding up task listeners, have no production path.
- [ ] **Tests not run:** this lens is read-only, so I ran no tests. I relied on the validation results provided with the review request: main and test Scala style and compile passed, and 123 targeted tests passed with none skipped.