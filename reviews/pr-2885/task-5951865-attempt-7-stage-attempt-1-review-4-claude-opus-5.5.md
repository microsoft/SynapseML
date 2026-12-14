---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 7
stage_attempt: 1
round: 4
timestamp: "2026-12-07T03:48:15Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "d7bfb827f4efa38be57dec9b26edf9fcbe6f441f8abf51340519e0d57942dafb"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-7-stage-attempt-1-review-4-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Owner model** (`core\src\main\scala\com\microsoft\azure\synapse\ml\io\http\RequestCancellation.scala` lines 11–75):
  - `current` (55) and `RequestCancellation.isCancelled` (60) agree for both a propagated owner and a bare `TaskContext`.
  - `withOwner` (68) puts back the previous owner, or removes it, in `finally`.
  - In `watch` (27–45), `Watch.run` (37) claims the callback through `handle.cancel(false)` while holding the Watch monitor. A periodic tick and an outside `cancel` therefore cannot both win, and a tick that runs before `start()` sets `handle` cannot fire.
- [x] **Scope admission and cancellation** (`core\...\io\http\CancellableRequests.scala`):
  - `withAsyncAdmission` (137–147) and `cancel()` (229–256) both run under the Scope monitor. No async handler can be admitted after `cancel` has seen zero, and `asyncStopped` counts down exactly when the scope is closed and `activeAsync == 0`.
  - `withRegisteredRequest` (149–156) adds the request and then checks; `cancel` sets `cancelled` and then snapshots `requests`. This is Dekker-safe on volatile and concurrent-set accesses, so a request is either aborted or rejected.
  - Locks are only ever taken parent then child: the cascade at 253, and `attach` (158) takes only the parent monitor. `cleanupLock` is never acquired while a Scope monitor is held.
- [x] **Drain arithmetic and ordering** (`CancellableRequests.scala` 68–110 and 258–329):
  - `remaining` (285–288) evaluates to `min(first drain start, current Drain start) + 5 s`, so the whole scope tree shares one deadline and nothing overflows: `max(0, …)` applies, and a zero timeout returns at once.
  - Children are drained before the scope's own abort, pool and async waits.
  - A nested abort wait retries after an interrupt without interrupting the abort thread. A root-scope interrupt is passed on to the abort thread.
  - `Drain.record` (76–86) makes a non-interrupt failure the primary exception and suppresses the `InterruptedException`. `quiescent` covers the whole tree.
  - `close` (258–273) detaches from the parent only when quiescent, so ancestors re-drain children that failed.
- [x] **AsyncClient** (`core\...\io\http\Clients.scala` 50–93):
  - The owner is captured once (line 79).
  - `hasNext` and `next` check cancellation before pulling the upstream iterator.
  - `runWorker` (58–66) admits work inside `withOwner`. It turns an `InterruptedException` into a `CancellationException` only after the admission `finally` has decremented the count, and it clears the global ExecutionContext thread's interrupt flag.
- [x] **CU deadline ownership** (`cognitive\...\contentunderstanding\ContentUnderstandingProtocol.scala` 116–148):
  - The `claimed` compare-and-set gives exactly one of deadline, watch or `release` ownership of cleanup.
  - `expired` is set only by the deadline, before its abort, so a cancellation abort can never be reported as deadline expiry.
  - `release` (140–147) calls `releaseConnection` only when it wins the claim.
  - A grep for `Deadline(` finds construction only in `schedule`, so dropping the default `cancellation = None` is safe.
- [x] **CU exchange path** (`ContentUnderstandingProtocol.scala` 347–402):
  - The new `checkInterrupted()` at 364 sits inside `try` and before `client.execute`, so `finally DeadlineControl.release` (400) still runs.
  - The `ResponseTooLarge`, `UnknownHostException` and `IOException` catch clauses do not match `CancellationException`.
  - Both transport catch clauses call `checkInterrupted()` (381, 388) before `deadline.hasExpired`. Cancellation therefore surfaces as `CancellationException` rather than a retryable transport failure, so nothing is replayed.
  - The synchronous check at 364 covers the watch's 50 ms initial delay.
- [x] **Callers of the widened `check()`**: I grepped `RequestCancellation.`, `currentTaskContext`, `isTaskCancelled` and `CancellableRequests.(map|withRequest|check)` across core and cognitive main sources.
  - Every `CancellableRequests.check()` call in `HTTPClients.scala` (133, 207, 342, 348, 366, 631, 643) is on the bounded-policy path. `bufferAndClose` is reached only when `boundedPolicy` is true (line 347).
  - So the new behavior, where a bare Spark task's completion or interruption also cancels, does not reach the legacy `advanced` path.
  - `ContentUnderstandingLogging.scala:38` takes the task from the owner, and a Scope inherits `owner.task`.
- [x] **Tests traced against the code**: the five new CU tests, the new `VerifyClients.scala` tests (158–420) and `VerifyBoundedRequests.scala` (216–265). Examples:
  - In the taskless-scope CU test, `finished` completes inside the admitted body before `asyncStopped` counts down, so `Await.result(..., Duration.Zero)` is deterministic.
  - `ContentUnderstandingStub` records each request before calling `respond`, so the `Seq("POST")` assertion has no race.
  - The bounded drain test expects an `IllegalArgumentException` with a suppressed `InterruptedException`, which matches the `Drain.record` ordering.
  - The construction-time cancellation test reaches line 364 only after the outer check at 331 has passed.
- [x] **Docs**: the cancellation wording in `docs\Explore Algorithms\AI Services\Content Understanding.md` (~444–449) is still accurate. Production CU runs through the task-owned path, and no doc or test refers to the removed message "The owning Spark task has ended."
- [x] **Considered but not reported**, because none is a defect on a path production can reach:
  - (a) The same `signalFailures` exception objects (284) are recorded again by ancestor drains and modified there by `addSuppressed`. This needs signalling to throw an `Exception`, which in practice means a SecurityManager denial.
  - (b) An `Error` (for example out-of-memory) from creating the abort thread (246–250) escapes `signal` and skips that call's child cascade. On the watch path a later `close` still drains the children; on the close path the fatal `Error` reaches the caller.
  - (c) `Drain.await` adds one suppressed `InterruptedException` per repeated interrupt, bounded by the 5 s deadline.
- [ ] **Tests not executed by this reviewer**: the review was read-only under the resolved plan. I relied on the supplied validation evidence: 119 targeted tests passed, style and compilation passed, and the negative controls reproduced the failures. Scope: the local index based on 00de4f93cea7a4668649018fc0b8fcc47153126e against base 9b35e1c2bc9f1deba9d3b3c8075a27c6c24cc4d4, source diff SHA256 ACF7ECAFBAE0ACC4D790C1318D0B932A12E9F0F8BF1DA901B9D178C7D9E86AE7.