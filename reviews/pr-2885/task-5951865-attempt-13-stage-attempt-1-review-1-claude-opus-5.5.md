---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 13
stage_attempt: 1
round: 1
timestamp: "2026-12-07T19:27:00Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "0a2b52a682946ffa8b0b6a644ba511fc61fa94401c99dfa01e5eb03ad63899c6"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-13-stage-attempt-1-review-1-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **OOM from abort-thread startup keeps the original failure.** I traced this end to end in `core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`.
  - `startAbort` catches the `OutOfMemoryError` and adds it to `signalFailures`.
  - `drain` records the signal failures in the order they happened. `Drain.record` gives the OOM priority 2 and attaches the earlier watch-cancel failure to it as a suppressed exception.
  - `finish()` restores the interrupt flag and then throws the OOM.
  - The new `case fatal: OutOfMemoryError` in `guarded` attaches the iterator `error` and rethrows the same OOM object.
  - Calling `close()` again does nothing because `cleanupAttempted` is already set. So a later `pending.close()` does not throw the OOM a second time.
- [x] **Exception priority stays consistent, with no self-suppression and no cycles.**
  - `error` is caught as an `Exception` and `fatal` is an `Error`, so they can never be the same object.
  - `Drain.record` never attaches an OOM to a lower-priority exception, so the new `suppressDistinct(fatal, error)` cannot create a cycle.
  - When the original error is an `InterruptedException`, the interrupt flag survives through `Drain`'s constructor and `finish()`.
  - The thrown type and object are the same as before. The only change is that the iterator failure is now attached as a suppressed exception instead of being lost.
- [x] **The shared drain budget behaves exactly as before.**
  - The old formula was `min(drainBudget - (now - started), cleanup.budget - (now - cleanup.started))`. The new one is `drainBudgetNanos - max(now - started, now - cleanup.started)`.
  - These are equal because `cleanup.budget` was always the closing scope's inherited budget. Draining only recurses into `children` attached through `parent`, and each child takes `parent.drainBudgetNanos`.
  - When a child closes itself and the parent closes later, the child keeps its first `drainStarted`, so its deadline is not renewed. This matches the `VerifyClients` assertions: "within 1500 ms", child close under 3 s, then parent close under 1 s.
- [x] **The outstanding async worker count is accurate.**
  - `cancel()` sets `closed`/`cancelled` and counts down `asyncStopped` while holding the same lock as `withAsyncAdmission`. After cancel, no new admissions are possible, so `getCount == 0` exactly when `activeAsync == 0`.
  - The new single read under the lock gives the same result as the old check, without the old race that could report "(0 outstanding)".
  - The "(1 outstanding)" test is deterministic because the handler stays blocked on `release` until the `finally` block.
- [x] **The encapsulation changes break nothing.**
  - Only `Scope` used to override `boundedScope`, so matching on `owner match { case scope: Scope => ... }` gives the same parent.
  - A grep of `core/src` and `cognitive/src` finds no remaining uses of `boundedScope`, `attachedChildren`, `drainBudget`, `drainNanos` or `.cancelled`.
  - The only callers of `mapWithAbortStarter` are in `VerifyClients.scala`, and all now pass a `FiniteDuration`.
  - The `CancellableRequests$Scope`/`await` stack-frame check in `core/src/test/scala/com/microsoft/azure/synapse/ml/io/split1/VerifyCancellableRequests.scala` still works. `await` is not private, and the class's bytecode name is unchanged.
- [x] **Downstream cancellation and retry behavior is unchanged.**
  - The base `RequestCancellation.withRegisteredRequest` now calls `checkThread()` and the instance `checkCancelled()`.
  - The only caller is `CancellableRequests.withRequest`, which runs it on `RequestCancellation.current`. That object is the active owner, a fresh per-task instance, or `Unowned`, so the cancelled flag and message match the old static check.
  - The production path is unchanged: `HTTPTransformer.transformRequests` → `sendCancellableRequestsWithContext` → `CancellableRequests.map`. The scaladoc in `HTTPClients.scala` matches the behavior.
- [x] **The new CU assertion matches the code.**
  - `attempts == 1` in `ContentUnderstandingThrottlingSuite` holds because `ContentUnderstandingThrottling.retry(enabled = false)` runs `attempt` once, and `ContentUnderstandingFabricAuth.exchange(None, ...)` calls `send` once.
  - The named `sharedAnalyzer`/`sharedModels` arguments match parameters 7 and 8 of `ContentUnderstandingProtocol.Settings`.
- [x] **The new tests are deterministic and would catch a regression.**
  - **Fatal abort startup test:** the request snapshot is taken before `shutdownNow`, and worker 1 throws only after worker 2 has registered its request. Without the fix, `iteratorFailure` would be missing from the suppressed list.
  - **Owner completion or kill reason test:** it passes whichever of the task-completion listener and the cancellation watch closes the scope first, because `Scope.cancellationMessage` uses the owner's message whenever the owner is cancelled.
- [x] **Other possible problems considered and dismissed:**
  - If the same exception object were both the iterator failure and a signal failure, it would appear twice in the suppressed list. This is cosmetic only; before the fix, the iterator failure was lost entirely.
  - Other `Error` types thrown from `close()`, and a recorded failure in `finish()` replacing an `Error` already being thrown, both behave the same as before this patch.
  - The known loss of the transport cause in the bounded retry path is pre-existing and outside this fix.
- [ ] **Tests not run here.** This was a read-only review. I relied on the supplied validation results: 130 targeted tests passed, plus a negative control run.

## Driver Decision

{
  "tier": "Medium",
  "source": "Existing independent six-lens gate; human explicitly requested a fix and review loop until clean.",
  "changeSize": "Six files, narrowly scoped to attempt 12 cancellation-cleanup fixes and their regression tests.",
  "cyclomaticComplexity": "Concurrent cleanup failure priority, cancellation state, inherited deadlines and asynchronous worker accounting.",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": ["claude-opus-5.5"],
  "reasoning": "low,medium,high,xhigh,max; highest selected; exact live catalog supports max.",
  "rationale": "Retain the previously approved complementary Anthropic reviewer after Carbon failed to produce verdicts. Anthropic identifies Opus as its frontier coding family; Opus 5.5 is available in the live catalog.",
  "modelAccess": "Established enterprise-managed Microsoft GitHub Copilot CLI route, read-only reviewer, no yolo, no vendor API or additional repository.",
  "overrideSource": "User requested review-code and a fix-delta plus downstream impact scope, not unrelated pre-existing issues.",
  "gate": "Attempt 13, stage attempt 1: six independent lenses on one frozen fix-only diff. All required verdicts must be clean before commit/push.",
  "validation": "Root Scala main/test style and compile pass. 130 tests passed with no skips: 33 core VerifyClients, 51 CU submission/throttling, two no-replay, 41 bounded HTTP/retry, two AI Spark cancellation and one AI Spark preflight. Negative control removing fatal-error preservation fails the new test by losing the iterator exception. Prior candidate passed 215 distinct Scala cases and six PySpark cancellation combinations.",
  "sourceDiffSha256": "51EECDE46611ED26D07B207D7C8A7E507658111B12B034893BD9C9FAFDA34279",
  "priorCandidateSha256": "4E242C68DD48E613974F90D1378C796431EDB876BE4C363D6A0E9E561B99002C",
  "baseCommit": "5979e735373fe0dec6b4a7e0b2e01a897f2645e9"
}

## Driver resolution of attempt 12

- **Fatal cleanup and priority:** the fatal abort-start error remains primary and retains the iterator error and earlier
  cleanup errors as suppressed. A deterministic regression test checks both; removing the fix makes it fail.
- **Async count:** the close decision and its outstanding-worker count now use one synchronized read; the blocked
  worker test checks the reported count.
- **Nested budgets and ownership:** use a finite-duration root budget inherited by children, preserve the earlier drain
  start, hide the concrete scope, and check the owner itself. Tests cover child detachment, the inherited limit and the
  task's completion and kill messages.
- **Test and documentation polish:** the CU interceptor counts dispatch attempts, the close contract mentions fatal
  abort-start failure, and the worker-context seam explains its production default.
- **Core retry transport cause:** this was explicitly identified as pre-existing, not introduced by the fix, and is
  outside the requested review scope. The new retry test asserts cancellation and no replay, not loss of the cause.

Verification: 130 targeted Scala tests passed without skips, along with main/test style and compilation. All six
attempt 13 lenses returned `clean` on the same fix diff; their tool requests contained no prior-report path matches.
