---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 11
stage_attempt: 1
round: 1
timestamp: "2026-12-07T17:52:31Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "1e2e4f1dc31d32c9b6f61c5e893757dbd80ca75217d81ab27baf3d7807063b8d"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2885\task-5951865-attempt-11-stage-attempt-1-review-1-claude-opus-5.5.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Owner model** (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/RequestCancellation.scala`, lines 12–90):
  - `current` (lines 62–65) uses the propagated owner first, then a task-only owner, then `Unowned`.
  - `withOwner` (lines 83–89) restores or removes the thread-local on every exit path.
  - `checkCancelled(cause)` (lines 75–81) attaches the cause to a newly created exception.
  - `Watch` (lines 34–52) claims a tick only by cancelling its own handle. It does this under the lock that `start()` holds. So `onCancel` runs at most once, and never after the caller has cancelled the handle.
- [x] **Scope admission and registration races** (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/CancellableRequests.scala`, lines 133–185 and 247–261):
  - Async admission (`withAsyncAdmission`) and `cancel()` use the same scope monitor. No handler can be admitted after the drain sees zero active handlers.
  - `withRegisteredRequest` adds the request before checking. `cancel()` sets `cancelled` before taking its snapshot. So every request is either aborted or rejected.
  - `attach` rejects new children once the parent is cancelled.
  - Locks are always taken `cleanupLock` before the scope monitor, and parent before child. I found no reverse order, so there is no deadlock cycle with the Watch or executor locks.
- [x] **Close contract** (same file, lines 263–334):
  - One deadline is shared through `drainStarted` and the earliest `Drain.started`.
  - Interrupted waits are retried only while budget remains. The interrupt flag is restored in `finish()`.
  - A parent re-drains a failed child without restarting its deadline. A scope detaches from its parent only when no non-interrupt cleanup failure was recorded.
  - So a normal return from `close()` means the abort finished, the worker pool terminated, and admitted async work stopped, for the scope and all attached descendants. Otherwise `close()` throws `IllegalStateException` or `InterruptedException` within the shared budget of about 5 seconds.
  - Three trade-offs are accepted and documented, and all still report failure within the shared budget: an interrupted root closer keeps waiting for the full budget; a failure to start the abort thread (OutOfMemoryError wrapped, lines 229–245) is reported after children are cancelled; native DNS work can outlive cancellation.
- [x] **Async client propagation** (`core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala`, lines 50–95):
  - `runWorker` installs the captured owner and admits work through `withAsyncAdmission`. It converts `InterruptedException` so the future's promise still completes.
  - The iterator checks the captured owner before pulling input. Futures still queued after close are rejected at admission.
  - Behavior for task-only and `Unowned` owners matches the previous behavior.
  - The deprecated `private[ml]` forwarders (lines 51 and 56) have no callers in any module `src` tree. `build.sbt` sets no `scalacOptions` (so no lint or fatal warnings). The forwarders and their empty `since` therefore have no build or runtime effect.
- [x] **CU request cleanup ownership** (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstandingProtocol.scala`, lines 116–148):
  - A single `claimed` compare-and-set makes the deadline abort, the cancellation abort and `releaseConnection` mutually exclusive. This removes the old race between checking and releasing.
  - Only the deadline sets `expired`, and it does so before `abort()`. A cancellation abort is no longer reported as `OperationTimedOut`.
  - The watch is registered before the new synchronous check before dispatch (line 366). That check covers the 50 ms before the first poll. A `CancellationException` thrown there still releases the request in `finally`.
- [x] **No replay and per-operation clients** (same file: `exchange` at lines 323–347, the IOException and UnknownHost branches at lines 380–400, `withClient` at lines 406–420, `rowHandler` at lines 670–690, which catches only `ContentUnderstandingException`; `ContentUnderstandingFabric.scala`: `token` at lines 107–115 rethrows `CancellationException`):
  - Cancellation after an uncertain write propagates without a retry.
  - A token refresh after a Fabric 401 cannot resend the request once the owner is cancelled.
  - Each operation still builds its own client with retries disabled.
- [x] **Other CU callers of `checkInterrupted()`**:
  - `ContentUnderstandingBudget.scala` (`pause`, lines 32–54) and `ContentUnderstandingDnsResolver.scala` (lines 31–95 and 123–152) now also stop when a bounded scope is cancelled.
  - DNS waiters are removed in `finally` on every exit path.
  - The documented limit that native DNS lookups can outlive cancellation is unchanged (`docs/Explore Algorithms/AI Services/Content Understanding.md`, lines 446–450).
  - `ContentUnderstandingTransport.scala` (lines 40–51) only marks that writing started. So an abort-induced failure is always an IOException, and the new cause assertion is deterministic.
- [x] **Tests traced against the implementation** (not executed by this reviewer):
  - `ContentUnderstandingSubmissionSuite.scala`, tests at lines 37, 57 and 79.
  - `ContentUnderstandingThrottlingSuite.scala`, tests at lines 34, 60, 87 and 121. The tests at lines 34 and 60 would fail without the line 366 guard, because one uses a no-op abort and the other uses the default (not budget-aware) DNS resolver.
  - `VerifyClients.scala`: same-exception signalling (line 200), abort-thread start failure (217), owner restore (342), rejected attach to a closed owner (515), and a child's deadline not being restarted (527).
  - `VerifyBoundedRequests.scala` (lines 216–262): an interrupted closer drains for the full shared budget and restores the interrupt flag. This matches `docs/Explore Algorithms/OpenAI/Unified AI prompting.md`, lines 649–662.
- [x] **Removed or renamed APIs**: there are no remaining references to the `AsyncClient` task-context helpers, `CancellableRequests.Active` or `Deadline.fired` in the core, cognitive, lightgbm, vw, deep-learning or opencv `src` trees. No test asserts the replaced cancellation messages.
- [x] **Validation evidence**: the caller reported that Scala style and compile passed for main and test code, and that 123 targeted tests passed with none skipped. I treated this as reported evidence only; I did not run any commands in this review.

## Driver Decision

{
  "tier": "Medium",
  "source": "Existing Medium tier; human explicitly requested one full six-reviewer publication pass",
  "changeSize": "Nine Scala source and test files across core and cognitive",
  "cyclomaticComplexity": "Cross-thread ownership, cancellation races, deadline and no-replay invariants with bounded localized scope",
  "rationale": "OpenAI primary, complementary Anthropic. Anthropic models overview recommends Opus 5.5 for agentic coding; Fable is not offered in live catalog. Six independent lenses on one frozen source diff.",
  "primaryModel": "gpt-6.2-astra",
  "reviewers": [
    "claude-opus-5.5"
  ],
  "reasoning": "Live harness low,medium,high,xhigh,max; max confirmed by successful model-specific CLI probe",
  "modelAccess": "Microsoft enterprise-managed session; installed authenticated GitHub Copilot CLI; verified lastLoggedInUser. No vendor API, no yolo.",
  "overrideSource": "User authorized one full pass and conditional draft publication only if clean",
  "reviewedCommit": "Local index based on 61f85a27751112b992822588b577450a1770b8cf; source identified by frozen diff",
  "baseCommit": "5979e735373fe0dec6b4a7e0b2e01a897f2645e9",
  "task": 5951865,
  "sourceDiffSha256": "24B2B83FB2B89587D80463DC9FC83305BEAEE435084DE8F3495882E2B583FC0B",
  "validation": "Rebased target: main/test Scala style and compile passed. 123 targeted tests passed, zero skipped/canceled; 68 core, 49 submission/throttling, 3 deadline, 2 replay, 1 Fabric refresh.",
  "gate": "Attempt 11 stage 1: one full pre-commit pass; six independent reviewers on identical frozen candidate. No retries. Not post-CI signoff."
}
