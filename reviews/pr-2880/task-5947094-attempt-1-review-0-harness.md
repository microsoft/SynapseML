---
producer: "review-code"
schema_version: 1
tier: "Low"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: null
round: 0
timestamp: "2026-12-03T17:36:00Z"
outcome: "clean"
reviewer_model: "claude-opus-5.5"
input_sha256: "3ed21b2c89cd09486e479ddd32c4bae14676a6fcd11d4ab95d8fbf5a4304dd7c"
---

## Provenance Summary
- **Tier**: Low
- **Round**: 0 (harness, not a lens)
- **Outcome**: clean

## Provenance Checklist
- [x] Input snapshot recorded: SHA-256 `3ed21b2c89cd09486e479ddd32c4bae14676a6fcd11d4ab95d8fbf5a4304dd7c`.
- [x] Supplied harness response or failure diagnostic preserved below.

## Harness Response

## Review Summary
- **Round**: 0
- **Theme**: Low harness review
- **Mode**: resolved-plan
- **Model**: claude-opus-5.5
- **Artifact**: reviews\pr-2880\task-5947094-attempt-1-review-0-harness.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] **Scope matches the request.** The only hunk (`@@ -205,8 +205,9 @@`) in `docs/Explore Algorithms/AI Services/AI Defaults.md` replaces the two-line Fabric note with the three-line note now at lines 208–210. The following are unchanged: the section opener (line 161), the `apply_to` example and signatures, the "Only the `content_understanding` scope…" paragraph (line 193 onward) and the `modelDeployments` paragraph (lines 203–206). No API, example or code was changed.
- [x] **"Requires an explicit … endpoint … including Fabric" is accurate.** `ContentUnderstanding.scala:108-110` runs `require(isSet(url), "Content Understanding requires an explicit endpoint…")`. On Fabric, `CognitiveServicesBaseNoHandler` only sets a param *default*: `CognitiveServiceBase.scala:727-728` calls `setDefaultInternalEndpoint`, which at 277-278 calls `setDefault(url, …)`. That default never satisfies `isSet`. Every entry point applies the check:
  - `transform`/`transformSchema`, through `validateInputSchema` (line 264);
  - `settings()` (line 126);
  - `createAnalyzer` and `getAnalyzer`, through `validateManagement()` (lines 440, 479-496).

  The test at `ContentUnderstandingSuite.scala:581-584` checks that a stage with `setDefaultInternalEndpoint("https://fabric.invalid")` and no endpoint throws `IllegalArgumentException` in `transformSchema`.
- [x] **"Does not discover a managed Fabric … identity" is accurate.** `ContentUnderstanding.scala:80-83` makes `transferGlobalParamsToParamMap()` a no-op and overrides `getFabricFallbackAuthHeader` to return `None` unconditionally. This bypasses the base MWC-token fallback at `CognitiveServiceBase.scala:542-549`, so `addHeaders` (lines 557-571) never attaches a Fabric token for this stage. The `FabricAuthMarkerHeader` set at `ContentUnderstanding.scala:346-347` is only an internal provenance marker for row-column credentials and is stripped before sending. `ContentUnderstandingSubmissionSuite.scala:39-40` asserts it never reaches the wire. `ContentUnderstandingSuite.scala:597-608` asserts that global `OpenAIDefaults` URL/key/version never supply CU settings and that no `ocp-apim-subscription-key` header is sent.
- [x] **The generic word "credentials" fits what the stage supports.**
  - The stage's auth parameters are `subscriptionKey`, `AADToken`, `CustomAuthHeader`, `customHeaders` and `telemHeaders` (`ContentUnderstanding.scala:88-89`).
  - The `content_understanding` defaults scope supplies only `apiKey`, which maps to `subscriptionKey` (`AIDefaults.scala:135-137`).
  - `applyContent` (`AIDefaults.scala:175-186`) sets the endpoint on the copy with `result.setEndpoint` and the key with `stage.set`.

  So values supplied through `apply_to` become explicit params on the copy. "Explicit … endpoint and credentials" therefore does not contradict the `apply_to` example above it. It also does not suggest that the defaults scope can carry Entra tokens.
- [x] **The note does not present keyless Fabric support as available.** It only says no managed Fabric endpoint or identity is discovered and does not mention planned or preview keyless support. This matches `docs/Explore Algorithms/AI Services/Content Understanding.md:24-28`, which says the contribution excludes "Fabric-managed authentication or billing". It also matches lines 122-126 there: explicit `setAADToken` only, and the connector does not "borrow Fabric or global OpenAI credentials".
- [x] **The note is consistent with the rest of AI Defaults.md.**
  - Line 52 ("Native APIs and Content Understanding remain isolated") stays consistent. Using plain "Content Understanding" rather than "native Content Understanding" avoids confusion with this page's use of "Native" for `systemone`/`decisions` (lines 52, 134).
  - The Fabric fallback statements at lines 126-132 apply only to `AIPrompt`, `AISystemOne` and `OpenAIDecisions`.
  - Lines 143-145 refer only to *existing* discovery, which CU never had, so they do not contradict the new note and are outside the requested scope.
- [x] **The old claim survives nowhere else.** Searches across `docs/` and `cognitive/src/` for the old wording ("leave the Foundry endpoint", "managed Fabric Content Understanding", "retains its own runtime") found nothing. There is no versioned `website/**/AI Defaults.md` copy. The Python `apply_to` docstring (`AIDefaults.py:223-228`) and the Scala `applyTo` Scaladoc (`AIDefaults.scala:312`) make no Fabric claims that would need a matching change.
- [x] **Wording and format check out.** The new note is two declarative sentences, wrapped at about 80 columns like the surrounding prose. It sits in the same place as the old note, before "To clear settings:" (line 212), and leaves Markdown structure and headings unchanged.
- [ ] **Not executed: tests, `git diff --check`, and fetching Rana's comment.** I had read-only tools and ran no commands. I relied on the supplied evidence that `git diff --check` passed; automated tests were intentionally not run for this prose-only change. I did not fetch Rana's GitHub comment (#2815 issuecomment-7363501037); the requirements were taken from the resolved plan as given.

## Driver Decision

{
  "tier": "Low",
  "source": {
    "tier": "Driver complexity assessment: prose-only, one note",
    "reviewer": "Explicit driving-human selection of Opus 5.5",
    "reasoning": "Exact live model catalog ID advertises max; installed CLI supports max selection"
  },
  "changeSize": "One documentation note, three added lines and two removed",
  "cyclomaticComplexity": "No executable behavior or examples changed",
  "rationale": "One full-diff review is proportionate; the human selected the exact reviewer",
  "primaryModel": "gpt-6.1-sol",
  "reviewers": ["claude-opus-5.5"],
  "reasoning": {"supportedIntersection": ["low", "medium", "high", "xhigh", "max"], "selectedMaximum": "max"},
  "modelAccess": {
    "accountClass": "Microsoft enterprise-managed GitHub Copilot account",
    "route": "Authenticated installed Copilot CLI, CAPI; no direct provider API",
    "authorizationSource": "Installed CLI lastLoggedInUser metadata matches the active Microsoft enterprise Copilot session; driving human explicitly selected Opus",
    "restrictions": "Read-only reviewer tools; no yolo; runtime model identity must match requested exact ID"
  },
  "overrideSource": "User: for docs just use opus 5.5",
  "reviewedCommit": "ab4afe374aad9ab509fac68e0dd078aa5e6810b6",
  "baseCommit": "09b68e15928600019eb48d619a5d48c49aa678e8",
  "topLevelAttempt": 1,
  "concurrency": "One reviewer, independent of all six CI lenses",
  "recovery": "At most one retry for a transient transport failure; no provider substitution"
}

## Driver resolution and publication provenance

The original reviewer response and verdict above are retained. The
original Resolution Log placeholders are historical; the dispositions
below record the final resolution. Machine-local path prefixes and trailing whitespace
were normalized for publication. Raw originals, inputs, transports
and receipts remain in external session evidence.
Original generated report SHA-256: `60729b34bcc54e7b92f9e445e5873143591402302fd910fd1356bbd7bf3a728c`.

These reports originated under closed preliminary PR #2880. Their
numbered directory, attempt/round/model filenames and input hashes
are intentionally preserved; relocation is not a new review.

Reviewed source commit: `ab4afe374aad9ab509fac68e0dd078aa5e6810b6`.
Base commit: `09b68e15928600019eb48d619a5d48c49aa678e8`.
The delivery source is byte-identical to the reviewed one-note
diff; the apply_to paragraph and executable code are unchanged.
One Low full-diff Opus 5.5 review returned CLEAN. No second
docs review was run. Whitespace validation passed; executable
tests were not run for this prose-only correction.

### Effective effort decision

```json
{
  "tier": "Low",
  "source": {
    "tier": "Driver complexity assessment: prose-only, one note",
    "reviewer": "Explicit driving-human selection of Opus 5.5",
    "reasoning": "Exact live model catalog ID advertises max; installed CLI supports max selection"
  },
  "changeSize": "One documentation note, three added lines and two removed",
  "cyclomaticComplexity": "No executable behavior or examples changed",
  "rationale": "One full-diff review is proportionate; the human selected the exact reviewer",
  "primaryModel": "gpt-6.1-sol",
  "reviewers": [
    "claude-opus-5.5"
  ],
  "reasoning": {
    "supportedIntersection": [
      "low",
      "medium",
      "high",
      "xhigh",
      "max"
    ],
    "selectedMaximum": "max"
  },
  "modelAccess": {
    "accountClass": "Microsoft enterprise-managed GitHub Copilot account",
    "route": "Authenticated installed Copilot CLI, CAPI; no direct provider API",
    "authorizationSource": "Installed CLI lastLoggedInUser metadata matches the active Microsoft enterprise Copilot session; driving human explicitly selected Opus",
    "restrictions": "Read-only reviewer tools; no yolo; runtime model identity must match requested exact ID"
  },
  "overrideSource": "User: for docs just use opus 5.5",
  "reviewedCommit": "ab4afe374aad9ab509fac68e0dd078aa5e6810b6",
  "baseCommit": "09b68e15928600019eb48d619a5d48c49aa678e8",
  "topLevelAttempt": 1,
  "concurrency": "One reviewer, independent of all six CI lenses",
  "recovery": "At most one retry for a transient transport failure; no provider substitution"
}
```
