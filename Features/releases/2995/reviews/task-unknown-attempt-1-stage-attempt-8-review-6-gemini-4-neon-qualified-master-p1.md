---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 8
round: 6
timestamp: "2026-12-17T08:06:04Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "7f85aee65f51bfcebbfec510572f1fc6a837da1e75f2e050b656cd234d13aece"
---

## Review Summary
- **Round**: 6
- **Theme**: Polish & hardening
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-8-review-6-gemini-4-neon-qualified-master-p1.md
- **Issues Found**: 2
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Audited `tools/docgen/docgen/website_markdown.py` (lines 1-350), `tools/docgen/docgen/channels.py` (`WebsiteChannel.process`), and `tools/ci/tests/test_website_doctest.py` for regex backtracking, memory allocations, CommonMark state transitions, naming clarity, and docstring accuracy.
- [x] Audited Fabric snapshot isolation and observability across `project/ReleaseVersion.scala`, `build.sbt`, `pipeline.yaml` (`FabricE2E` variables, `Collect Fabric E2E evidence`, and line 1774), `templates/publish.yml`, `scripts/release/test_release_version.py`, and `tools/ci/tests/test_pipeline_yaml.py`.
- [x] Audited website configuration, landing-page routing, and install/example tests across `website/docusaurus.config.js`, `website/versions.json`, `website/sidebars.js`, `website/versioned_sidebars/version-1.2.1-sidebars.json`, `website/src/installArtifacts.js`, `website/src/pages/index.js`, `website/src/theme/DocumentationTable/index.js`, `website/test/installDocs.test.js`, and `website/test/guideExamples.test.js`.
- [x] Verified version bump consistency, API documentation links, and example fixes across `README.md`, `start`, `core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala`, `tools/docker/**`, `tools/helm/zeppelin/zeppelin-env.sh`, and modified `docs/` guides and notebooks.
- [x] Scanned all 38 Part 1/3 generated Markdown files under `website/versioned_docs/version-1.2.1/` (`Deploy Models/`, `AI Services/`, `Anomaly Detection/`, `Causal Inference/`, `Classification/`, `Deep Learning/`, `Hyperparameter Tuning/`, `LightGBM/`) to confirm zero stale `1.0`/`1.1`/`1.2.0` API or Maven references and zero leaked HTML `<style>` or `style=` attributes while preserving Python `linestyle=` arguments.

## Issues

### Issue 1: Avoid full-remainder string copies and repeated EOF scans in Markdown HTML stripping
- **Severity**: Low
- **File**: `tools/docgen/docgen/website_markdown.py`
- **Line(s)**: 273-286
- **Description**: `_strip_markdown_html_styles` evaluates `"-->" in text[offset:]` on line 284 for each multi-line or unclosed `<!--` line. That slice allocates a copy of the entire remainder of `text`. In addition, lines 275 and 284 scan to the end of `text` again for each later unclosed `<style>` or `<!--` line after an earlier scan already returned no closing token.
- **Risk**: Large Markdown documents with many multi-line comments or unclosed `<!--` or `<style>` lines incur quadratic scan time and quadratic memory allocations in `text[offset:]`.
- **Suggested Fix**: Replace `"-->" in text[offset:]` with `text.find("-->", offset) != -1` and `"-->" in rest[4:]` with `rest.find("-->", 4) != -1`. Track per-call booleans for missing `</style>` and `-->` delimiters so later lines skip redundant scans to EOF after a miss.

### Issue 2: Point the landing-page Docker tab to the versioned release guide instead of Next docs
- **Severity**: Low
- **File**: `website/src/pages/index.js`, `website/test/installDocs.test.js`
- **Line(s)**: `website/src/pages/index.js:448`, `website/test/installDocs.test.js:39-40`
- **Description**: The Docker installation tab on `website/src/pages/index.js` links to `useBaseUrl("docs/next/Reference/Docker%20Setup")`. In `website/versions.json`, `1.2.1` is the default docs version served at `docs/`, and `website/versioned_docs/version-1.2.1/Reference/Docker Setup.md` already contains the identical local-build guide. All other release documentation links on `website/src/pages/index.js` target `docs/`, except the explicit `master` snapshot anchor on line 309. `website/test/installDocs.test.js` enforces the `docs/next/` prefix and validates only `docs/Reference/Docker Setup.md`.
- **Risk**: Readers who click the Docker link from the stable `1.2.1` landing page land on Docusaurus's unreleased `Next` documentation with the unreleased-version warning banner. Subsequent relative links on that page keep readers in `Next` docs instead of `1.2.1`.
- **Suggested Fix**: Change `useBaseUrl("docs/next/Reference/Docker%20Setup")` to `useBaseUrl("docs/Reference/Docker%20Setup")` in `website/src/pages/index.js`. Update `website/test/installDocs.test.js` to match `useBaseUrl("docs/...")` and validate both `docs/Reference/Docker Setup.md` and `website/versioned_docs/version-${currentVersion}/Reference/Docker Setup.md`.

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