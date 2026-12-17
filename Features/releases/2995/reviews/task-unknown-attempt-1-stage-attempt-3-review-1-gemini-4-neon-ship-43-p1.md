---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 1
timestamp: "2026-12-17T09:58:54Z"
outcome: "clean"
reviewer_model: "gemini-4-neon"
input_sha256: "4e6119df74595fb9e938eb37b3461ea6e1142f34c9744441dc4d4a9495f471df"
---

## Review Summary
- **Round**: 1
- **Theme**: Broad sweep
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-1-gemini-4-neon-ship-43-p1.md
- **Issues Found**: 0
- **Verdict**: CLEAN

## Evidence Checklist
- [x] Verified Spark 4.3 runtime preservation and no version bump across `build.sbt`, `environment.yml`, `tools/docker/demo/Dockerfile`, `tools/docker/minimal/Dockerfile`, `tools/docker/demo/init_notebook.py`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntime.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/fabric/FabricWorkspaceRuntimeSuite.scala`, `website/src/installArtifacts.js`, `website/docusaurus.config.js`, `README.md`, and `docs/Get Started/Install SynapseML.md` (Spark `4.3.0`, Scala `2.13.18`, Python `3.15`, JDK 17, Fabric alias `2.2`, version `1.2.0` / `1.2.0-spark4.3`, Spark 4.0 `1.1.3-spark4.0`).
- [x] Verified Scala/Python stage and codegen fixes in `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/translate/DocumentTranslator.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala`, `cognitive/src/test/python/synapsemltest/services/test_ServiceParamPythonBridge.py`, `core/src/main/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalize.scala`, `core/src/test/scala/com/microsoft/azure/synapse/ml/stages/UnicodeNormalizeSuite.scala`, `core/src/main/python/synapse/ml/causal/DiffInDiffModel.py`, and `core/src/test/python/synapsemltest/causal/test_diff_in_diff_model.py`: `DocumentTranslator.setServiceName` converts input before JVM calls and syncs Python `serviceName` and `url`; `UnicodeNormalize.form` rejects invalid and null values via `ParamValidators.inArray`; `DiffInDiffModel` returns plain Python lists for loss histories.
- [x] Verified CI isolation, release publication guards, and workflow pins in `pipeline.yaml`, `project/ReleaseVersion.scala`, `scripts/release/test_release_version.py`, `tools/ci/tests/test_pipeline_yaml.py`, `.github/workflows/codeql.yml`, and `.github/workflows/scorecards.yml`: `SYNAPSEML_FABRIC_SNAPSHOT_ID` strictly validates `<build>-<attempt>` without overriding release tags, `EsrpRelease@14` / `contenttype: Maven` / `AGENT_USE_NODE24: 'true'` apply only to `Release`, `InternalCompat` builds and verifies the PR's own wheel on Python `3.15`, and `github/codeql-action/*` uses commit SHA `819595899d1cfe1cc8699600736abce75d59edb3` (`v4.39.6`).
- [x] Verified security and fail-closed logic in `scripts/release/release_config.py`, `scripts/release/test_release_config.py`, `scripts/release/release_ops.py`, and `scripts/release/test_release_ops.py`: `_check_json_depth` runs in linear time and `strict_json` decodes `bytes`/`bytearray` via `json.detect_encoding` before depth validation; `release_ops.py` omits `--variables` on new OSS Maven runs, migrates preflight-only legacy commands, preserves strict validation on submitted legacy runs, and requires `repository.id` and `repository.type` even when Azure omits `repository.name`.
- [x] Verified docgen exporter, website tests, documentation updates, and notebook schemas in `tools/docgen/docgen/website_markdown.py`, `tools/docgen/docgen/channels.py`, `tools/ci/tests/test_website_doctest.py`, `website/src/pages/index.js`, `website/test/installDocs.test.js`, `website/test/guideExamples.test.js`, `website/test/notebookCode.test.js`, `scripts/bump-version.py`, `scripts/test_bump_version.py`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/Geocoders.scala`, `cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/geospatial/AzMapsSearchSchemas.scala`, `docs/Explore Algorithms/AI Services/Geospatial Services.ipynb`, `docs/Explore Algorithms/AI Services/Quickstart - Flooding Risk.ipynb`, `docs/Explore Algorithms/Deep Learning/Quickstart - Apply Phi Model with HuggingFace CausalLM.ipynb`, `docs/Reference/Docker Setup.md`, `tools/docker/demo/README.md`, and `docs/Quick Examples/transformers/cognitive/_*.md`: exporter matches upstream `master` style stripping, geospatial field paths match Scala schemas, `website/src/pages/index.js` retains the `next` Docker link per sync scope, `EXPECTED_FILES` retain version anchors for `scripts/bump-version.py`, and `published-spark-ports.lock` remains unchanged.
- [x] Confirmed supplied local validation evidence covers 61 Node 24 PR-preview tests, 133 pipeline/SBT-version/website-helper checks, three-runtime 1.2.1 import checks, and five PySpark 4.3 `DocumentTranslator` tests with compile and ScalaStyle checks; this read-only review did not execute commands or tests.

## Driver Decision

Medium precommit review. Merge current master to Spark 4.3 before the release version change. Keep the port runtime, current published references, Fabric policy, CI isolation, guide fixes and updated action pins. Do not bump versions in this sync.. Source 8ba117abc4cc18484628feccbfb56dca3d719a8c, target/merge base 8ba117abc4cc18484628feccbfb56dca3d719a8c, staged tree 1fb63c5e0d0d6e81fd818b3c8ae7fdef27724f08, manifest c91fe22a3e9f29a588b08cae2420ba37b97c9d27effdb59d7a9252b10c47b936.
Repository six-theme requirement and human parallelism; one authorized additional full pass, stage attempt 3, 1 disjoint file-boundary parts under one manifest, six independent lenses per part. All must be clean on this exact tree. The user allows the release feature evidence folder; no ADO task ID.
Driver estimate: broad generated documentation or port sync, bounded version selection and multi-job artifact interactions, no new publisher or runtime architecture. Primary gpt-6.3-astra. Human-selected complementary gemini-4-neon, supported live reasoning levels low,medium,high,xhigh, highest xhigh. Google Choosing a Model guidance for repository engineering and large diffs. Authenticated enterprise GitHub Copilot CLI only, public OSS input; no direct third-party endpoints, private logs, or credentials. No model substitution or retry. Local evidence only; not CI or publication clearance.