"""Validation for the sbt-bootstrap CI hardening wiring in pipeline.yaml.

Ensures the durable fix is actually wired in: every sbt-running job restores the
shared bootstrap cache, the prewarm job exists, the cache keys invalidate on the
bootstrap inputs, and the duplicated inline retry blocks were replaced by the
shared helper. Run with: ``python -m pytest tools/ci/tests/test_pipeline_yaml.py``.
"""

import fnmatch
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from tools.ci.e2e_impact import CU_OUTPUT

REPO_ROOT = Path(__file__).resolve().parents[3]
BUILD_SBT = REPO_ROOT / "build.sbt"
PIPELINE = REPO_ROOT / "pipeline.yaml"
SBT_CACHE_TPL = REPO_ROOT / "templates" / "sbt_cache.yml"
SBT_RETRY = REPO_ROOT / "tools" / "ci" / "sbt_retry.sh"
SBT_VERSION = REPO_ROOT / "tools" / "ci" / "get_sbt_version.sh"
TEST_IMPACT = REPO_ROOT / "tools" / "ci" / "e2e_impact.py"
DATABRICKS_STEPS_TPL = REPO_ROOT / "templates" / "databricks_e2e_steps.yml"
KEY_VAULT_TPL = REPO_ROOT / "templates" / "kv.yml"
FABRIC_KEY_VAULT_TPL = REPO_ROOT / "templates" / "fabric_kv.yml"
PUBLISH_TPL = REPO_ROOT / "templates" / "publish.yml"
CLEAN_ACR_PIPELINE = REPO_ROOT / ".pipelines" / "clean-acr.yml"
PR_VALIDATION = REPO_ROOT / ".github" / "workflows" / "pr-validation.yml"
ARM64_NATIVE_TESTS = REPO_ROOT / ".github" / "workflows" / "arm64-native-tests.yml"
PLUGINS_SBT = REPO_ROOT / "project" / "plugins.sbt"
DEMO_DOCKERFILE = REPO_ROOT / "tools" / "docker" / "demo" / "Dockerfile"
MINIMAL_DOCKERFILE = REPO_ROOT / "tools" / "docker" / "minimal" / "Dockerfile"


def _pipeline_text():
    return PIPELINE.read_text()


def _jobs(node):
    if isinstance(node, dict):
        if "job" in node:
            yield node
        for value in node.values():
            yield from _jobs(value)
    elif isinstance(node, list):
        for value in node:
            yield from _jobs(value)


def _secret_filter(value):
    return set(value.replace(",", " ").split())


def _fabric_certificate_task():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    return next(
        step
        for step in jobs["FabricTestCertificate"]["steps"]
        if step.get("displayName") == "Get Fabric Test Certificate from Key Vault"
    )


def _fabric_certificate_script():
    return _fabric_certificate_task()["inputs"]["inlineScript"]


def _run_fabric_certificate_script(
    tmp_path, account, certificate="dGVzdC1wZng=", az_exit=0
):
    mock_az = tmp_path / "az"
    mock_az.write_text(
        """#!/usr/bin/env bash
printf '%s\\n' "$@" > "$MOCK_AZ_ARGS"
if [ "$MOCK_AZ_EXIT" -ne 0 ]; then
  exit "$MOCK_AZ_EXIT"
fi
printf '%s' "$MOCK_CERTIFICATE"
"""
    )
    mock_az.chmod(0o755)
    az_args = tmp_path / "az-args.txt"
    env = os.environ.copy()
    env.update(
        {
            "PATH": f"{tmp_path}{os.pathsep}{env['PATH']}",
            "FABRIC_CERT_KEY_VAULT_NAME": "test-cert-vault",
            "INTEGRATION_ACCOUNT": account,
            "MOCK_AZ_ARGS": str(az_args),
            "MOCK_AZ_EXIT": str(az_exit),
            "MOCK_CERTIFICATE": certificate,
        }
    )
    result = subprocess.run(
        ["bash", "-c", _fabric_certificate_script()],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    return result, az_args


def test_pipeline_and_templates_parse():
    assert yaml.safe_load(PIPELINE.read_text()) is not None
    assert yaml.safe_load(CLEAN_ACR_PIPELINE.read_text()) is not None
    for tpl in (REPO_ROOT / "templates").glob("*.yml"):
        assert yaml.safe_load(tpl.read_text()) is not None, f"{tpl} failed to parse"


def test_build_has_no_cu_resource_setup_or_diagnostic_only_mode():
    data = yaml.safe_load(_pipeline_text())
    jobs = {job["job"]: job for job in _jobs(data["jobs"])}
    assert "ContentUnderstandingDiagnostic" not in jobs
    for removed in (
        "diagnoseContentUnderstanding",
        "inspectContentUnderstandingDeployments",
        "configureContentUnderstandingDefaults",
        "diagnose_content_understanding",
        "cu-analyzer-diagnostic",
    ):
        assert removed not in _pipeline_text()
    for name in ("CIHelpers", "BuildAndCacheSbt"):
        assert jobs[name].get("condition", "succeeded()") == "succeeded()"


def test_cu_live_validation_reuses_shared_foundry_and_existing_pr_approval():
    data = yaml.safe_load(_pipeline_text())
    job = next(job for job in _jobs(data["jobs"]) if job["job"] == "PythonTests")
    assert job["dependsOn"] == "BuildAndCacheSbt"
    assert job["variables"][CU_OUTPUT] == (
        "$[ dependencies.BuildAndCacheSbt.outputs" f"['detectTestImpact.{CU_OUTPUT}'] ]"
    )
    assert CU_OUTPUT not in job["condition"]
    assert all(CU_OUTPUT not in leg for leg in job["strategy"]["matrix"].values())
    steps = job["steps"]
    credentials = next(
        step
        for step in steps
        if step.get("displayName") == "Fetch shared Foundry key for CU"
    )
    live = next(
        step
        for step in steps
        if step.get("displayName") == "Test Content Understanding live"
    )
    ordinary = next(
        step for step in steps if step.get("displayName") == "Test Python Code"
    )
    packaging = next(
        step for step in steps if step.get("displayName") == "Install and package deps"
    )
    snapshot = next(
        step
        for step in steps
        if step.get("displayName") == "Record CU packaged JARs before coverage rebuild"
    )
    notebook = next(
        step
        for step in steps
        if step.get("displayName")
        == "Test Content Understanding semantic notebook live"
    )
    evidence = next(
        step
        for step in steps
        if step.get("displayName") == "Publish Content Understanding notebook evidence"
    )
    published_tests = next(
        step for step in steps if step.get("task") == "PublishTestResults@2"
    )
    assert steps.index(packaging) < steps.index(snapshot) < steps.index(ordinary)
    assert "sbt publishM2" in packaging["bash"]
    assert (
        "python tools/ci/run_content_understanding_notebook.py --snapshot-jars"
        in snapshot["bash"]
    )
    assert steps.index(ordinary) < steps.index(credentials) < steps.index(live)
    assert steps.index(live) < steps.index(notebook) < steps.index(evidence)
    assert steps.index(notebook) < steps.index(published_tests)
    assert published_tests["condition"] == "succeededOrFailed()"
    assert published_tests["inputs"]["failTaskOnFailedTests"] is True
    assert published_tests["inputs"]["testResultsFiles"] == "**/python-test-*.xml"
    assert credentials["inputs"] == {
        "azureSubscription": "SynapseML OSS Build",
        "keyVaultName": "mmlspark-build-keys",
        "SecretsFilter": "openai-api-key-3",
    }
    for step in (snapshot, credentials, live, notebook):
        assert step["condition"] == (
            "and(succeeded(), eq(variables['PACKAGE'], 'cognitive'), "
            f"eq(variables['{CU_OUTPUT}'], 'true'))"
        )
        assert not step.get("continueOnError", False)
    assert [
        step
        for step in steps
        if CU_OUTPUT in yaml.safe_dump(step)
        or "detectTestImpact" in yaml.safe_dump(step)
    ] == [snapshot, credentials, live, notebook]
    assert live["env"]["CONTENT_UNDERSTANDING_API_KEY"] == "$(openai-api-key-3)"
    assert live["env"]["CONTENT_UNDERSTANDING_TEST_PREVIEW"] == "1"
    assert live["env"]["CONTENT_UNDERSTANDING_ENDPOINT"] == (
        "https://synapseml-openai-3.services.ai.azure.com"
    )
    assert "python tools/ci/run_content_understanding_e2e.py" in live["bash"]
    assert "retryCountOnTaskFailure" not in live
    assert "retryCountOnTaskFailure" not in notebook
    assert "python tools/ci/run_content_understanding_notebook.py" in notebook["bash"]
    assert (
        notebook["env"]["CONTENT_UNDERSTANDING_API_KEY"]
        == live["env"]["CONTENT_UNDERSTANDING_API_KEY"]
    )
    assert (
        notebook["env"]["CONTENT_UNDERSTANDING_ENDPOINT"]
        == live["env"]["CONTENT_UNDERSTANDING_ENDPOINT"]
    )
    assert notebook["env"]["CONTENT_UNDERSTANDING_OUTPUT_PATH"] == (
        "$(Agent.TempDirectory)/cu-semantic-notebook"
    )
    assert evidence["task"] == "PublishPipelineArtifact@1"
    assert "succeededOrFailed()" in evidence["condition"]
    assert "eq(variables['PACKAGE'], 'cognitive')" in evidence["condition"]
    assert "eq(variables['cuNotebookEvidenceReady'], 'true')" in evidence["condition"]
    assert evidence["inputs"]["targetPath"] == (
        "$(Build.SourcesDirectory)/target/cu-semantic-notebook"
    )
    assert "CONTENT_UNDERSTANDING_API_KEY" not in ordinary.get("env", {})


def _azure_subscriptions(node):
    if isinstance(node, dict):
        inputs = node.get("inputs")
        if isinstance(inputs, dict) and "azureSubscription" in inputs:
            yield inputs["azureSubscription"]
        for value in node.values():
            yield from _azure_subscriptions(value)
    elif isinstance(node, list):
        for value in node:
            yield from _azure_subscriptions(value)


def test_public_pipeline_uses_only_its_dedicated_service_connections():
    # The public pipeline has its own Azure service connection, separate from
    # internal pipelines.
    files = [PIPELINE, *sorted((REPO_ROOT / "templates").glob("*.yml"))]
    used = {
        name
        for path in files
        for name in _azure_subscriptions(yaml.safe_load(path.read_text()))
    }
    assert used == {"SynapseML OSS Build", "SynapseMLFabricTestCreds"}


def test_release_ci_includes_version_bump_regressions():
    workflow = yaml.safe_load(
        (REPO_ROOT / ".github" / "workflows" / "pr-validation.yml").read_text()
    )
    steps = workflow["jobs"]["compile-and-lint"]["steps"]
    release_step = next(
        step
        for step in steps
        if step.get("name") == "Exercise release tooling without publication"
    )
    commands = [shlex.split(line) for line in release_step["run"].splitlines()]
    pytest_command = next(
        command for command in commands if command[:3] == ["python", "-m", "pytest"]
    )
    assert {
        "scripts/release",
        "scripts/test_bump_version.py",
        "tools/ci/tests/test_pipeline_yaml.py",
    } <= set(pytest_command)
    assert "-k" not in pytest_command
    install = next(
        command
        for command in commands
        if command[:4] == ["python", "-m", "pip", "install"]
    )
    assert {"pytest", "pyyaml", "hypothesis"} <= set(install)
    checkout = next(
        step for step in steps if step.get("uses", "").startswith("actions/checkout@")
    )
    assert checkout.get("with", {}).get("fetch-depth") == 0


def test_pipeline_has_no_release_branch_replay():
    text = _pipeline_text()
    data = yaml.safe_load(text)
    jobs = {job["job"] for job in _jobs(data["jobs"])}
    assert "ReleaseBranchCompat" not in jobs
    assert "releaseCompatRequired" not in text
    assert not (REPO_ROOT / ".pipelines" / "release-compat-prerequisites.txt").exists()


@pytest.mark.parametrize("event", ["trigger", "pr"])
def test_direct_spark43_validation_remains_enabled(event):
    data = yaml.safe_load(_pipeline_text())
    assert "spark4.3" in data[event]["branches"]["include"]
    jobs = {job["job"] for job in _jobs(data["jobs"])}
    assert {"BuildAndCacheSbt", "Style", "UnitTests", "PythonTests", "Release"} <= jobs


def test_build_has_canonical_maven_central_fallback():
    build = "\n".join(
        line
        for line in BUILD_SBT.read_text().splitlines()
        if not line.lstrip().startswith("//")
    )
    resolver = (
        r'"Maven Central fallback"\s+at\s+' r'"https://repo\.maven\.apache\.org/maven2"'
    )
    active_setting = (
        rf"ThisBuild\s*/\s*resolvers\s*"
        rf"(?:\+=\s*{resolver}|\+\+=\s*Seq\s*\([^)]*{resolver}[^)]*\))"
    )
    assert len(re.findall(active_setting, build, flags=re.DOTALL)) == 1


def test_sbt_cache_template_exists_and_parses():
    assert SBT_CACHE_TPL.exists()
    data = yaml.safe_load(SBT_CACHE_TPL.read_text())
    steps = data["steps"]
    tasks = [s for s in steps if s.get("task", "").startswith("Cache@2")]
    assert len(tasks) == 3, "expected boot + ivy + Coursier cache steps"
    keys = [t["inputs"]["key"] for t in tasks]
    paths = [t["inputs"]["path"] for t in tasks]
    # Boot cache invalidates on the pinned sbt version.
    assert any("build.properties" in k and "sbtboot" in k for k in keys)
    # Dependency caches invalidate on every root/project sbt definition.
    dependency_keys = [k for k in keys if "sbtboot" not in k]
    assert all("project/*.sbt" in k for k in dependency_keys)
    assert all("**/build.sbt" in k for k in dependency_keys)
    assert all("project/**/*.scala" in k for k in dependency_keys)
    assert any(".sbt/boot" in p for p in paths)
    assert any(".ivy2/cache" in p for p in paths)
    assert any(".cache/coursier" in p for p in paths)
    assert all(t["inputs"].get("cacheHitVar") for t in tasks)
    # Cache miss/corruption must fall back safely, not fail the job.
    for t in tasks:
        assert t.get("continueOnError") is True
    fallback_scripts = [
        s.get("bash", "")
        for s in steps
        if isinstance(s, dict) and s.get("displayName") == "Ensure sbt cache is usable"
    ]
    assert len(fallback_scripts) == 1
    fallback_script = fallback_scripts[0]
    stagger_export = "export SBT_SETUP_MAX_STAGGER_SECONDS=0"
    assert stagger_export in fallback_script
    assert 'bash "$SBT_RETRY_SCRIPT_PATH" update' in fallback_script
    assert fallback_script.index(stagger_export) < fallback_script.index(
        'bash "$SBT_RETRY_SCRIPT_PATH" update'
    )
    assert 'if [ "$exact_hit" != "true" ]' in fallback_script
    parameters = {parameter["name"]: parameter for parameter in data["parameters"]}
    assert parameters["retryScriptPath"]["default"] == "tools/ci/sbt_retry.sh"

    fallback_step = next(
        s
        for s in steps
        if isinstance(s, dict) and s.get("displayName") == "Ensure sbt cache is usable"
    )
    for cache_hit_var in (
        "SBT_BOOT_CACHE_RESTORED",
        "SBT_IVY_CACHE_RESTORED",
        "SBT_COURSIER_CACHE_RESTORED",
    ):
        assert f"$({cache_hit_var})" in fallback_step["env"].values()
    assert (
        fallback_step["env"]["SBT_RETRY_SCRIPT_PATH"]
        == "${{ parameters.retryScriptPath }}"
    )


def test_sbt_retry_script_referenced_and_exists():
    assert SBT_RETRY.exists()
    assert SBT_VERSION.exists()
    txt = _pipeline_text()
    assert "tools/ci/sbt_retry.sh" in txt
    assert "tools/ci/get_sbt_version.sh" in txt


def test_publish_template_repairs_poisoned_cache_before_packaging():
    data = yaml.safe_load(PUBLISH_TPL.read_text())
    script = next(
        step for step in data["steps"] if step.get("displayName") == "Publish Artifacts"
    )["inputs"]["inlineScript"]
    recovery = "SBT_SETUP_MAX_STAGGER_SECONDS=0 bash tools/ci/sbt_retry.sh update"

    assert recovery in script
    assert script.index(recovery) < script.index("sbt packagePython")
    assert script.index("sbt packagePython") < script.index("sbt publishBlob")


def test_no_dormant_ivy_cache_placeholders_remain():
    txt = _pipeline_text()
    assert "ivy_cache" not in txt, "dormant ivy_cache placeholders should be replaced"


def test_no_duplicated_inline_setup_retry_remains():
    txt = _pipeline_text()
    # Old duplicated idioms removed in favour of the shared helper.
    assert "retry_sbt_setup()" not in txt
    assert '(timeout 5m sbt setup) || (echo "retrying"' not in txt


def test_prewarm_job_present():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    assert "BuildAndCacheSbt" in jobs
    assert "BuildAndCacheCondaEnv" not in jobs
    prewarm = jobs["BuildAndCacheSbt"]
    assert prewarm.get("condition", "succeeded()") == "succeeded()"
    cache_steps = [
        step
        for step in prewarm["steps"]
        if isinstance(step, dict) and step.get("template") == "templates/sbt_cache.yml"
    ]
    assert len(cache_steps) == 1
    assert cache_steps[0]["parameters"] == {
        "prewarm": True,
        "maxAttempts": 7,
        "maxBackoffSeconds": 180,
    }


def test_release_tags_require_explicit_maven_pipeline_queue():
    data = yaml.safe_load(_pipeline_text())
    assert "tags" not in data["trigger"]


def test_databricks_e2e_uses_fail_open_pr_impact_detection():
    assert TEST_IMPACT.exists()
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    prewarm = jobs["BuildAndCacheSbt"]
    databricks_cpu = jobs["DatabricksCPUE2E"]
    databricks_gpu = jobs["DatabricksGPUE2E"]

    detection_steps = [
        step
        for step in prewarm["steps"]
        if isinstance(step, dict) and step.get("name") == "detectTestImpact"
    ]
    assert len(detection_steps) == 1
    detection_script = detection_steps[0]["bash"]
    assert "python3 tools/ci/e2e_impact.py" in detection_script
    assert "set -euo pipefail" in detection_script

    for job, suite in ((databricks_cpu, "Cpu"), (databricks_gpu, "Gpu")):
        condition = job["condition"]
        assert "succeeded()" in condition
        assert "variables.runTests" in condition
        assert "parameters.testDatabricksE2E" in condition
        assert (
            "dependencies.BuildAndCacheSbt.outputs"
            f"['detectTestImpact.runDatabricks{suite}E2E']"
        ) in condition
        assert "DATABRICKS_SUITE" not in condition
        assert job["steps"] == [{"template": "templates/databricks_e2e_steps.yml"}]

    assert len(databricks_cpu["strategy"]["matrix"]) == 5
    assert "strategy" not in databricks_gpu
    assert (
        databricks_gpu["variables"]["TEST-CLASS"]
        == "com.microsoft.azure.synapse.ml.nbtest.DatabricksGPUTests"
    )

    steps = yaml.safe_load(DATABRICKS_STEPS_TPL.read_text())["steps"]
    assert any(step.get("displayName") == "E2E" for step in steps)
    assert any(step.get("displayName") == "Publish Test Results" for step in steps)


def test_native_workload_runs_without_fabric_access_but_never_submits_a_job():
    data = yaml.safe_load(_pipeline_text())
    jobs = {job.get("job"): job for job in _jobs(data["jobs"])}
    misc = jobs["UnitTests"]["strategy"]["matrix"]["misc"]["TEST_CLASSES"].split()
    assert "com.microsoft.azure.synapse.ml.nbtest.FabricNativeProbeSuite" in misc
    assert "com.microsoft.azure.synapse.ml.nbtest.FabricNativeTests" not in misc


def test_fabric_snapshot_is_private_to_one_build_and_job_attempt():
    data = yaml.safe_load(_pipeline_text())
    fabric = next(job for job in _jobs(data["jobs"]) if job["job"] == "FabricE2E")
    variable = "SYNAPSEML_FABRIC_SNAPSHOT_ID"
    snapshot_id = fabric["variables"].pop(variable)
    assert snapshot_id == "$(Build.BuildId)-$(System.JobAttempt)"
    # Only the evidence collector may read the variable in the pipeline itself.
    collector = next(
        step
        for step in fabric["steps"]
        if step.get("displayName") == "Collect Fabric E2E evidence"
    )
    assert variable in collector["bash"]
    assert yaml.safe_dump(data).upper().count(variable) == 1
    for template in (REPO_ROOT / "templates").rglob("*.y*ml"):
        assert variable not in template.read_text().upper(), template


def test_fabric_e2e_cleans_stale_artifacts_before_running_tests():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    fabric_e2e = jobs["FabricE2E"]
    e2e_steps = [
        step
        for step in fabric_e2e["steps"]
        if isinstance(step, dict) and step.get("displayName") == "E2E"
    ]
    assert len(e2e_steps) == 1
    cleanup_steps = [
        step
        for step in fabric_e2e["steps"]
        if step.get("displayName") == "Fabric cleanup preflight"
    ]
    assert len(cleanup_steps) == 1
    cleanup_step = cleanup_steps[0]
    steps = fabric_e2e["steps"]
    assert steps.index(cleanup_step) < steps.index(e2e_steps[0])
    assert e2e_steps[0]["condition"] == "succeeded()"
    assert not cleanup_step.get("continueOnError", False)
    for template in ("templates/fabric_kv.yml", "templates/publish.yml"):
        setup = next(step for step in steps if step.get("template") == template)
        assert steps.index(setup) < steps.index(cleanup_step)

    script = e2e_steps[0]["inputs"]["inlineScript"]
    cleanup_command = (
        '"testOnly com.microsoft.azure.synapse.ml.nbtest.FabricTestCleanup"'
    )
    test_command = (
        '"testOnly com.microsoft.azure.synapse.ml.nbtest.FabricSmokeTests '
        "com.microsoft.azure.synapse.ml.nbtest.FabricNotebookTests "
        'com.microsoft.azure.synapse.ml.nbtest.FabricNativeTests"'
    )
    assert script.count("sbt ") == 1
    assert cleanup_command not in script
    assert cleanup_command in cleanup_step["inputs"]["inlineScript"]
    assert test_command in script


def test_spark43_ci_uses_supported_runtime():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}

    assert (
        data["variables"]["JAVA_TOOL_OPTIONS"]
        == "--add-opens=java.prefs/java.util.prefs=ALL-UNNAMED"
    )
    assert 'addSbtPlugin("org.scoverage" % "sbt-scoverage" % "2.4.2")' in (
        PLUGINS_SBT.read_text()
    )

    python_steps = jobs["PythonTests"]["steps"]
    python_test = next(
        step for step in python_steps if step.get("displayName") == "Test Python Code"
    )
    python_script = python_test["inputs"]["inlineScript"]
    assert "$(IGNORE_TEST_PATH)" not in python_script
    assert "$(TEST_SUB_PATH)" not in python_script
    assert "${IGNORE_TEST_PATH:-}" in python_script
    assert "${TEST_SUB_PATH:-}" in python_script

    r_steps = jobs["RTests"]["steps"]
    prepare = next(
        step for step in r_steps if step.get("displayName") == "Prepare for tests"
    )
    prepare_script = prepare["bash"]
    assert "SPARK_VERSION=4.3.0" in prepare_script
    assert "tar xzf spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" in (
        prepare_script
    )

    test_step = next(
        step for step in r_steps if step.get("displayName") == "Test R Code"
    )
    assert 'export SPARK_HOME="$(find $(Build.SourcesDirectory)/..' in (
        test_step["inputs"]["inlineScript"]
    )

    pipeline_text = _pipeline_text()
    for unsupported_option in (
        "UseConcMarkSweepGC",
        "CMSClassUnloadingEnabled",
        "MaxPermSize",
    ):
        assert unsupported_option not in pipeline_text


def test_spark43_isolation_forest_excludes_spark_runtime_dependencies():
    build = BUILD_SBT.read_text()
    dependency_start = build.index('"com.linkedin.isolation-forest"')
    dependency_end = build.index(").map", dependency_start)
    dependency = build[dependency_start:dependency_end]

    for module in ("spark-avro", "spark-core", "spark-mllib", "spark-sql"):
        exclusion = f'exclude("org.apache.spark", s"{module}_$scalaMajorVersion")'
        assert exclusion in dependency


def _pr_validation_branches():
    """Parse the pull_request branch filter. YAML 1.1 folds the bare key ``on``
    to boolean True, so accept either spelling."""
    data = yaml.safe_load(PR_VALIDATION.read_text())
    triggers = data.get("on", data.get(True))
    return triggers["pull_request"]["branches"]


def test_github_pr_validation_supports_spark43():
    workflow = PR_VALIDATION.read_text()
    assert "spark4.3" in _pr_validation_branches()
    # black==22.3.0 requires Python <=3.13 (Python 3.14+ removed implicit asyncio.get_event_loop).
    assert 'python-version: "3.11"' in workflow
    assert "Set up JDK 17" in workflow
    assert "java-version: 17" in workflow
    assert "--add-opens=java.prefs/java.util.prefs=ALL-UNNAMED" in workflow


def test_github_arm64_native_tests_supports_spark43():
    data = yaml.safe_load(ARM64_NATIVE_TESTS.read_text(encoding="utf-8"))
    triggers = data.get("on", data.get(True))
    assert "workflow_dispatch" in triggers
    assert "spark4.3" in triggers["pull_request"]["branches"]
    assert (
        "--add-opens=java.prefs/java.util.prefs=ALL-UNNAMED"
        in data["env"]["JAVA_TOOL_OPTIONS"].split()
    )

    job = data["jobs"]["arm64-native-tests"]
    assert job["runs-on"] == "ubuntu-24.04-arm"

    steps = job["steps"]
    java_steps = [
        step
        for step in steps
        if str(step.get("uses", "")).startswith("actions/setup-java@")
    ]
    runtime = next(step for step in java_steps if step.get("id") == "runtime")
    assert str(runtime["with"]["java-version"]) == "25"
    assert str(java_steps[-1]["with"]["java-version"]) == "17"

    assert any(
        "tools/native/lightgbm/build-linux.sh aarch64" in step.get("run", "")
        for step in steps
    )

    test_step = next(
        step for step in steps if "LightGBMArmNativeSuite" in step.get("run", "")
    )
    assert test_step["env"]["RUNTIME_JAVA_HOME"] == "${{ steps.runtime.outputs.path }}"
    assert (
        'Test / javaHome := Some(file(sys.env("RUNTIME_JAVA_HOME")))'
        in test_step["run"]
    )
    assert test_step["env"]["SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES"] == "true"
    assert test_step["env"]["SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR"]
    for suite in (
        "core/testOnly *NativeLoaderSuite",
        "opencv/testOnly *OpenCVArmNativeSuite",
        "lightgbm/testOnly *LightGBMArmNativeSuite",
    ):
        assert suite in test_step["run"]


def test_fabric_e2e_keeps_key_vault_authentication_and_blocks_forks():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    fabric_e2e = jobs["FabricE2E"]

    condition = fabric_e2e["condition"]
    assert "succeeded()" in condition
    assert "variables.runTests" in condition
    assert "parameters.testFabricE2E" in condition
    assert re.search(
        r"ne\(\s*variables\[['\"]System\.PullRequest\.IsFork['\"]\],"
        r"\s*['\"]True['\"]\s*\)",
        condition,
    )

    template_steps = {
        step["template"]: step
        for step in fabric_e2e["steps"]
        if isinstance(step, dict) and "template" in step
    }
    assert "templates/kv.yml" in template_steps
    assert "templates/fabric_kv.yml" in template_steps
    assert "templates/publish.yml" in template_steps
    bootstrap_filter = _secret_filter(
        template_steps["templates/kv.yml"]["parameters"]["secretsFilter"]
    )
    assert bootstrap_filter == {
        "fabric-test-kv-name",
        "ado-feed-token",
        "nexus-un",
        "nexus-pw",
        "pgp-private",
        "pgp-public",
        "pgp-pw",
    }

    live_steps = [
        step
        for step in fabric_e2e["steps"]
        if step.get("displayName") in ("Fabric cleanup preflight", "E2E")
    ]
    expected_env = {
        "INTEGRATION_ENV": "$(sempy-integration-region)",
        "INTEGRATION_ACCOUNT": "$(fabric-certificate-account)",
        "INTEGRATION_CERTIFICATE": "$(sempy-integration-certificate)",
        "INTEGRATION_WORKSPACE_PREFIX": "$(sempy-integration-workspace-prefix)",
    }
    assert len(live_steps) == 2
    for step in live_steps:
        assert step["env"] == expected_env
        assert step["inputs"]["azureSubscription"] == "SynapseML OSS Build"
        script = step["inputs"]["inlineScript"]
        assert "fabric-spark-cli" not in script
        assert "INTEGRATION_AUTH_MODE" not in script
    preflight_script = live_steps[0]["inputs"]["inlineScript"]
    assert "authentication=key-vault" in preflight_script
    # A run without the certificate or account stops before any Fabric request.
    guard = 'for value in "${INTEGRATION_CERTIFICATE:-}" "${INTEGRATION_ACCOUNT:-}"; do'
    assert guard in preflight_script
    after_guard = preflight_script.split(guard, 1)[1].split("done\n", 1)[0]
    assert "##vso[task.logissue type=error]" in after_guard
    assert "exit 1" in after_guard
    assert preflight_script.index(guard) < preflight_script.index("sbt ")
    assert "fabricE2EAuthMode" not in _pipeline_text()

    key_vault_template = yaml.safe_load(KEY_VAULT_TPL.read_text())
    parameters = {
        parameter["name"]: parameter for parameter in key_vault_template["parameters"]
    }
    assert parameters["secretsFilter"]["default"] == "*"
    bootstrap_task = key_vault_template["steps"][0]
    assert bootstrap_task["inputs"]["keyVaultName"] == "mmlspark-keys"
    assert bootstrap_task["inputs"]["SecretsFilter"] == (
        "${{ parameters.secretsFilter }}"
    )

    fabric_template = yaml.safe_load(FABRIC_KEY_VAULT_TPL.read_text())
    assert len(fabric_template["steps"]) == 1
    credential_task = fabric_template["steps"][0]
    assert credential_task["inputs"]["KeyVaultName"] == "$(fabric-test-kv-name)"
    assert _secret_filter(credential_task["inputs"]["SecretsFilter"]) == {
        "sempy-integration-region",
        "sempy-integration-account",
        "sempy-integration-workspace-prefix",
    }
    publish_template = yaml.safe_load(PUBLISH_TPL.read_text())
    publish_step = next(
        step
        for step in publish_template["steps"]
        if step.get("displayName") == "Publish Artifacts"
    )
    assert publish_step["env"]["ADO-FEED-TOKEN"] == "$(ado-feed-token)"


def test_fabric_certificate_is_read_only_on_the_approved_pool():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    certificate_job = jobs["FabricTestCertificate"]

    # The certificate vault admits only this pool's network, so nothing else reads it.
    assert certificate_job["pool"] == {"name": "synapseml-ci-nsp-pool"}
    assert certificate_job["dependsOn"] == "BuildAndCacheSbt"
    for name, job in jobs.items():
        if name != "FabricTestCertificate":
            assert "fabric-cert-kv-name" not in yaml.safe_dump(job), name
            assert "nsp-pool" not in yaml.safe_dump(job), name
    assert "fabric-cert-kv-name" not in FABRIC_KEY_VAULT_TPL.read_text()

    # The job is always part of the run. A failed fetch only warns, because PRs that
    # skip Fabric E2E fetch it just for the advisory InternalCompat; FabricE2E's
    # preflight fails the build when the certificate is missing.
    assert certificate_job in data["jobs"]
    assert certificate_job["continueOnError"] is True
    assert "fetchFabricCertificate" not in _pipeline_text()
    assert "fabricCertificate.available" not in _pipeline_text()

    # It runs whenever either consumer does, and never for forks.
    condition = certificate_job["condition"]
    assert "succeeded()" in condition
    assert "ne(variables['System.PullRequest.IsFork'], 'True')" in condition
    assert "parameters.testFabricE2E" in condition
    assert "detectTestImpact.runFabricE2E" in condition
    assert "eq(variables.isPR, true)" in condition

    steps = certificate_job["steps"]
    assert steps[0] == {"checkout": "none"}
    assert steps[1]["template"] == "templates/kv.yml"
    assert _secret_filter(steps[1]["parameters"]["secretsFilter"]) == {
        "fabric-test-kv-name",
        "fabric-cert-kv-name",
    }
    account_task, certificate_task = steps[2:]
    assert account_task["inputs"]["KeyVaultName"] == "$(fabric-test-kv-name)"
    assert _secret_filter(account_task["inputs"]["SecretsFilter"]) == {
        "sempy-integration-account"
    }
    for task in (account_task, certificate_task):
        assert task["inputs"]["azureSubscription"] == "SynapseMLFabricTestCreds"
        assert task["retryCountOnTaskFailure"] == 2
        assert not task.get("continueOnError", False)

    assert certificate_task["name"] == "fabricCertificate"
    certificate_script = certificate_task["inputs"]["inlineScript"]
    assert "set -euo pipefail" in certificate_script
    assert 'certificate_secret_name="${username}-${tenant}"' in certificate_script
    assert '--vault-name "$FABRIC_CERT_KEY_VAULT_NAME"' in certificate_script
    assert '--name "$certificate_secret_name"' in certificate_script
    assert "--only-show-errors" in certificate_script
    assert "Fabric integration certificate was empty." in certificate_script
    assert "Computed certificate secret name" not in certificate_script
    assert certificate_task["env"] == {
        "FABRIC_CERT_KEY_VAULT_NAME": "$(fabric-cert-kv-name)",
        "INTEGRATION_ACCOUNT": "$(sempy-integration-account)",
    }

    mapping = (
        "$[ dependencies.FabricTestCertificate.outputs"
        "['fabricCertificate.certificate'] ]"
    )
    account_mapping = (
        "$[ dependencies.FabricTestCertificate.outputs"
        "['fabricCertificate.account'] ]"
    )
    expected_depends_on = {
        "FabricE2E": [
            "BuildAndCacheSbt",
            "FabricTestCertificate",
            "BuildLightGBMArm64Natives",
        ],
        "InternalCompat": ["BuildAndCacheSbt", "FabricTestCertificate"],
    }
    for consumer, depends_on in expected_depends_on.items():
        job = jobs[consumer]
        assert job["dependsOn"] == depends_on
        assert job["variables"]["sempy-integration-certificate"] == mapping
    # Fabric E2E takes the account from the same fetch, so the pair always matches.
    assert jobs["FabricE2E"]["variables"] == {
        "SYNAPSEML_FABRIC_SNAPSHOT_ID": "$(Build.BuildId)-$(System.JobAttempt)",
        "sempy-integration-certificate": mapping,
        "fabric-certificate-account": account_mapping,
        "lightgbmArm64NativesArtifact": NATIVES_ARTIFACT_VAR,
    }
    assert "fabric-certificate-account" not in jobs["InternalCompat"]["variables"]

    # Fabric E2E still runs after a fetch that only warned (succeeded() accepts
    # SucceededWithIssues), and its failures fail the build.
    fabric_e2e = jobs["FabricE2E"]
    assert "continueOnError" not in fabric_e2e
    assert re.sub(r"\s+", "", fabric_e2e["condition"]).startswith("and(succeeded(),")
    # InternalCompat stays advisory.
    assert jobs["InternalCompat"]["continueOnError"] is True
    # Matrix variables override job variables, so only the Scala leg receives it.
    matrix = jobs["InternalCompat"]["strategy"]["matrix"]
    assert matrix["python"]["sempy-integration-certificate"] == ""
    assert "sempy-integration-certificate" not in matrix["scala"]


@pytest.mark.skipif(os.name != "posix", reason="certificate retrieval requires Bash")
def test_fabric_certificate_lookup_derives_the_existing_secret_name(tmp_path):
    result, az_args = _run_fabric_certificate_script(
        tmp_path, "test-admin@test-tenant.onmicrosoft.com"
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "##vso[task.setvariable variable=certificate;"
        "issecret=true;isoutput=true]dGVzdC1wZng=",
        "##vso[task.setvariable variable=account;"
        "issecret=true;isoutput=true]test-admin@test-tenant.onmicrosoft.com",
    ]
    assert "test-admin-test-tenant" not in result.stdout
    assert az_args.read_text().splitlines() == [
        "keyvault",
        "secret",
        "show",
        "--vault-name",
        "test-cert-vault",
        "--name",
        "test-admin-test-tenant",
        "--query",
        "value",
        "--output",
        "tsv",
        "--only-show-errors",
    ]


@pytest.mark.skipif(os.name != "posix", reason="certificate retrieval requires Bash")
def test_fabric_certificate_lookup_joins_a_wrapped_value(tmp_path):
    # A logging command ends at a newline, so later lines would be printed unmasked.
    result, _ = _run_fabric_certificate_script(
        tmp_path,
        "test-admin@test-tenant.onmicrosoft.com",
        certificate="dGVz\r\n  dC1w\n\tZng=\n",
    )

    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    assert len(lines) == 2
    assert lines[0].endswith("isoutput=true]dGVzdC1wZng=")
    assert all(line.startswith("##vso[task.setvariable ") for line in lines)


@pytest.mark.skipif(os.name != "posix", reason="certificate retrieval requires Bash")
@pytest.mark.parametrize(
    ("account", "certificate", "az_exit", "expected_error"),
    [
        ("not-an-account", "dGVzdC1wZng=", 0, "must use the username@tenant format"),
        ("test@test@tenant", "dGVzdC1wZng=", 0, "must use the username@tenant format"),
        (
            "test-admin@test-tenant.onmicrosoft.com",
            "",
            0,
            "certificate was empty",
        ),
        (
            "test-admin@test-tenant.onmicrosoft.com",
            " \r\n\t",
            0,
            "certificate was empty",
        ),
        (
            "test-admin@test-tenant.onmicrosoft.com",
            "test-pfx",
            0,
            "isn't valid base64",
        ),
        (
            "test-admin@test-tenant.onmicrosoft.com",
            "dGVzdA===",
            0,
            "isn't valid base64",
        ),
        (
            "test-admin@test-tenant.onmicrosoft.com",
            "-----BEGIN CERTIFICATE-----\ndGVzdC1wZng=\n-----END CERTIFICATE-----",
            0,
            "isn't valid base64",
        ),
        (
            "test-admin@test-tenant.onmicrosoft.com",
            "dGVzdC1wZng=",
            17,
            None,
        ),
    ],
)
def test_fabric_certificate_lookup_fails_closed(
    tmp_path, account, certificate, az_exit, expected_error
):
    result, az_args = _run_fabric_certificate_script(
        tmp_path, account, certificate=certificate, az_exit=az_exit
    )

    assert result.returncode != 0
    assert result.stdout == ""
    if expected_error:
        assert expected_error in result.stderr
    if certificate.strip():
        assert certificate.strip() not in result.stderr
    if "@" not in account:
        assert not az_args.exists()


def test_fabric_e2e_retains_results_and_metadata_on_failure():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    steps = jobs["FabricE2E"]["steps"]

    e2e = next(step for step in steps if step.get("displayName") == "E2E")
    script = e2e["inputs"]["inlineScript"]
    assert "run-metadata.txt" in script
    assert "e2e_step=preparing" in script
    assert "e2e_step=running" in script
    assert "e2e_step=finished" in script
    assert "sbt_exit_code=$?" in script
    assert 'exit "$sbt_exit_code"' in script
    assert not re.search(r'(?<!>)> "\$artifact_root/run-metadata.txt"', script)
    cleanup = next(
        step for step in steps if step.get("displayName") == "Fabric cleanup preflight"
    )
    cleanup_script = cleanup["inputs"]["inlineScript"]
    assert "source_version=$(Build.SourceVersion)" in cleanup_script
    assert "cleanup_step=preparing" in cleanup_script
    assert "cleanup_step=running" in cleanup_script
    assert "cleanup_step=finished" in cleanup_script
    assert "cleanup_exit_code=$?" in cleanup_script
    assert 'exit "$cleanup_exit_code"' in cleanup_script
    assert 'cp "$cleanup_report" "$artifact_root/test-reports/"' in cleanup_script

    collect = next(
        step
        for step in steps
        if step.get("displayName") == "Collect Fabric E2E evidence"
    )
    assert collect["condition"] == "always()"
    assert "INTEGRATION_ACCOUNT" not in collect["bash"]
    assert "INTEGRATION_CERTIFICATE" not in collect["bash"]
    assert "e2e_step=not-started" in collect["bash"]
    assert "cleanup_step=not-started" in collect["bash"]
    assert "TEST-com.microsoft.azure.synapse.ml.nbtest.Fabric*.xml" in collect["bash"]

    publish_results = next(
        step for step in steps if step.get("displayName") == "Publish Test Results"
    )
    assert publish_results["condition"] == "always()"
    assert publish_results["inputs"]["failTaskOnFailedTests"] is True
    assert publish_results["inputs"]["failTaskOnMissingResultsFile"] is True
    assert publish_results["inputs"]["searchFolder"] == (
        "$(Build.ArtifactStagingDirectory)/fabric-e2e/test-reports"
    )
    assert publish_results["inputs"]["testResultsFiles"] == "TEST-*.xml"

    publish_evidence = next(
        step
        for step in steps
        if step.get("displayName") == "Publish Fabric E2E evidence"
    )
    assert publish_evidence["condition"] == "always()"
    assert publish_evidence["inputs"]["targetPath"] == (
        "$(Build.ArtifactStagingDirectory)/fabric-e2e"
    )


@pytest.mark.skipif(os.name != "posix", reason="Fabric pipeline scripts require Bash")
@pytest.mark.parametrize(
    "missing,value",
    [
        ("INTEGRATION_CERTIFICATE", ""),
        ("INTEGRATION_ACCOUNT", ""),
        # An output the failed fetch never set, left unexpanded by the agent.
        ("INTEGRATION_CERTIFICATE", "$(sempy-integration-certificate)"),
        ("INTEGRATION_ACCOUNT", "$(fabric-certificate-account)"),
    ],
)
def test_fabric_preflight_stops_without_certificate_or_account(
    tmp_path, missing, value
):
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    step = next(
        step
        for step in jobs["FabricE2E"]["steps"]
        if step.get("displayName") == "Fabric cleanup preflight"
    )
    staging = tmp_path / "staging"
    script = step["inputs"]["inlineScript"].replace(
        "$(Build.ArtifactStagingDirectory)", staging.as_posix()
    )
    mock_bin = tmp_path / "bin"
    mock_bin.mkdir()
    sbt_called = tmp_path / "sbt-called"
    mock_sbt = mock_bin / "sbt"
    mock_sbt.write_text(f'#!/usr/bin/env bash\ntouch "{sbt_called.as_posix()}"\n')
    mock_sbt.chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{mock_bin}{os.pathsep}{os.environ['PATH']}",
        "INTEGRATION_CERTIFICATE": "test-certificate",
        "INTEGRATION_ACCOUNT": "test-admin@test-tenant.onmicrosoft.com",
    }
    env[missing] = value

    result = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True, check=False
    )

    assert result.returncode == 1
    assert "##vso[task.logissue type=error]" in result.stdout
    assert not sbt_called.exists()
    assert not (staging / "fabric-e2e").exists()


@pytest.mark.skipif(os.name != "posix", reason="Fabric pipeline scripts require Bash")
@pytest.mark.parametrize("snapshot_id", ["123-2", "", None])
@pytest.mark.parametrize(
    "cleanup_exit,e2e_exit,native",
    [(0, 0, "pass"), (17, 0, "missing"), (0, 23, "failure"), (None, 0, "missing")]
    + [(0, 0, state) for state in ("missing", "skipped", "failure", "error")],
)
def test_fabric_preflight_scripts_preserve_exit_codes_and_evidence(
    tmp_path, cleanup_exit, e2e_exit, native, snapshot_id
):
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    steps = {step.get("displayName"): step for step in jobs["FabricE2E"]["steps"]}
    mock_bin = tmp_path / "bin"
    mock_bin.mkdir()
    (mock_bin / "activate").write_text("return 0\n")
    mock_sbt = mock_bin / "sbt"
    mock_sbt.write_text(
        """#!/usr/bin/env bash
set -e
mkdir -p "$MOCK_REPORTS"
prefix="$MOCK_REPORTS/TEST-com.microsoft.azure.synapse.ml.nbtest."
if [[ "$*" == *FabricTestCleanup* ]]; then
  printf '<testsuite/>\\n' > "${prefix}FabricTestCleanup.xml"
else
  rm -f "${prefix}FabricTestCleanup.xml"
  printf '<testsuite/>\\n' > "${prefix}FabricSmokeTests.xml"
  if [[ "$*" == *FabricNativeTests* && "$NATIVE" != missing ]]; then
    mkdir -p "$(dirname "$NATIVE_REPORT")"
    tag=""
    if [[ "$NATIVE" != pass ]]; then tag="<$NATIVE/>"; fi
    printf '<testsuite><testcase name="fabric_native_x64.py">%s</testcase></testsuite>\\n' "$tag" > "$NATIVE_REPORT"
  fi
fi
exit "$MOCK_SBT_EXIT"
"""
    )
    mock_sbt.chmod(0o755)
    staging = tmp_path / "staging"
    source = tmp_path / "source"
    env = os.environ.copy()
    env["PATH"] = f"{mock_bin}{os.pathsep}{env['PATH']}"
    env["MOCK_REPORTS"] = str(source / "core" / "target" / "test-reports")
    report = "TEST-com.microsoft.azure.synapse.ml.nbtest.FabricNativeTests.xml"
    env["NATIVE_REPORT"] = str(source / "target" / "test-reports" / report)
    env["NATIVE"] = native
    if snapshot_id is None:
        env.pop("SYNAPSEML_FABRIC_SNAPSHOT_ID", None)
    else:
        env["SYNAPSEML_FABRIC_SNAPSHOT_ID"] = snapshot_id
    env["INTEGRATION_CERTIFICATE"] = "test-certificate"
    env["INTEGRATION_ACCOUNT"] = "test-admin@test-tenant.onmicrosoft.com"

    def run_step(name, exit_code):
        step = steps[name]
        script = step.get("bash", step.get("inputs", {}).get("inlineScript"))
        for key, value in {
            "$(Build.ArtifactStagingDirectory)": str(staging),
            "$(Build.SourcesDirectory)": str(source),
            "$(Build.SourceVersion)": "test-source-sha",
        }.items():
            script = script.replace(key, value)
        return subprocess.run(
            ["bash", "-c", script],
            env={**env, "MOCK_SBT_EXIT": str(exit_code)},
            capture_output=True,
            text=True,
            check=False,
        )

    if cleanup_exit is not None:
        cleanup = run_step("Fabric cleanup preflight", cleanup_exit)
        assert cleanup.returncode == cleanup_exit, cleanup.stderr
    if cleanup_exit == 0:
        e2e = run_step("E2E", e2e_exit)
        expected = e2e_exit or int(native != "pass")
        assert e2e.returncode == expected, e2e.stderr
    collect = run_step("Collect Fabric E2E evidence", 0)
    assert collect.returncode == 0, collect.stderr
    artifact_root = staging / "fabric-e2e"
    assert (artifact_root / "test-reports" / report).is_file() == (native != "missing")
    metadata = (artifact_root / "run-metadata.txt").read_text()
    assert "source_version=test-source-sha" in metadata
    assert f"fabric_snapshot_id={snapshot_id or 'unavailable'}" in metadata.splitlines()
    if cleanup_exit is None:
        assert "cleanup_step=not-started" in metadata
        assert "e2e_step=not-started" in metadata
        assert "cleanup_exit_code=" not in metadata
        assert not list((artifact_root / "test-reports").glob("*.xml"))
        return
    assert f"cleanup_exit_code={cleanup_exit}" in metadata
    assert "cleanup_step=finished" in metadata
    if cleanup_exit:
        assert "e2e_step=not-started" in metadata
        assert "e2e_step=running" not in metadata
    else:
        assert "e2e_step=finished" in metadata
        assert "e2e_step=not-started" not in metadata
        assert f"sbt_exit_code={e2e_exit}" in metadata
    assert (
        artifact_root
        / "test-reports"
        / "TEST-com.microsoft.azure.synapse.ml.nbtest.FabricTestCleanup.xml"
    ).is_file()
    assert (
        artifact_root
        / "test-reports"
        / "TEST-com.microsoft.azure.synapse.ml.nbtest.FabricSmokeTests.xml"
    ).is_file() == (cleanup_exit == 0)


def test_internal_python_adapts_typing_package_data_to_current_codegen():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    internal = jobs["InternalCompat"]
    retarget_step = next(
        step
        for step in internal["steps"]
        if isinstance(step, dict)
        and step.get("displayName") == "Retarget Internal to this build"
    )

    script = retarget_step["bash"]
    assert 'if [ "$COMPAT_LANE" = "python" ]; then' in script
    assert '"": ["*.pyi", "py.typed"]' in script
    assert (
        'python "$(Agent.BuildDirectory)/s/tools/ci/'
        'patch_internal_typing_support.py"' in script
    )
    assert "utils/typing_build_support.py" in script


@pytest.mark.skipif(os.name != "posix", reason="InternalCompat scripts require Bash")
def test_internal_python_installs_one_candidate_wheel_before_packaging(tmp_path):
    jobs = {j.get("job"): j for j in _jobs(yaml.safe_load(_pipeline_text())["jobs"])}
    steps = jobs["InternalCompat"]["steps"]
    names = [step.get("displayName") for step in steps]
    index = names.index("Install OSS wheel for Internal Python")
    assert names.index("Create Internal conda env") < index
    assert index < names.index("Package Internal Python against OSS")
    assert steps[index]["workingDirectory"] == "$(Build.SourcesDirectory)"
    assert (
        steps[index]["condition"]
        == "and(succeeded(), eq(variables['COMPAT_LANE'], 'python'))"
    )

    script = steps[index]["bash"]
    output = tmp_path / "target/scala-2.13/generated/package/python"
    output.mkdir(parents=True)
    wheel = output / "synapseml-99.8.7+spark4.1-py2.py3-none-any.whl"
    commands = r"""
        conda() {
            case "$1" in
                create) echo "conda $*" ;;
                shell.bash) echo "echo conda $*" ;;
                activate) export ACTIVE="$2" ;;
                *) return 1 ;;
            esac
        }
        sbt() { printf 'sbt [%s]\n' "$@"; }
        python() { echo "$ACTIVE python $*"; }
    """
    (tmp_path / "environment.yml").write_text("dependencies:\n  - python=3.13\n")
    (tmp_path / "tools/ci").mkdir(parents=True)
    shutil.copyfile(
        REPO_ROOT / "tools/ci/get_python_version.sh",
        tmp_path / "tools/ci/get_python_version.sh",
    )

    def run(version="99.8.7-spark4.1"):
        return subprocess.run(
            ["bash", "-c", commands + script],
            cwd=tmp_path,
            env={"PATH": os.environ["PATH"], "OSS_VERSION": version},
            text=True,
            capture_output=True,
        )

    missing = run("")
    assert missing.returncode != 0
    assert "Missing version from Publish OSS to local Maven" in missing.stderr
    assert not missing.stdout

    def reject_wheels(count, *paths):
        result = run()
        assert result.returncode != 0
        assert (
            f"Expected one OSS wheel for 99.8.7-spark4.1, found {count}"
            in result.stderr
        )
        for path in paths:
            assert path.relative_to(tmp_path).as_posix() in result.stderr
        assert "pip install" not in result.stdout

    reject_wheels(0)
    wheel.mkdir()
    reject_wheels(1, wheel)
    wheel.rmdir()
    wheel.touch()
    result = run()
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "conda create --yes -n synapseml -c conda-forge python=3.13 setuptools wheel",
        'sbt [set ThisBuild / version := "99.8.7-spark4.1"]',
        "sbt [packageSynapseML]",
        "conda shell.bash hook",
        "synapseml-internal python -m pip install --no-index --no-deps --force-reinstall "
        + wheel.relative_to(tmp_path).as_posix(),
    ]
    stale = output / "synapseml-99.8.6-py2.py3-none-any.whl"
    stale.touch()
    reject_wheels(2, wheel, stale)


def test_internal_python_isolates_typing_from_spark_tests():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    internal = jobs["InternalCompat"]
    test_step = next(
        step
        for step in internal["steps"]
        if isinstance(step, dict)
        and step.get("displayName") == "Run Internal Python compatibility tests"
    )

    script = test_step["inputs"]["inlineScript"]
    assert '--ignore=typing"' in script
    assert "sbt testPythonAIFuncCommon" in script
    assert "sbt testPythonExcludeAIFunc" not in script
    assert "COMPAT_LANE" in test_step["condition"]
    assert "python" in test_step["condition"]


@pytest.mark.skipif(os.name != "posix", reason="InternalCompat scripts require Bash")
@pytest.mark.parametrize(
    "oss_version,installed_version",
    [
        ("99.8.7", "99.8.7"),
        ("99.8.7-spark4.1", "99.8.7+spark4.1"),
        (
            "99.8.6-python3.13-4-42b2e4df-SNAPSHOT",
            "99.8.6+python3.13.4.42b2e4df.snapshot",
        ),
    ],
)
def test_internal_python_rejects_a_stale_version_or_shadowed_helper(
    tmp_path, oss_version, installed_version
):
    jobs = {j.get("job"): j for j in _jobs(yaml.safe_load(_pipeline_text())["jobs"])}
    script = next(
        step["inputs"]["inlineScript"]
        for step in jobs["InternalCompat"]["steps"]
        if step.get("displayName") == "Run Internal Python compatibility tests"
    )
    call = "\ncheck_oss_python\n"
    end = script.index(call) + len(call)
    check = script[script.index("check_oss_python()") : end]
    assert end < script.index("make_mlflow_models.py")
    assert script.rindex(call) > script.index("sbt testPythonAIFuncCommon")

    helper = Path("synapse/ml/core/schema/Utils.py")
    source = tmp_path / "core/src/main/python" / helper
    installed = tmp_path / helper
    for file in (source, installed):
        file.parent.mkdir(parents=True)
        file.write_text("candidate = True\n")
    for package in helper.parents:
        if package != Path("."):
            (tmp_path / package / "__init__.py").touch()
    metadata = tmp_path / f"synapseml-{installed_version}.dist-info/METADATA"
    metadata.parent.mkdir()
    metadata.write_text(f"Name: synapseml\nVersion: {installed_version}\n")
    interpreter = f'python() {{ {shlex.quote(sys.executable)} -E -B "$@"; }}\n'

    def run(version):
        return subprocess.run(
            [
                "bash",
                "-c",
                interpreter + check.replace("$(Build.SourcesDirectory)", "."),
            ],
            cwd=tmp_path,
            env={"PATH": os.environ["PATH"], "OSS_VERSION": version},
            capture_output=True,
            text=True,
        )

    result = run(oss_version)
    assert result.returncode == 0, result.stderr
    assert f"Verified SynapseML {installed_version} from {installed}" in result.stdout
    stale = run("99.8.6-python3.13-3-abcdef12-SNAPSHOT")
    assert stale.returncode != 0
    assert (
        "Internal must import the OSS candidate 99.8.6+python3.13.3.abcdef12.snapshot"
        in stale.stderr
    )
    assert f"installed {installed_version} from {installed}" in stale.stderr
    assert "version mismatch" in stale.stderr
    installed.write_text("candidate = False\n")
    shadowed = run(oss_version)
    assert shadowed.returncode != 0
    assert (
        f"Internal must import the OSS candidate {installed_version}" in shadowed.stderr
    )
    assert f"installed {installed_version} from {installed}" in shadowed.stderr
    assert "Utils.py content mismatch" in shadowed.stderr


@pytest.mark.parametrize(
    "template,step_name",
    [
        (FABRIC_KEY_VAULT_TPL, "Get Fabric Test Credentials from Key Vault"),
        (
            REPO_ROOT / "templates" / "publish_coverage_ado.yml",
            "Publish Code Coverage to Azure DevOps",
        ),
    ],
)
def test_external_ci_steps_retry_without_ignoring_failures(template, step_name):
    data = yaml.safe_load(template.read_text())
    step = next(item for item in data["steps"] if item.get("displayName") == step_name)
    assert step["retryCountOnTaskFailure"] == 2
    assert not step.get("continueOnError", False)
    if step_name == "Publish Code Coverage to Azure DevOps":
        parameter = next(
            item for item in data["parameters"] if item["name"] == "failIfCoverageEmpty"
        )
        assert parameter["default"] is True
        assert step["inputs"]["failIfCoverageEmpty"] == (
            "${{ parameters.failIfCoverageEmpty }}"
        )


def test_acr_cleanup_is_schedule_only_and_uses_dedicated_identity():
    data = yaml.safe_load(CLEAN_ACR_PIPELINE.read_text())
    assert data["trigger"] == "none"
    assert data["pr"] == "none"
    assert data["variables"]["azureServiceConnection"] == "synapseml-clean-acr"

    cleanup = next(
        step for step in data["steps"] if step.get("displayName") == "Clean ACR"
    )
    assert cleanup["inputs"]["azureSubscription"] == "$(azureServiceConnection)"
    script = cleanup["inputs"]["inlineScript"]
    assert "pip install" not in script
    assert "clean-acr-connection-string" not in script
    assert "python tools/acr/clean_acr.py" in script


def test_non_azure_setup_steps_do_not_authenticate_with_azure_cli():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    expected_bash_steps = {
        "Style": {"Scala Style Check"},
        "BuildDocker": {"Get Docker Tag + Version"},
        "PythonTests": {"Install and package deps", "Generate Codecov report"},
        "RTests": {"Prepare for tests", "Generate Codecov report"},
        "WebsiteSamplesTests": {"Generate Codecov report"},
        "UnitTests": {"Setup repo", "Generate Codecov report"},
    }

    for job_name, display_names in expected_bash_steps.items():
        steps = jobs[job_name]["steps"]
        for display_name in display_names:
            step = next(
                step for step in steps if step.get("displayName") == display_name
            )
            assert "bash" in step, f"{job_name}/{display_name} should be a Bash step"
            assert step.get("task") != "AzureCLI@2"


def test_recovery_job_requires_delta_and_process_tests_without_cloud_credentials():
    data = yaml.safe_load(_pipeline_text())
    jobs = {job["job"]: job for job in _jobs(data["jobs"])}
    recovery = jobs["AIPromptRecovery"]
    assert recovery["condition"] == jobs["UnitTests"]["condition"]
    assert recovery["dependsOn"] == "BuildAndCacheSbt"
    assert not recovery.get("continueOnError", False)
    steps = recovery["steps"]
    templates = [step["template"] for step in steps if "template" in step]
    assert templates == ["templates/java_setup.yml", "templates/sbt_cache.yml"]
    assert not any(
        step.get("task") in {"AzureCLI@2", "AzureKeyVault@2"} for step in steps
    )
    run = next(step for step in steps if step.get("displayName") == "Test recovery")
    assert run["env"]["SYNAPSEML_REQUIRE_DELTA_TESTS"] == "true"
    assert run["env"]["AIPROMPT_RUN_PROCESS_TESTS"] == "true"
    # Azure Pipelines keeps the root JAVA_TOOL_OPTIONS over a step env value.
    assert "JAVA_TOOL_OPTIONS" not in run["env"]
    tool_options = recovery["variables"]["JAVA_TOOL_OPTIONS"].split()
    assert set(data["variables"]["JAVA_TOOL_OPTIONS"].split()) <= set(tool_options)
    assert "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED" in tool_options
    assert "-XX:ActiveProcessorCount=2" in tool_options
    lanes = recovery["strategy"]["matrix"]
    assert len(lanes) == 4
    assert lanes["durable"]["RECOVERY_HEAP"] == "4g"
    assert all(lane["RECOVERY_HEAP"] in {"3g", "4g"} for lane in lanes.values())
    assert "-J-Xmx$(RECOVERY_HEAP)" in run["bash"]
    assert "set -euo pipefail" in run["bash"]
    assert re.search(
        r'cognitive / libraryDependencies \+= "io.delta" %% "delta-spark" % "[^"]+" % Test',
        run["bash"],
    )
    assert not run.get("continueOnError", False)
    publish = next(step for step in steps if step.get("task") == "PublishTestResults@2")
    assert publish["condition"] == "succeededOrFailed()"
    assert publish["inputs"]["failTaskOnFailedTests"] is True
    assert publish["inputs"]["failTaskOnMissingResultsFile"] is True


def test_recovery_job_selects_and_publishes_every_delta_suite():
    data = yaml.safe_load(_pipeline_text())
    recovery = next(
        job for job in _jobs(data["jobs"]) if job["job"] == "AIPromptRecovery"
    )
    run = next(
        step for step in recovery["steps"] if step.get("displayName") == "Test recovery"
    )
    assert '"cognitive/testOnly $(RECOVERY_SUITES)"' in run["bash"]
    lanes = recovery["strategy"]["matrix"]
    selectors = [
        selector
        for lane in lanes.values()
        for selector in lane["RECOVERY_SUITES"].split()
    ]
    test_root = (
        REPO_ROOT / "cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services"
    )
    delta_bases = {
        "ai": "AIPromptOutputTestBase",
        "contentunderstanding": "ContentUnderstandingDurableTestBase",
    }
    suites = [
        (package, suite)
        for package, base in delta_bases.items()
        for source in (test_root / package).glob("*Suite.scala")
        for suite in re.findall(
            rf"class\s+(\w+)\s+extends\s+{base}\b", source.read_text()
        )
    ]
    names = [suite for _, suite in suites]
    assert "AIPromptStorageProcessSuite" in names
    assert "AIRecoveryJsonSuite" in names
    assert "ContentUnderstandingDurableRecoverySuite" in names
    publish = next(
        step for step in recovery["steps"] if step.get("task") == "PublishTestResults@2"
    )
    reports = publish["inputs"]["testResultsFiles"].splitlines()
    for package, suite in suites:
        assert (
            sum(fnmatch.fnmatchcase(suite, selector) for selector in selectors) == 1
        ), suite
        report = (
            "cognitive/target/test-reports/"
            f"TEST-com.microsoft.azure.synapse.ml.services.{package}.{suite}.xml"
        )
        assert any(fnmatch.fnmatchcase(report, pattern) for pattern in reports), suite
    for selector in selectors:
        assert any(fnmatch.fnmatchcase(suite, selector) for suite in names), selector


def test_build_docker_allows_time_for_both_image_builds():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    assert jobs["BuildDocker"]["timeoutInMinutes"] >= 120


def test_build_docker_reuses_bootstrap_layers_and_emits_progress():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    image_builds = [
        step
        for step in jobs["BuildDocker"]["steps"]
        if step.get("displayName") in {"Demo Image Build", "Minimal Image Build"}
    ]

    assert len(image_builds) == 2
    for step in image_builds:
        assert "--quiet" not in step["inputs"]["arguments"]
        assert (
            "--build-arg PYTHON_VERSION=$(pythonVersion)" in step["inputs"]["arguments"]
        )
        assert step["env"]["DOCKER_BUILDKIT"] == "1"
        assert step["env"]["BUILDKIT_PROGRESS"] == "plain"

    version_step = next(
        step
        for step in jobs["BuildDocker"]["steps"]
        if step.get("displayName") == "Get Docker Tag + Version"
    )
    assert "tools/ci/get_python_version.sh" in version_step["bash"]
    assert "variable=pythonVersion" in version_step["bash"]

    dependency_marker = "# SYNAPSEML_BOOTSTRAP_END"
    demo_bootstrap, separator, _ = DEMO_DOCKERFILE.read_text().partition(
        dependency_marker
    )
    assert separator
    minimal_bootstrap, separator, _ = MINIMAL_DOCKERFILE.read_text().partition(
        dependency_marker
    )
    assert separator
    assert demo_bootstrap == minimal_bootstrap
    assert "pip install --no-cache-dir" in DEMO_DOCKERFILE.read_text()
    assert "pip install --no-cache-dir" in MINIMAL_DOCKERFILE.read_text()
    assert "conda create -y -p /opt/conda-env" in DEMO_DOCKERFILE.read_text()
    assert "conda create -y -p /opt/conda-env" in MINIMAL_DOCKERFILE.read_text()
    assert '"python=${PYTHON_VERSION}"' in DEMO_DOCKERFILE.read_text()
    assert '"python=${PYTHON_VERSION}"' in MINIMAL_DOCKERFILE.read_text()
    assert '"pyspark==${SPARK_VERSION}"' in MINIMAL_DOCKERFILE.read_text()
    assert "PYTHON_VERSION build argument is required" in DEMO_DOCKERFILE.read_text()
    assert "PYTHON_VERSION build argument is required" in MINIMAL_DOCKERFILE.read_text()


def test_publish_jobs_resolve_and_preserve_package_versions():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}

    publish = jobs["Publish"]
    publish_steps = publish["steps"]
    assert any(step.get("task") == "MavenAuthenticate@0" for step in publish_steps)
    assert any(step.get("template") == "templates/conda.yml" for step in publish_steps)
    assert any(step.get("template") == "templates/kv.yml" for step in publish_steps)
    version_step = next(
        step
        for step in publish_steps
        if step.get("displayName") == "Resolve package version"
    )
    assert "get_sbt_version.sh" in version_step["bash"]
    artifact_step = next(
        step for step in publish_steps if step.get("displayName") == "Publish Artifacts"
    )
    artifact_script = artifact_step["inputs"]["inlineScript"]
    for task in (
        "packagePython uploadNotebooks",
        "publishBlob publishDocs publishR publishPython",
        "publishLocalSigned",
    ):
        assert task in artifact_script
    assert artifact_step["env"]["SYNAPSEML_ENABLE_PUBLISH"] is True
    assert "$(packageVersion)" in artifact_script

    release = jobs["Release"]
    release_steps = release["steps"]
    release_version = next(
        step
        for step in release_steps
        if step.get("displayName") == "Validate release package version"
    )
    assert "get_sbt_version.sh" in release_version["bash"]
    assert 'EXPECTED_VERSION="${RELEASE_TAG#v}"' in release_version["bash"]
    assert "PACKAGE_VERSION" in release_version["bash"]
    release_guard_index = release_steps.index(release_version)
    side_effect_steps = [
        next(step for step in release_steps if "publishPypi" in step.get("bash", "")),
        next(
            step
            for step in release_steps
            if "publishLocalSigned" in step.get("bash", "")
        ),
        next(
            step
            for step in release_steps
            if step.get("displayName") == "ESRP Publish Package"
        ),
    ]
    assert all(
        release_guard_index < release_steps.index(step) for step in side_effect_steps
    )
    assert not any(step.get("task") == "GitHubRelease@1" for step in release_steps)
    assert "isMaster" not in str(release)
    assert {"Style", "UnitTests", "PythonTests", "Publish"} <= set(release["dependsOn"])
    plan_guard = next(
        step
        for step in release_steps
        if step.get("displayName") == "Validate approved Maven release source"
    )
    assert release_steps.index(plan_guard) < release_guard_index
    assert (
        plan_guard["env"]["RELEASE_PLAN_BASE64"]
        == "${{ parameters.release_plan_base64 }}"
    )


def test_agent_use_node24_is_scoped_to_release():
    pipeline = _pipeline_text()
    data = yaml.safe_load(pipeline)
    release = next(job for job in _jobs(data["jobs"]) if job["job"] == "Release")
    variable = "AGENT_USE_NODE24"
    assert release["variables"][variable] == "true"
    assert pipeline.upper().count(variable) == 1
    for template in (REPO_ROOT / "templates").rglob("*"):
        if template.is_file():
            assert variable not in template.read_text().upper(), template


def test_maven_receipt_follows_esrp_publication_and_uses_its_actual_directory():
    data = yaml.safe_load(_pipeline_text())
    release = next(job for job in _jobs(data["jobs"]) if job["job"] == "Release")
    steps = release["steps"]
    esrp = next(step for step in steps if step.get("task") == "EsrpRelease@14")
    assert esrp["inputs"]["contenttype"] == "Maven"
    receipt = next(
        step
        for step in steps
        if step.get("displayName")
        == "Record published Maven source and artifact hashes"
    )
    published_root = esrp["inputs"]["folderlocation"]
    assert f'--artifact-root "{published_root}"' in receipt["bash"]
    assert ".ivy2" not in receipt["bash"]
    assert "--blob-receipt" in receipt["bash"]
    assert steps.index(esrp) < steps.index(receipt)
    assert any(
        "prepare_jar.py" in step.get("bash", "")
        and f'--output "{published_root}"' in step["bash"]
        for step in steps[: steps.index(esrp)]
    )


def test_blob_receipt_uses_publish_job_bytes_and_exact_attempt_handoff():
    data = yaml.safe_load(_pipeline_text())
    jobs = {job["job"]: job for job in _jobs(data["jobs"])}
    publish = next(
        step
        for step in jobs["Publish"]["steps"]
        if step.get("displayName") == "Publish Artifacts"
    )
    script = publish["inputs"]["inlineScript"]
    assert (
        script.index("sbt -DskipCodegen=true publishBlob")
        < script.index("release_guard.py blob-receipt")
        < script.index("sbt genBuildInfo")
    )
    assert '--artifact-root "$HOME/.m2/repository/com/microsoft/azure"' in script
    assert "blob-provenance.json" in script
    assert "release-provenance.json" not in script
    assert (
        publish["env"]["RELEASE_PLAN_BASE64"] == "${{ parameters.release_plan_base64 }}"
    )
    release = jobs["Release"]
    assert release["variables"]["releaseBlobArtifact"] == (
        "$[ dependencies.Publish.outputs['publishArtifacts.blobArtifactName'] ]"
    )
    steps = release["steps"]
    download = next(
        s
        for s in steps
        if s.get("displayName") == "Download published Blob Maven hashes"
    )
    handoff = next(
        s
        for s in steps
        if s.get("displayName") == "Validate Blob Maven receipt handoff"
    )
    receipt = next(
        s
        for s in steps
        if s.get("displayName") == "Record published Maven source and artifact hashes"
    )
    assert steps.index(handoff) < steps.index(download) < steps.index(receipt)
    assert download["inputs"]["buildType"] == "current"
    assert download["inputs"]["artifactName"] == "$(releaseBlobArtifact)"
    directory = download["inputs"]["targetPath"]
    assert f'--blob-receipt "{directory}/blob-provenance.json"' in receipt["bash"]


def test_primary_api_docs_publication_is_source_bound_and_precedes_maven_upload():
    data = yaml.safe_load(_pipeline_text())
    jobs = {job["job"]: job for job in _jobs(data["jobs"])}
    publish = jobs["Publish"]
    task = next(
        step
        for step in publish["steps"]
        if step.get("displayName") == "Publish Artifacts"
    )
    guarded = publish["steps"][0]["${{ if eq(parameters.publishRelease, true) }}"]
    assert any("release_guard.py maven" in step.get("bash", "") for step in guarded)
    script = task["inputs"]["inlineScript"]
    primary = script.split('case "${PRIMARY_RELEASE,,}" in', 1)[1].split("esac", 1)[0]
    assert "sudo apt-get install graphviz doxygen -y" in primary
    assert "sbt -DskipCodegen=true publishDocs" in primary
    assert "release_guard.py api-docs" in primary
    assert "false) ;;" in primary
    assert "Invalid primary release identity." in primary
    assert (
        script.index("sbt packagePython")
        < script.index("sbt -DskipCodegen=true publishDocs")
        < script.index("release_guard.py api-docs")
        < script.index("sbt -DskipCodegen=true publishBlob")
    )
    assert not any(
        name in primary for name in ("uploadNotebooks", "publishR", "publishPython")
    )
    assert task["env"]["PRIMARY_RELEASE"] == "$(isPrimaryRelease)"
    assert task["env"]["RELEASE_PLAN_ID"] == "${{ parameters.release_plan_id }}"
    assert task["env"]["RELEASE_PLAN_BASE64"] == "${{ parameters.release_plan_base64 }}"
    assert task["env"]["SYNAPSEML_ENABLE_PUBLISH"] is True
    assert "Publish" in jobs["Release"]["dependsOn"]
    assert not any(
        "publishDocs" in str(step) or "api-docs" in str(step)
        for step in jobs["Release"]["steps"]
    )


@pytest.mark.parametrize(
    "release_requested", ["true", "True", "false", "False", "invalid"]
)
@pytest.mark.parametrize("failure", ["none", "activation", "sbt"])
@pytest.mark.parametrize("primary", ["true", "false"])
def test_publication_script_respects_the_approved_artifact_family(
    tmp_path, release_requested, failure, primary
):
    jobs = {job["job"]: job for job in _jobs(yaml.safe_load(_pipeline_text())["jobs"])}
    task = next(
        step
        for step in jobs["Publish"]["steps"]
        if step.get("displayName") == "Publish Artifacts"
    )
    script = (
        task["inputs"]["inlineScript"]
        .replace("$(packageVersion)", "9.9.9")
        .replace("$(Build.ArtifactStagingDirectory)", str(tmp_path))
        .replace("$(System.JobAttempt)", "1")
    )
    calls = tmp_path / "sbt-calls"
    stub = """
unset SYNAPSEML_TEST_PREVIOUS_ADDR2LINE
sbt() {
  case "$-" in *u*) ;; *) return 99 ;; esac
  printf '%s\\n' "$*" >> "$SBT_CALLS"
  if [ "$SIMULATED_FAILURE" = sbt ]; then return 31; fi
}
sudo() { :; }
python3() { :; }
source() {
  local previous="$SYNAPSEML_TEST_PREVIOUS_ADDR2LINE"
  if [ "$SIMULATED_FAILURE" = activation ]; then return 23; fi
}
"""
    result = subprocess.run(
        ["bash", "-c", stub + script],
        cwd=tmp_path,
        env={
            **os.environ,
            "SBT_CALLS": str(calls),
            "RELEASE_REQUESTED": release_requested,
            "PRIMARY_RELEASE": primary,
            "SIMULATED_FAILURE": failure,
        },
        capture_output=True,
        text=True,
        check=False,
    )
    observed = calls.read_text().splitlines() if calls.exists() else []
    if release_requested == "invalid":
        assert result.returncode != 0
        assert not observed
        return
    if failure == "activation":
        assert result.returncode == 23, result.stderr
        assert not observed
        return
    if failure == "sbt":
        assert result.returncode == 31, result.stderr
        assert len(observed) == 1
        assert observed[0].startswith("packagePython")
        return
    assert result.returncode == 0, result.stderr
    assert task["env"]["RELEASE_REQUESTED"] == "${{ parameters.publishRelease }}"
    assert any("publishBlob" in command for command in observed)
    assert any("publishLocalSigned" in command for command in observed)
    non_maven = {"uploadNotebooks", "publishDocs", "publishR", "publishPython"}
    published = {word for command in observed for word in command.split()}
    if release_requested.lower() == "true":
        assert non_maven.intersection(published) == (
            {"publishDocs"} if primary == "true" else set()
        )
    else:
        assert non_maven <= published


def test_release_publication_waits_only_for_enabled_optional_test_jobs():
    jobs = {job["job"]: job for job in _jobs(yaml.safe_load(_pipeline_text())["jobs"])}
    publish = jobs["Publish"]
    dependencies = publish["${{ if eq(parameters.publishRelease, true) }}"]["dependsOn"]
    assert dependencies == [
        "BuildAndCacheSbt",
        "BuildLightGBMArm64Natives",
        "Style",
        "UnitTests",
        "AIPromptRecovery",
        "PythonTests",
        "BuildDocker",
        {"${{ if eq(parameters.testR, true) }}": ["RTests"]},
        {
            "${{ if eq(parameters.testDatabricksE2E, true) }}": [
                "DatabricksCPUE2E",
                "DatabricksGPUE2E",
            ]
        },
        {"${{ if eq(parameters.testFabricE2E, true) }}": ["FabricE2E"]},
        {"${{ if eq(parameters.testWebsiteSamples, true) }}": ["WebsiteSamplesTests"]},
    ]
    required_tests = {
        name
        for name, job in jobs.items()
        if any(
            "parameters." + flag + " }}" in str(job.get("condition", ""))
            for flag in ("testStyle", "testUnit", "testPython")
        )
    }
    assert required_tests == {"Style", "UnitTests", "AIPromptRecovery", "PythonTests"}
    assert required_tests <= {name for name in dependencies if isinstance(name, str)}
    assert publish["${{ else }}"]["dependsOn"] == [
        "BuildAndCacheSbt",
        "BuildLightGBMArm64Natives",
    ]
    assert "succeeded()" in publish["condition"]


def test_release_job_dependencies_exist_under_the_publication_guards():
    nodes = yaml.safe_load(_pipeline_text())["jobs"]
    assert {
        condition: [job["job"] for job in selected]
        for node in nodes
        if "job" not in node
        for condition, selected in node.items()
    } == {
        "${{ if eq(parameters.publishArtifacts, true) }}": ["Publish"],
        "${{ if and(eq(parameters.publishRelease, true), eq(parameters.publishArtifacts, true)) }}": [
            "Release"
        ],
    }
    jobs = {job["job"]: job for job in _jobs(nodes)}
    assert set(jobs["Release"]["dependsOn"]) <= set(jobs)


def test_style_does_not_restore_the_full_conda_environment():
    data = yaml.safe_load(_pipeline_text())
    jobs = {j.get("job"): j for j in _jobs(data["jobs"])}
    style = jobs["Style"]
    templates = [step.get("template") for step in style["steps"] if "template" in step]
    assert "templates/conda.yml" not in templates
    python_style = next(
        step
        for step in style["steps"]
        if step.get("displayName") == "Python Style Check"
    )
    assert "black[jupyter]==22.3.0" in python_style["bash"]


def test_every_sbt_running_job_waits_for_the_prewarm_cache():
    """Each sbt job must restore the cache after the required prewarm job."""
    data = yaml.safe_load(_pipeline_text())

    def flatten(obj):
        out = []
        if isinstance(obj, dict):
            for v in obj.values():
                out += flatten(v)
        elif isinstance(obj, list):
            for v in obj:
                out += flatten(v)
        elif isinstance(obj, str):
            out.append(obj)
        return out

    offenders = []
    for job in _jobs(data["jobs"]):
        if job["job"] == "BuildAndCacheSbt":
            continue
        steps = job.get("steps", [])
        texts = flatten(steps)
        runs_sbt = any(
            "sbt " in t or t.strip().startswith("sbt") or "sbt_retry.sh" in t
            for t in texts
        )
        templates = [
            s.get("template")
            for s in steps
            if isinstance(s, dict) and s.get("template")
        ]
        uses_cache = "templates/sbt_cache.yml" in templates
        dependency_cases = (
            [job]
            if "dependsOn" in job
            else [
                value
                for key, value in job.items()
                if key.startswith("${{") and isinstance(value, dict)
            ]
        )

        def waits_for_cache(case):
            dependencies = case.get("dependsOn", [])
            if isinstance(dependencies, str):
                dependencies = [dependencies]
            return "BuildAndCacheSbt" in dependencies

        waits_in_every_case = bool(dependency_cases) and all(
            waits_for_cache(case) for case in dependency_cases
        )
        condition = job.get("condition")
        conditions = (
            [condition]
            if condition is not None
            else [
                branch["condition"]
                for key, branch in job.items()
                if key.startswith("${{")
                and isinstance(branch, dict)
                and "condition" in branch
            ]
        )
        gated_by_success = all("succeeded()" in c for c in conditions)
        if runs_sbt and (
            not uses_cache or not waits_in_every_case or not gated_by_success
        ):
            offenders.append(job.get("job"))
    assert not offenders, f"sbt jobs missing required cache gate: {offenders}"


NATIVES_TPL = "templates/lightgbm_arm64_natives.yml"
NATIVES_ARTIFACT_VAR = (
    "$[ dependencies.BuildLightGBMArm64Natives.outputs"
    "['publishNatives.artifactName'] ]"
)
NATIVES_DIR = "$(Pipeline.Workspace)/lightgbm-linux-aarch64"


def _assert_natives_before(steps, step, template):
    natives = next(item for item in steps if item.get("template") == template)
    assert steps.index(natives) < steps.index(step)
    assert step["env"]["SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR"] == NATIVES_DIR
    assert step["env"]["SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES"] == "true"


def test_every_publisher_bundles_lightgbm_arm64_natives():
    # Publishers other than Fabric share a snapshot coordinate, so a publisher
    # without the natives could overwrite a bundled jar.
    jobs = {job["job"]: job for job in _jobs(yaml.safe_load(_pipeline_text())["jobs"])}
    build = jobs["BuildLightGBMArm64Natives"]
    cache = next(step for step in build["steps"] if step.get("task") == "Cache@2")
    assert cache["continueOnError"] is True
    name_step = next(
        step for step in build["steps"] if step.get("name") == "publishNatives"
    )
    assert "lightgbm-linux-aarch64-$(System.JobAttempt)" in name_step["bash"]
    publish_natives = next(
        step
        for step in build["steps"]
        if step.get("task") == "PublishPipelineArtifact@1"
    )
    assert publish_natives["inputs"]["artifact"] == "$(publishNatives.artifactName)"

    publish = jobs["Publish"]
    for branch in ("${{ if eq(parameters.publishRelease, true) }}", "${{ else }}"):
        assert "BuildLightGBMArm64Natives" in publish[branch]["dependsOn"]
    assert "BuildLightGBMArm64Natives" in jobs["Release"]["dependsOn"]
    for job_name, step_name in (
        ("Publish", "Publish Artifacts"),
        ("Release", "publish python package to pypi"),
        ("Release", "publish jar package to maven central"),
    ):
        job = jobs[job_name]
        assert job["variables"]["lightgbmArm64NativesArtifact"] == NATIVES_ARTIFACT_VAR
        step = next(
            item for item in job["steps"] if item.get("displayName") == step_name
        )
        _assert_natives_before(job["steps"], step, NATIVES_TPL)

    template_publishers = [
        name
        for name, job in jobs.items()
        if any(
            step.get("template")
            in ("templates/publish.yml", "templates/databricks_e2e_steps.yml")
            for step in job.get("steps", [])
        )
    ]
    assert {"DatabricksCPUE2E", "DatabricksGPUE2E", "FabricE2E"} <= set(
        template_publishers
    )
    for name in template_publishers:
        job = jobs[name]
        assert "BuildLightGBMArm64Natives" in job["dependsOn"], name
        assert job["variables"]["lightgbmArm64NativesArtifact"] == NATIVES_ARTIFACT_VAR

    publish_steps = yaml.safe_load(PUBLISH_TPL.read_text(encoding="utf-8"))["steps"]
    blob = next(
        step for step in publish_steps if step.get("displayName") == "Publish Artifacts"
    )
    _assert_natives_before(publish_steps, blob, "lightgbm_arm64_natives.yml")

    natives_steps = yaml.safe_load(
        (REPO_ROOT / NATIVES_TPL).read_text(encoding="utf-8")
    )["steps"]
    check, download = natives_steps
    assert "^lightgbm-linux-aarch64-[1-9][0-9]*$" in check["bash"]
    assert download["task"] == "DownloadPipelineArtifact@2"
    assert download["inputs"]["artifactName"] == "$(lightgbmArm64NativesArtifact)"
    assert download["inputs"]["targetPath"] == NATIVES_DIR
