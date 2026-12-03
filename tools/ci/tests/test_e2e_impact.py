# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from tools.ci.e2e_impact import (
    ALL_SUITES,
    CU_FILES,
    CU_OUTPUT,
    CU_PREFIXES,
    CU_TOKEN_PREFIXES,
    GOVERNANCE_FILES,
    MODULES,
    OUTPUTS,
    changed_paths,
    required_suites,
    requires_content_understanding,
    select_outputs,
    select_suites,
    suites_for_path,
)


ROOT = Path(__file__).resolve().parents[3]
RUNTIME_PATH = "core/src/main/scala/example/Runtime.scala"
PYTHON_TEST = "core/src/test/python/synapsemltest/test_example.py"
CU_RUNTIME_PATH = (
    "cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/"
    "contentunderstanding/ContentUnderstanding.scala"
)
FULL_OUTPUTS = {variable: True for variable in (*OUTPUTS.values(), CU_OUTPUT)}


@pytest.mark.parametrize("path", sorted(GOVERNANCE_FILES))
def test_governance_files_do_not_change_runtime_inputs(path):
    assert suites_for_path(path) == frozenset()


@pytest.mark.parametrize("module", MODULES)
@pytest.mark.parametrize(
    "suffix", ["test_example.py", "helpers/data.json", "conftest.py"]
)
def test_python_test_inputs_do_not_change_notebook_inputs(module, suffix):
    assert suites_for_path(f"{module}/src/test/python/{suffix}") == frozenset()


@pytest.mark.parametrize("module", MODULES)
def test_r_test_inputs_do_not_change_notebook_inputs(module):
    assert (
        suites_for_path(f"{module}/src/test/R/testthat/test-example.R") == frozenset()
    )


@pytest.mark.parametrize(
    "path",
    [
        "website/doctest.py",
        "website/src/pages/index.js",
        "website/package-lock.json",
        "docs/Quick Examples/transformers/cognitive/_Translator.md",
    ],
)
def test_website_inputs_do_not_change_notebook_inputs(path):
    assert suites_for_path(path) == frozenset()


@pytest.mark.parametrize(
    "path",
    [
        ".github/skills/example/SKILL.md",
        ".agents/skills/README.md",
        "reviews/round-1.md",
    ],
)
def test_agent_guidance_and_review_records_are_not_runtime_inputs(path):
    assert suites_for_path(path) == frozenset()


def test_r_runner_is_only_consumed_by_r_tests():
    assert suites_for_path("tools/tests/run_r_tests.R") == frozenset()


@pytest.mark.parametrize(
    "path",
    [
        RUNTIME_PATH,
        "opencv/src/main/scala/example/Image.scala",
        "lightgbm/src/main/python/synapse/ml/lightgbm/LightGBMClassifier.py",
        "cognitive/src/test/scala/example/ServiceSuite.scala",
        "core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/TestGen.scala",
        "core/src/test/scala/com/microsoft/azure/synapse/ml/nbtest/NewHelper.scala",
        "core/src/test/resources/README.md",
        "docs/Explore Algorithms/Deep Learning/ONNX.md",
        "docs/Explore Algorithms/Deep Learning/Fine-tune.ipynb",
        "docs/Quick Examples/example.ipynb",
        "docs/Quick Examples/data.json",
        "docs/Reference/Developer Setup.md",
        "docs/data/model.json",
        "environment.yml",
        "environment.dev.yml",
        "build.sbt",
        "project/CodegenPlugin.scala",
        "templates/sbt_cache.yml",
        "pipeline.yaml",
        ".github/workflows/pr-validation.yml",
        ".github/skills/example/scripts/run.py",
        ".pipelines/clean-acr.yml",
        "tools/ci/e2e_impact.py",
        "tools/ci/tests/test_e2e_impact.py",
        "tools/docker/demo/Dockerfile",
        "tools/pytest/run_all_tests.py",
        "new-module/src/test/python/test_example.py",
        "core/src/test/r/test-example.R",
        "README.md.scala",
        "reviews/not-a-review.py",
        "unknown.md",
    ],
)
def test_unknown_shared_and_runtime_inputs_keep_every_family(path):
    assert suites_for_path(path) == ALL_SUITES


@pytest.mark.parametrize(
    "path",
    [
        "",
        "/README.md",
        "./README.md",
        "../README.md",
        "website/../build.sbt",
        "website//README.md",
        "website\\README.md",
        "C:/README.md",
        "website/",
        "website/\n##vso[task.setvariable variable=x]false.md",
        "website/\N{SNOWMAN}.md",
    ],
)
def test_ambiguous_paths_keep_every_family(path):
    assert suites_for_path(path) == ALL_SUITES


def test_empty_and_mixed_changes_cannot_hide_impact():
    assert required_suites([]) == ALL_SUITES
    assert required_suites(["README.md", PYTHON_TEST]) == frozenset()
    assert (
        required_suites(
            [PYTHON_TEST, "tools/tests/run_r_tests.R", "website/doctest.py"]
        )
        == frozenset()
    )
    assert required_suites(["README.md", RUNTIME_PATH]) == ALL_SUITES
    for path in ("README.md", PYTHON_TEST, "website/doctest.py"):
        assert required_suites([path, "unknown"]) == ALL_SUITES


@pytest.mark.parametrize(
    "path",
    [
        "cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/"
        "contentunderstanding/ContentUnderstanding.scala",
        "cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py",
        "cognitive/src/test/python/synapsemltest/services/content_understanding_fixtures.py",
        "cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ai/AIDefaults.scala",
        "docs/Explore Algorithms/AI Services/Content Understanding.md",
        "docs/Explore Algorithms/AI Services/Quickstart - Azure Content Understanding in Spark.ipynb",
        "docs/Explore Algorithms/AI Services/AI Defaults.md",
        "docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md",
        "tools/ci/run_content_understanding_e2e.py",
        "tools/ci/run_content_understanding_notebook.py",
        "tools/ci/diagnose_content_understanding.py",
        "tools/ci/README.md",
        "tools/ci/tests/test_content_understanding_notebook.py",
        "tools/ci/e2e_impact.py",
        "tools/ci/tests/test_e2e_impact.py",
        "tools/ci/tests/test_pipeline_yaml.py",
        "pipeline.yaml",
        "build.sbt",
        "environment.yml",
        "project/CodegenPlugin.scala",
        "templates/conda.yml",
        "templates/kv.yml",
        "templates/sbt_cache.yml",
        "templates/update_cli.yml",
        "core/src/main/python/synapse/ml/core/init_spark.py",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/io/http/Clients.scala",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/param/JsonEncodableParam.scala",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/codegen/CodegenConfig.scala",
        "cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/CognitiveServiceBase.scala",
        "cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/ServiceHeaderValues.scala",
        "docs/Quick Examples/transformers/transformers_cognitive.md",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/core/contracts/Params.scala",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/core/utils/JarLoadingUtils.scala",
        "core/src/main/scala/org/apache/spark/injections/UDFUtils.scala",
        "core/src/main/scala/org/apache/spark/ml/NamespaceInjections.scala",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/core/schema/DatasetExtensions.scala",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/logging/SynapseMLLogging.scala",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/stages/DropColumns.scala",
        "core/src/main/scala/com/microsoft/azure/synapse/ml/stages/Lambda.scala",
        "cognitive/src/main/python/synapse/ml/services/__init__.py",
        "cognitive/src/main/python/synapse/ml/services/ai/AIDefaults.py",
        "cognitive/src/test/python/synapsemltest/services/test_AIDefaults.py",
        "cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/ai/AIDefaultsSuite.scala",
        "core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyTestGen.scala",
        "core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/TestGen.scala",
    ],
)
def test_cu_code_docs_and_gate_changes_enable_live_tests(path):
    assert requires_content_understanding([path])
    assert requires_content_understanding(["README.md", path])


def test_audited_cu_inputs_exist_in_the_current_checkout():
    assert not [path for path in CU_FILES if not (ROOT / path).is_file()]
    assert not [
        prefix
        for prefix in (*CU_PREFIXES, *CU_TOKEN_PREFIXES)
        if not (ROOT / prefix).is_dir() or not prefix.endswith("/")
    ]


def test_python_setup_templates_and_bootstrap_helper_keep_cu_enabled():
    pipeline = yaml.safe_load((ROOT / "pipeline.yaml").read_text())
    job = next(job for job in pipeline["jobs"] if job.get("job") == "PythonTests")
    steps = job["steps"]
    last_live_step = max(
        index
        for index, step in enumerate(steps)
        if CU_OUTPUT in step.get("condition", "")
    )
    templates = {
        step["template"] for step in steps[:last_live_step] if "template" in step
    }
    assert templates
    for template in templates:
        assert requires_content_understanding([template]), template
    cache = yaml.safe_load((ROOT / "templates" / "sbt_cache.yml").read_text())
    retry_script = next(
        parameter["default"]
        for parameter in cache["parameters"]
        if parameter["name"] == "retryScriptPath"
    )
    assert requires_content_understanding([retry_script]), retry_script


@pytest.mark.parametrize(
    "paths",
    [
        ["README.md"],
        [RUNTIME_PATH],
        [PYTHON_TEST, "website/package.json"],
        ["cognitive/src/main/scala/example/OtherService.scala"],
        ["docs/Explore Algorithms/AI Services/OpenAI.md"],
        [
            "cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/"
            "openai/OpenAIDefaults.scala"
        ],
        ["cognitive/src/main/python/synapse/ml/services/openai/OpenAIDefaults.py"],
        [
            "cognitive/src/test/python/synapsemltest/services/openai/"
            "test_OpenAIDefaults.py"
        ],
        [
            "cognitive/src/test/scala/com/microsoft/azure/synapse/ml/services/"
            "openai/OpenAIDefaultsSuite.scala"
        ],
        ["tools/ci/patch_internal_typing_support.py"],
        ["reviews/pr-2879/content_understanding.md"],
        ["environment.dev.yml"],
        ["tools/ci/get_python_version.sh"],
        ["tools/ci/get_sbt_version.sh"],
        [
            "cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/"
            "aifoundry/AIFoundryChatCompletion.scala"
        ],
    ],
)
def test_unrelated_changes_do_not_enable_cu_live_tests(paths):
    assert not requires_content_understanding(paths)


@pytest.mark.parametrize(
    "paths",
    [None, [], ["../README.md"], ["docs/\N{SNOWMAN}.md"], ["README.md", "../bad"]],
)
def test_uncertain_changes_keep_cu_live_tests_enabled(paths):
    assert requires_content_understanding(paths)


@pytest.mark.parametrize(
    "paths,required,reason",
    [
        (
            ["tools/ci/run_content_understanding_e2e.py"],
            True,
            'CU live tests required by "tools/ci/run_content_understanding_e2e.py"',
        ),
        (["README.md"], False, "No changed path requires CU live tests"),
        (None, True, None),
        ([], True, "Unproven changes"),
        (["../bad"], True, 'Unproven changed path "../bad"'),
    ],
)
def test_cu_decision_logs_its_reason_without_changing_stdout(
    capsys, paths, required, reason
):
    assert requires_content_understanding(paths) is required
    output = capsys.readouterr()
    assert not output.out
    if reason is not None:
        assert reason in output.err
    else:
        assert not output.err


def git(repo, *args, input=None):
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        input=input,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


@pytest.fixture
def make_pr(tmp_path):
    def create(changes):
        repo = tmp_path / "repo"
        repo.mkdir()
        git(repo, "init", "--initial-branch=master")
        for key, value in (
            ("user.name", "CI selection test"),
            ("user.email", "ci@example.test"),
            ("core.autocrlf", "false"),
            ("core.hooksPath", str(tmp_path / "disabled-hooks")),
            ("commit.gpgsign", "false"),
        ):
            git(repo, "config", key, value)
        for path in ("README.md", RUNTIME_PATH, PYTHON_TEST, CU_RUNTIME_PATH):
            file = repo / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("baseline\n")
        git(repo, "add", ".")
        git(repo, "commit", "-m", "baseline")
        git(repo, "checkout", "-b", "source")
        for path, text in changes.items():
            file = repo / path
            if text is None:
                file.unlink()
            else:
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_text(text)
        git(repo, "add", ".")
        git(repo, "commit", "--allow-empty", "-m", "source")
        source = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "-b", "queued-merge", "master")
        git(repo, "merge", "--no-ff", "source", "-m", "queued PR merge")
        env = {
            "BUILD_REASON": "PullRequest",
            "BUILD_SOURCEBRANCH": "refs/pull/123/merge",
            "BUILD_SOURCEVERSION": git(repo, "rev-parse", "HEAD"),
            "SYSTEM_PULLREQUEST_SOURCECOMMITID": source,
            "SYNAPSEML_FULL_TESTS": "false",
        }
        return repo, env

    return create


@pytest.mark.parametrize(
    "changes,expected",
    [
        ({"README.md": "changed\n"}, frozenset()),
        ({PYTHON_TEST: "changed\n"}, frozenset()),
        ({PYTHON_TEST: None}, frozenset()),
        ({"website/space in name.md": "changed\n"}, frozenset()),
        ({RUNTIME_PATH: "changed\n"}, ALL_SUITES),
        ({RUNTIME_PATH: None, "reviews/moved.md": "baseline\n"}, ALL_SUITES),
        ({}, ALL_SUITES),
    ],
)
def test_real_merge_add_modify_delete_rename_and_empty_diff(make_pr, changes, expected):
    repo, env = make_pr(changes)
    assert select_suites(repo, env) == expected


@pytest.mark.parametrize(
    "changes,expected",
    [
        ({"README.md": "changed\n"}, False),
        ({CU_RUNTIME_PATH: None}, True),
        ({CU_RUNTIME_PATH: None, "reviews/moved.md": "baseline\n"}, True),
        (
            {"docs/Explore Algorithms/AI Services/Content Understanding.md": "new\n"},
            True,
        ),
        (
            {
                RUNTIME_PATH: None,
                "docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md": "moved\n",
            },
            True,
        ),
        ({}, True),
    ],
)
def test_cu_gate_uses_validated_merge_changes(make_pr, changes, expected):
    repo, env = make_pr(changes)
    assert select_outputs(repo, env)[CU_OUTPUT] == expected


def test_target_advancement_cannot_erase_the_queued_runtime_change(make_pr):
    repo, env = make_pr({RUNTIME_PATH: "changed\n"})
    git(repo, "checkout", "master")
    git(repo, "merge", "--ff-only", "source")
    git(repo, "checkout", "queued-merge")
    assert git(repo, "diff", "--name-only", "master", "HEAD") == ""
    assert select_suites(repo, env) == ALL_SUITES
    assert changed_paths(repo, env) == [RUNTIME_PATH]


@pytest.mark.parametrize("depth,expected", [(1, ALL_SUITES), (2, frozenset())])
def test_shallow_history_fails_open_unless_both_parents_are_available(
    make_pr, tmp_path, depth, expected
):
    repo, env = make_pr({PYTHON_TEST: "changed\n"})
    clone = tmp_path / "clone"
    git(tmp_path, "clone", "--depth", str(depth), repo.as_uri(), str(clone))
    assert select_suites(clone, env) == expected
    assert select_outputs(clone, env)[CU_OUTPUT] is (depth == 1)


@pytest.mark.parametrize("mode", ["120000", "160000"])
def test_symlinks_and_gitlinks_under_safe_paths_cannot_skip_tests(make_pr, mode):
    repo, env = make_pr({"README.md": "changed\n"})
    git(repo, "checkout", "source")
    oid = (
        git(repo, "hash-object", "-w", "--stdin", input="outside")
        if mode == "120000"
        else git(repo, "rev-parse", "HEAD")
    )
    git(repo, "update-index", "--add", "--cacheinfo", f"{mode},{oid},README.md")
    git(repo, "commit", "-m", "change type")
    env["SYSTEM_PULLREQUEST_SOURCECOMMITID"] = git(repo, "rev-parse", "HEAD")
    merge = git(
        repo,
        "commit-tree",
        "HEAD^{tree}",
        "-p",
        "master",
        "-p",
        "HEAD",
        "-m",
        "type merge",
    )
    git(repo, "update-ref", "HEAD", merge)
    env["BUILD_SOURCEVERSION"] = merge
    assert select_suites(repo, env) == ALL_SUITES
    assert select_outputs(repo, env) == FULL_OUTPUTS


@pytest.mark.parametrize(
    "reason", ["Schedule", "Manual", "IndividualCI", "BatchedCI", ""]
)
def test_non_pr_runs_do_not_even_consult_git(tmp_path, reason):
    assert (
        select_outputs(
            tmp_path, {"BUILD_REASON": reason, "SYNAPSEML_FULL_TESTS": "false"}
        )
        == FULL_OUTPUTS
    )


@pytest.mark.parametrize("override", ["true", "True", "", "yes", "$(fullTests)"])
def test_forced_or_unknown_full_test_option_runs_everything(tmp_path, override):
    assert (
        select_outputs(
            tmp_path, {"BUILD_REASON": "PullRequest", "SYNAPSEML_FULL_TESTS": override}
        )
        == FULL_OUTPUTS
    )


@pytest.mark.parametrize(
    "key,value",
    [
        ("BUILD_SOURCEBRANCH", "refs/heads/source"),
        ("BUILD_SOURCEBRANCH", "refs/pull/123/head"),
        ("BUILD_SOURCEVERSION", "0" * 40),
        ("SYSTEM_PULLREQUEST_SOURCECOMMITID", ""),
        ("SYSTEM_PULLREQUEST_SOURCECOMMITID", "0" * 40),
    ],
)
def test_incomplete_or_mismatched_pr_metadata_runs_everything(make_pr, key, value):
    repo, env = make_pr({"README.md": "changed\n"})
    env[key] = value
    assert select_suites(repo, env) == ALL_SUITES
    assert select_outputs(repo, env) == FULL_OUTPUTS


def test_source_checkout_cannot_impersonate_a_merge(make_pr):
    repo, env = make_pr({"README.md": "changed\n"})
    git(repo, "checkout", "source")
    env["BUILD_SOURCEVERSION"] = git(repo, "rev-parse", "HEAD")
    assert select_suites(repo, env) == ALL_SUITES
    assert select_outputs(repo, env) == FULL_OUTPUTS


def test_git_failure_is_visible_and_runs_everything(make_pr, tmp_path, capsys):
    _, env = make_pr({"README.md": "changed\n"})
    assert select_outputs(tmp_path, env) == FULL_OUTPUTS
    diagnostics = capsys.readouterr().err
    assert "task.logissue type=warning" in diagnostics
    assert "not a git repository" in diagnostics


@pytest.mark.parametrize(
    "error",
    [
        OSError("git unavailable"),
        subprocess.TimeoutExpired("git", 60),
        ValueError("malformed diff"),
        UnicodeDecodeError("utf8", b"\xff", 0, 1, "invalid path"),
    ],
)
def test_detection_errors_cannot_emit_skip_decisions(monkeypatch, tmp_path, error):
    def fail(*args):
        raise error

    monkeypatch.setattr("tools.ci.e2e_impact.changed_paths", fail)
    assert (
        select_outputs(
            tmp_path, {"BUILD_REASON": "PullRequest", "SYNAPSEML_FULL_TESTS": "false"}
        )
        == FULL_OUTPUTS
    )


@pytest.mark.parametrize(
    "reason,path,overrides,notebooks,cu",
    [
        ("PullRequest", PYTHON_TEST, {}, False, False),
        ("Schedule", PYTHON_TEST, {}, True, True),
        ("Manual", PYTHON_TEST, {}, True, True),
        (
            "PullRequest",
            "docs/Quick Examples/transformers/cognitive/_ContentUnderstanding.md",
            {},
            False,
            True,
        ),
        ("PullRequest", RUNTIME_PATH, {}, True, False),
        (
            "PullRequest",
            "core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/PyTestGen.scala",
            {},
            True,
            True,
        ),
        (
            "PullRequest",
            "core/src/main/scala/com/microsoft/azure/synapse/ml/core/utils/JarLoadingUtils.scala",
            {},
            True,
            True,
        ),
        (
            "PullRequest",
            "core/src/main/scala/org/apache/spark/injections/UDFUtils.scala",
            {},
            True,
            True,
        ),
        ("PullRequest", PYTHON_TEST, {"SYNAPSEML_FULL_TESTS": "true"}, True, True),
        ("PullRequest", PYTHON_TEST, {"BUILD_SOURCEVERSION": "0" * 40}, True, True),
    ],
)
def test_cli_emits_exact_complete_output_contract(
    make_pr, reason, path, overrides, notebooks, cu
):
    repo, env = make_pr({path: "changed\n"})
    env["BUILD_REASON"] = reason
    env.update(overrides)
    result = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "ci" / "e2e_impact.py")],
        cwd=repo,
        env={**os.environ, **env},
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    selected = ALL_SUITES if notebooks else frozenset()
    expected = [
        line
        for suite, variable in OUTPUTS.items()
        for line in (
            f"{variable}={'true' if suite in selected else 'false'}",
            f"##vso[task.setvariable variable={variable};isOutput=true]"
            f"{'true' if suite in selected else 'false'}",
        )
    ]
    decision = "true" if cu else "false"
    expected.extend(
        [
            f"runContentUnderstandingLive={decision}",
            "##vso[task.setvariable variable=runContentUnderstandingLive;"
            f"isOutput=true]{decision}",
        ]
    )
    assert result.stdout.splitlines() == expected


def test_pipeline_gates_only_audited_families_and_keeps_full_schedule():
    pipeline = yaml.safe_load((ROOT / "pipeline.yaml").read_text())
    jobs = {}
    for entry in pipeline["jobs"]:
        # A conditionally included job sits one level down, under its expression key.
        group = [entry] if "job" in entry else next(iter(entry.values()))
        jobs.update((job["job"], job) for job in group)
    job_suites = {
        "DatabricksCPUE2E": "databricks_cpu",
        "DatabricksGPUE2E": "databricks_gpu",
        "FabricE2E": "fabric",
    }
    assert set(job_suites.values()) == ALL_SUITES
    for job, suite in job_suites.items():
        # A job whose condition depends on a template parameter keeps one per branch.
        conditions = (
            [jobs[job]["condition"]]
            if "condition" in jobs[job]
            else [
                branch["condition"]
                for key, branch in jobs[job].items()
                if key.startswith("${{") and isinstance(branch, dict)
            ]
        )
        assert conditions
        for condition in conditions:
            assert (
                "ne(dependencies.BuildAndCacheSbt.outputs"
                f"['detectTestImpact.{OUTPUTS[suite]}'], 'false')"
            ) in condition
            assert "succeeded()" in condition
        depends_on = jobs[job]["dependsOn"]
        if isinstance(depends_on, str):
            depends_on = [depends_on]
        assert "BuildAndCacheSbt" in depends_on
    # The certificate job exists only to serve the Fabric family, so it shares its gate.
    certificate_condition = jobs["FabricTestCertificate"]["condition"]
    assert (
        "ne(dependencies.BuildAndCacheSbt.outputs"
        f"['detectTestImpact.{OUTPUTS['fabric']}'], 'false')"
    ) in certificate_condition
    for job in (
        set(jobs)
        - set(job_suites)
        - {
            "FabricTestCertificate",
            "BuildAndCacheSbt",
        }
    ):
        consumer = dict(jobs[job])
        if job == "PythonTests":
            variables = dict(consumer["variables"])
            assert variables.pop(CU_OUTPUT) == (
                "$[ dependencies.BuildAndCacheSbt.outputs"
                f"['detectTestImpact.{CU_OUTPUT}'] ]"
            )
            consumer["variables"] = variables
        assert "detectTestImpact" not in yaml.safe_dump(consumer)
    prewarm = jobs["BuildAndCacheSbt"]["steps"]
    assert prewarm[0]["fetchDepth"] >= 2
    assert prewarm[1]["name"] == "detectTestImpact"
    assert prewarm[1]["env"] == {"SYNAPSEML_FULL_TESTS": "${{ parameters.fullTests }}"}
    helpers = jobs["CIHelpers"]
    assert "dependsOn" not in helpers
    assert helpers.get("condition", "succeeded()") == "succeeded()"
    assert helpers["steps"][0]["retryCountOnTaskFailure"] == 2
    assert "python3 -m pytest tools/ci/tests/ -q" in helpers["steps"][1]["bash"]
    assert pipeline["schedules"] == [
        {
            "cron": "0 0 * * *",
            "displayName": "Daily midnight build",
            "always": True,
            "branches": {"include": ["master"]},
        }
    ]
    parameters = {parameter["name"]: parameter for parameter in pipeline["parameters"]}
    assert parameters["fullTests"]["default"] is False
    for name in (
        "testUnit",
        "testPython",
        "testR",
        "testDatabricksE2E",
        "testFabricE2E",
        "testWebsiteSamples",
    ):
        assert parameters[name]["default"] is True


def test_selection_preserves_all_expected_coverage_uploads():
    pipeline = yaml.safe_load((ROOT / "pipeline.yaml").read_text())
    codecov = yaml.safe_load((ROOT / "codecov.yaml").read_text())
    coverage_jobs = []
    for job in pipeline["jobs"]:
        if any(
            step.get("template") == "templates/codecov.yml"
            or any(
                isinstance(value, list)
                and any(
                    item.get("template") == "templates/codecov.yml" for item in value
                )
                for value in step.values()
            )
            for step in job.get("steps", [])
        ):
            coverage_jobs.append(job)
    assert {job["job"] for job in coverage_jobs} == {
        "UnitTests",
        "PythonTests",
        "RTests",
        "WebsiteSamplesTests",
    }
    uploads = sum(
        len(job.get("strategy", {}).get("matrix", {"single": {}}))
        for job in coverage_jobs
    )
    assert uploads == codecov["codecov"]["notify"]["after_n_builds"]
    assert uploads == codecov["comment"]["after_n_builds"]
    for job in coverage_jobs:
        assert "detectTestImpact" not in job["condition"]
        assert CU_OUTPUT not in job["condition"]
