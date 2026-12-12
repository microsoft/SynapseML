"""Offline checks for the live CU CI entry point."""

import ast
import errno
import os
from pathlib import Path
import re
import subprocess
import sys
from unittest.mock import Mock

import pytest

from tools.ci import run_content_understanding_e2e as runner

PASSING_REPORT = (
    f"<testsuites><testsuite><testcase name='{runner.PREVIEW_TEST_NAME}'/>"
    "</testsuite></testsuites>"
)
SKIPPED_REPORT = PASSING_REPORT.replace("/>", "><skipped/></testcase>")


@pytest.fixture
def live_report(monkeypatch, tmp_path):
    monkeypatch.setenv(
        "CONTENT_UNDERSTANDING_ENDPOINT", "https://example.services.ai.azure.com"
    )
    monkeypatch.setenv("CONTENT_UNDERSTANDING_API_KEY", "synthetic-test-secret")
    monkeypatch.setattr(runner, "ROOT", tmp_path)
    report = tmp_path / "target" / "python-test-content-understanding-live.xml"
    report.parent.mkdir()
    return report


@pytest.mark.parametrize(
    "variable,value",
    [
        ("CONTENT_UNDERSTANDING_ENDPOINT", ""),
        ("CONTENT_UNDERSTANDING_API_KEY", ""),
        ("CONTENT_UNDERSTANDING_API_KEY", "$(openai-api-key-3)"),
    ],
)
def test_missing_configuration_fails_before_starting_tests(
    monkeypatch, capsys, variable, value
):
    monkeypatch.setenv(
        "CONTENT_UNDERSTANDING_ENDPOINT", "https://example.services.ai.azure.com"
    )
    monkeypatch.setenv("CONTENT_UNDERSTANDING_API_KEY", "synthetic-test-secret")
    monkeypatch.setenv(variable, value)
    run = Mock()
    monkeypatch.setattr(runner.subprocess, "run", run)

    assert runner.main() != 0
    run.assert_not_called()
    output = capsys.readouterr()
    assert variable in output.err
    assert "synthetic-test-secret" not in output.err


@pytest.mark.parametrize("exit_code", [0, 1, 5])
@pytest.mark.parametrize("preview", [None, "", "0", "1"])
def test_runs_generated_suite_once_and_propagates_result(
    monkeypatch, live_report, exit_code, preview, capsys
):
    inherited_options = "--setup-only inherited-addopt-sentinel"
    monkeypatch.setenv("PYTEST_ADDOPTS", inherited_options)
    if preview is None:
        monkeypatch.delenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", raising=False)
    else:
        monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", preview)
    preview_values = []

    def run_tests(*args, **kwargs):
        environment = kwargs.get("env")
        if environment is None:
            environment = os.environ
        preview_values.append(environment.get("CONTENT_UNDERSTANDING_TEST_PREVIEW"))
        report = Path(
            next(a.split("=", 1)[1] for a in args[0] if a.startswith("--junitxml="))
        )
        if exit_code != 5:
            report.write_text(
                PASSING_REPORT if preview == "1" and exit_code == 0 else SKIPPED_REPORT,
                encoding="utf-8",
            )
        return subprocess.CompletedProcess([], exit_code)

    run = Mock(side_effect=run_tests)
    monkeypatch.setattr(runner.subprocess, "run", run)

    assert runner.main() == exit_code
    run.assert_called_once()
    args, kwargs = run.call_args
    assert args[0][:3] == [sys.executable, "-m", "pytest"]
    assert args[0][3] == ("synapsemltest/services/test_ContentUnderstandingE2E.py")
    report = Path(
        next(arg.split("=", 1)[1] for arg in args[0] if arg.startswith("--junitxml="))
    )
    if exit_code == 5:
        assert not live_report.exists()
    else:
        assert live_report.read_text(encoding="utf-8") == (
            PASSING_REPORT if preview == "1" and exit_code == 0 else SKIPPED_REPORT
        )
    error = capsys.readouterr().err
    assert "##vso[task.logissue" not in error
    assert "inherited-addopt-sentinel" not in error
    if preview == "1":
        assert report != live_report
        assert not report.match("**/python-test-*.xml")
        assert kwargs["env"]["PYTEST_ADDOPTS"] == ""
        assert "--override-ini=addopts=" in args[0]
        assert "ignoring inherited PYTEST_ADDOPTS and ini addopts" in error
        if exit_code == 0:
            assert f"verification passed: {runner.PREVIEW_TEST_NAME}" in error
            assert str(live_report.relative_to(runner.ROOT)) in error
        else:
            assert "verification passed" not in error
            if exit_code == 1:
                assert str(live_report.relative_to(runner.ROOT)) in error
            elif exit_code == 5:
                assert str(live_report.relative_to(runner.ROOT)) not in error
    else:
        assert report == live_report
        assert kwargs["env"] is None
        assert os.environ["PYTEST_ADDOPTS"] == inherited_options
        assert "--override-ini=addopts=" not in args[0]
        assert error == ""
    if exit_code == 5:
        assert not list(live_report.parent.iterdir())
    assert kwargs["cwd"] == runner.ROOT / runner.GENERATED_TESTS
    assert "timeout" not in kwargs
    assert preview_values == [preview]
    assert "synthetic-test-secret" not in repr(args)


@pytest.mark.parametrize(
    "payload,reason",
    [
        (None, runner.NO_REPORT),
        ("<testsuite/>", "testcase not found"),
        (
            "<testsuite><testcase name='test_other_ga_case'/></testsuite>",
            "testcase not found",
        ),
        ("<testsuite><testcase/></testsuite>", "testcase not found"),
        ("not XML", "ParseError"),
        (
            "<?xml version='1.0' encoding='unknown-report-codec'?><testsuite/>",
            "LookupError",
        ),
        (f"<log><testcase name='{runner.PREVIEW_TEST_NAME}'/></log>", "not a JUnit"),
        (
            f"<testsuites><testcase name='{runner.PREVIEW_TEST_NAME}'/></testsuites>",
            "testcase not found",
        ),
        (
            PASSING_REPORT.replace(
                "</testsuite>",
                f"<testcase name='{runner.PREVIEW_TEST_NAME}'><error/>"
                "</testcase></testsuite>",
            ),
            "testcase reported error",
        ),
        (
            f"<testsuite><testcase name='{runner.PREVIEW_TEST_NAME}'>"
            "<skipped/></testcase></testsuite>",
            "testcase reported skipped",
        ),
    ]
    + [
        (
            f"<testsuites><testsuite><testcase name='{runner.PREVIEW_TEST_NAME}'>"
            f"<{status}/></testcase></testsuite></testsuites>",
            f"testcase reported {status}",
        )
        for status in ("skipped", "failure", "error")
    ],
)
def test_opted_in_preview_requires_a_fresh_passing_report(
    monkeypatch, live_report, capsys, payload, reason
):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")
    live_report.write_text(PASSING_REPORT, encoding="utf-8")

    def run_tests(*args, **kwargs):
        assert live_report.read_text(encoding="utf-8") == PASSING_REPORT
        report = Path(
            next(a.split("=", 1)[1] for a in args[0] if a.startswith("--junitxml="))
        )
        assert not report.exists()
        if payload is not None:
            report.write_text(payload, encoding="utf-8")
        return subprocess.CompletedProcess([], 0)

    run = Mock(side_effect=run_tests)
    monkeypatch.setattr(runner.subprocess, "run", run)
    assert runner.main() == 1
    run.assert_called_once()
    error = capsys.readouterr().err
    assert runner.PREVIEW_TEST_NAME in error
    assert reason in error
    assert "##vso[task.logissue type=error]" in error
    assert live_report.read_text(encoding="utf-8") == (
        PASSING_REPORT if payload is None else payload
    )
    if payload is None:
        assert "report location:" not in error
        assert live_report.name not in error
    else:
        assert live_report.name in error
    assert list(live_report.parent.iterdir()) == [live_report]


def test_preview_contract_matches_the_real_suite():
    root = Path(__file__).resolve().parents[3]
    source = (
        root
        / "cognitive/src/test/python/synapsemltest/services/test_ContentUnderstandingE2E.py"
    )
    module = ast.parse(source.read_text(encoding="utf-8"))
    suite = next(
        node
        for node in module.body
        if isinstance(node, ast.ClassDef) and node.name == "TestContentUnderstandingE2E"
    )
    preview_methods = {
        method.name
        for method in suite.body
        if isinstance(method, ast.FunctionDef)
        if any(
            isinstance(node, ast.Constant)
            and node.value == "CONTENT_UNDERSTANDING_TEST_PREVIEW"
            for node in ast.walk(method)
        )
    }
    assert preview_methods == {runner.PREVIEW_TEST_NAME}


def test_generated_tests_layout_matches_the_branch_build():
    root = Path(__file__).resolve().parents[3]
    scala = re.search(
        r'ThisBuild\s*/\s*scalaVersion\s*:=\s*"(\d+\.\d+)\.',
        (root / "build.sbt").read_text(encoding="utf-8"),
    )
    assert scala is not None
    assert runner.GENERATED_TESTS == (
        Path("cognitive")
        / "target"
        / f"scala-{scala[1]}"
        / "generated"
        / "test"
        / "python"
    )


@pytest.mark.parametrize("setup_option", ["--setup-only", "--setup-plan"])
@pytest.mark.parametrize("outcome", ["pass", "fail", "skip"])
def test_verified_preview_executes_the_body_despite_inherited_options(
    monkeypatch, live_report, setup_option, outcome, capsys
):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")
    monkeypatch.setenv("PYTEST_ADDOPTS", setup_option)
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(sys.path))
    tests = runner.ROOT / runner.GENERATED_TESTS
    suite = tests / "synapsemltest/services/test_ContentUnderstandingE2E.py"
    suite.parent.mkdir(parents=True)
    live_report.parent.rmdir()
    (tests / "pytest.ini").write_text(f"[pytest]\naddopts = {setup_option}\n")
    suite.write_text(
        "import unittest\nfrom pathlib import Path\n"
        "class TestPreview(unittest.TestCase):\n"
        f"    @unittest.skipIf({outcome == 'skip'}, 'synthetic preview skipped')\n"
        f"    def {runner.PREVIEW_TEST_NAME}(self):\n"
        "        Path(__file__).with_name('body-executed.txt').write_text('executed')\n"
        f"        self.assertTrue({outcome != 'fail'}, 'body executed')\n",
        encoding="utf-8",
    )
    assert runner.main() == (0 if outcome == "pass" else 1)
    assert suite.with_name("body-executed.txt").is_file() is (outcome != "skip")
    assert list(live_report.parent.iterdir()) == [live_report]
    error = capsys.readouterr().err
    if outcome == "skip":
        assert "testcase reported skipped" in error
    if outcome != "pass":
        assert "verification passed" not in error
    if outcome == "fail":
        assert "body executed" in live_report.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "extra_case", ["", "<testcase name='test_other'><skipped/></testcase>"]
)
def test_single_suite_junit_report_can_prove_preview_passed(
    monkeypatch, live_report, extra_case
):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")
    payload = PASSING_REPORT.removeprefix("<testsuites>").removesuffix("</testsuites>")
    payload = payload.replace("</testsuite>", extra_case + "</testsuite>")

    def run_tests(arguments, **kwargs):
        report = Path(
            next(a.split("=", 1)[1] for a in arguments if a.startswith("--junitxml="))
        )
        report.write_text(payload, encoding="utf-8")
        return subprocess.CompletedProcess([], 0)

    monkeypatch.setattr(runner.subprocess, "run", Mock(side_effect=run_tests))
    assert runner.main() == 0
    assert live_report.read_text(encoding="utf-8") == payload


def test_overlapping_run_cannot_supply_the_preview_result(monkeypatch, live_report):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")

    def run_tests(arguments, **kwargs):
        report = Path(
            next(a.split("=", 1)[1] for a in arguments if a.startswith("--junitxml="))
        )
        report.write_text(SKIPPED_REPORT, encoding="utf-8")
        live_report.write_text(PASSING_REPORT, encoding="utf-8")
        return subprocess.CompletedProcess([], 0)

    monkeypatch.setattr(runner.subprocess, "run", Mock(side_effect=run_tests))
    assert runner.main() == 1
    assert live_report.read_text(encoding="utf-8") == SKIPPED_REPORT


@pytest.mark.parametrize(
    "exit_code,payload",
    [
        (0, PASSING_REPORT),
        (3, PASSING_REPORT),
        (0, SKIPPED_REPORT),
        (3, SKIPPED_REPORT),
    ],
)
def test_failed_report_replacement_retains_evidence_and_pytest_failure(
    monkeypatch, live_report, exit_code, payload, capsys
):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")
    live_report.write_text(SKIPPED_REPORT, encoding="utf-8")
    private_reports = []

    def run_tests(arguments, **kwargs):
        private_report = Path(
            next(a.split("=", 1)[1] for a in arguments if a.startswith("--junitxml="))
        )
        private_report.write_text(payload, encoding="utf-8")
        private_reports.append(private_report)
        return subprocess.CompletedProcess([], exit_code)

    monkeypatch.setattr(runner.subprocess, "run", Mock(side_effect=run_tests))
    monkeypatch.setattr(Path, "replace", Mock(side_effect=PermissionError("locked")))
    assert runner.main() == (exit_code or 1)
    assert live_report.read_text(encoding="utf-8") == SKIPPED_REPORT
    assert private_reports[0].read_text(encoding="utf-8") == payload
    error = capsys.readouterr().err
    assert "report replacement failed (PermissionError)" in error
    assert "did not pass" not in error
    if payload == SKIPPED_REPORT and exit_code == 0:
        assert "preview check: testcase reported skipped" in error
    else:
        assert "preview check:" not in error
    assert str(private_reports[0].relative_to(runner.ROOT)) in error
    assert "staging cleanup failed" not in error
    assert "type=warning" not in error


def test_unreadable_report_is_reported_without_a_second_metadata_probe(
    monkeypatch, live_report, capsys
):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")
    original_stat = Path.stat

    def stat(path, *args, **kwargs):
        if path.name == "pending.xml":
            raise PermissionError("denied")
        return original_stat(path, *args, **kwargs)

    def run_tests(arguments, **kwargs):
        private_report = Path(
            next(a.split("=", 1)[1] for a in arguments if a.startswith("--junitxml="))
        )
        private_report.write_text(PASSING_REPORT, encoding="utf-8")
        return subprocess.CompletedProcess([], 0)

    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(runner.ET, "parse", Mock(side_effect=PermissionError("denied")))
    monkeypatch.setattr(runner.subprocess, "run", Mock(side_effect=run_tests))
    assert runner.main() == 1
    assert "report could not be read (PermissionError)" in capsys.readouterr().err
    assert live_report.read_text(encoding="utf-8") == PASSING_REPORT


@pytest.mark.parametrize("exit_code", [0, 5])
@pytest.mark.parametrize("cleanup_errno", [errno.EACCES, errno.ENOENT, errno.EEXIST])
def test_staging_cleanup_errors_preserve_pytest_result(
    monkeypatch, live_report, exit_code, cleanup_errno, capsys
):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")
    staging = []

    def run_tests(arguments, **kwargs):
        private_report = Path(
            next(a.split("=", 1)[1] for a in arguments if a.startswith("--junitxml="))
        )
        staging.append(private_report.parent)
        if exit_code == 0:
            private_report.write_text(PASSING_REPORT, encoding="utf-8")
        return subprocess.CompletedProcess([], exit_code)

    monkeypatch.setattr(runner.subprocess, "run", Mock(side_effect=run_tests))
    monkeypatch.setattr(
        Path,
        "rmdir",
        Mock(side_effect=OSError(cleanup_errno, "synthetic cleanup error")),
    )
    assert runner.main() == exit_code
    error = capsys.readouterr().err
    assert "##vso[task.logissue type=error]" not in error
    if cleanup_errno == errno.EACCES:
        assert "##vso[task.logissue type=warning]" in error
        assert "staging cleanup failed (PermissionError)" in error
        assert str(staging[0].relative_to(runner.ROOT)) in error
    else:
        assert "type=warning" not in error
        assert "staging cleanup failed" not in error


@pytest.mark.parametrize("payload", [PASSING_REPORT, SKIPPED_REPORT])
def test_report_disappearance_after_verification_is_a_publication_error(
    monkeypatch, live_report, payload, capsys
):
    monkeypatch.setenv("CONTENT_UNDERSTANDING_TEST_PREVIEW", "1")
    original_replace = Path.replace

    def run_tests(arguments, **kwargs):
        private_report = Path(
            next(a.split("=", 1)[1] for a in arguments if a.startswith("--junitxml="))
        )
        private_report.write_text(payload, encoding="utf-8")
        return subprocess.CompletedProcess([], 0)

    def lose_report(path, destination):
        path.unlink()
        return original_replace(path, destination)

    monkeypatch.setattr(runner.subprocess, "run", Mock(side_effect=run_tests))
    monkeypatch.setattr(Path, "replace", lose_report)
    assert runner.main() == 1
    error = capsys.readouterr().err
    assert "report replacement failed (FileNotFoundError)" in error
    assert "staging report no longer available" in error
    assert str(live_report.relative_to(runner.ROOT)) not in error
    assert "##vso[task.logissue type=error]" in error
    assert "did not pass" not in error
    if payload == SKIPPED_REPORT:
        assert "preview check: testcase reported skipped" in error
    assert not list(live_report.parent.iterdir())
