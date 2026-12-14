"""Run the generated CU live suite against CI's shared Foundry resource.

Preview opt-in additionally requires a fresh passing JUnit preview case.
"""

import errno
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
PREVIEW_TEST_NAME = "test_preview_docx_layout_preserves_metadata"
GENERATED_TESTS = (
    Path("cognitive") / "target" / "scala-2.13" / "generated" / "test" / "python"
)
REPORT_NAME = "python-test-content-understanding-live.xml"
NO_REPORT = "no JUnit report was produced"


def preview_failure(report: Path) -> str | None:
    try:
        root = ET.parse(report).getroot()
    except FileNotFoundError:
        return NO_REPORT
    except (OSError, ET.ParseError, LookupError, ValueError) as error:
        return f"report could not be read ({type(error).__name__})"
    if root.tag == "testsuite":
        suites = [root]
    elif root.tag == "testsuites":
        suites = root.findall("testsuite")
    else:
        return "report is not a JUnit suite"
    cases = [
        case
        for suite in suites
        for case in suite.findall("testcase")
        if case.get("name") == PREVIEW_TEST_NAME
    ]
    if not cases:
        return "testcase not found in a JUnit suite"
    for case in cases:
        for status in ("skipped", "failure", "error"):
            if case.find(status) is not None:
                return f"testcase reported {status}"
    return None


def run_tests(tests: Path, report: Path, preview_requested: bool) -> int:
    arguments = [
        sys.executable,
        "-m",
        "pytest",
        "synapsemltest/services/test_ContentUnderstandingE2E.py",
        f"--junitxml={report}",
        "--tb=short",
    ]
    environment = None
    if preview_requested:
        # Inherited setup-only/selection options cannot certify preview execution.
        print(
            "CU preview verification: ignoring inherited PYTEST_ADDOPTS and ini addopts.",
            file=sys.stderr,
        )
        environment = dict(os.environ, PYTEST_ADDOPTS="")
        arguments.append("--override-ini=addopts=")
    result = subprocess.run(arguments, cwd=tests, env=environment, check=False)
    return result.returncode


def log_issue(message: str, severity: str = "error") -> None:
    print(f"##vso[task.logissue type={severity}]{message}", file=sys.stderr)


def main() -> int:
    for name in (
        "CONTENT_UNDERSTANDING_ENDPOINT",
        "CONTENT_UNDERSTANDING_API_KEY",
    ):
        value = os.environ.get(name, "").strip()
        if not value or value.startswith("$("):
            print(f"{name} must be configured for CU live validation.", file=sys.stderr)
            return 2

    tests = ROOT / GENERATED_TESTS
    report = ROOT / "target" / REPORT_NAME
    preview_requested = os.environ.get("CONTENT_UNDERSTANDING_TEST_PREVIEW") == "1"
    if preview_requested:
        report.parent.mkdir(parents=True, exist_ok=True)
        work = Path(tempfile.mkdtemp(prefix="cu-live-", dir=report.parent))
        private_report = work / "pending.xml"
        try:
            result = run_tests(tests, private_report, preview_requested=True)
            reason = preview_failure(private_report) if result == 0 else None
            try:
                private_report.replace(report)
            except FileNotFoundError:
                if result == 0:
                    if reason == NO_REPORT:
                        log_issue(
                            f"CU preview {PREVIEW_TEST_NAME} did not pass: {reason}"
                        )
                    else:
                        log_issue(
                            "CU live report replacement failed (FileNotFoundError); "
                            "staging report no longer available at "
                            f"{private_report.relative_to(ROOT)}"
                            + (f"; preview check: {reason}" if reason else "")
                        )
                return result or 1
            except OSError as error:
                log_issue(
                    f"CU live report replacement failed ({type(error).__name__}); "
                    f"staging report retained at {private_report.relative_to(ROOT)}"
                    + (f"; preview check: {reason}" if reason else "")
                )
                return result or 1
            if reason:
                log_issue(
                    f"CU preview {PREVIEW_TEST_NAME} did not pass: {reason}; "
                    f"report location: {report.relative_to(ROOT)}"
                )
                return 1
            if result == 0:
                print(
                    f"CU preview verification passed: {PREVIEW_TEST_NAME}; "
                    f"report location: {report.relative_to(ROOT)}",
                    file=sys.stderr,
                )
            else:
                print(
                    f"CU live report location: {report.relative_to(ROOT)}",
                    file=sys.stderr,
                )
            return result
        finally:
            try:
                work.rmdir()
            except OSError as error:
                if error.errno not in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOENT):
                    log_issue(
                        f"CU live staging cleanup failed ({type(error).__name__}); "
                        f"directory: {work.relative_to(ROOT)}",
                        severity="warning",
                    )
    return run_tests(tests, report, preview_requested=False)


if __name__ == "__main__":
    raise SystemExit(main())
