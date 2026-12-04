import io
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import Mock
from urllib.error import HTTPError

import pytest

from tools.ci import diagnose_content_understanding as diagnostic


@pytest.mark.parametrize("status", [400, 202, 302, 409, 500])
def test_notebook_request_and_redacted_response(tmp_path, capsys, status):
    key = 'synthetic-"key'
    requests = []
    deletions = []
    service_error = {
        "code": "InvalidRequest",
        "message": f"Rejected {key}",
        "innererror": {"code": "InvalidParameter", "message": "Service explanation"},
    }

    class Handler(BaseHTTPRequestHandler):
        def do_DELETE(self):
            deletions.append(self.path)
            self.send_response(204)
            self.end_headers()

        def do_PUT(self):
            requests.append(
                (
                    self.path,
                    self.headers["Ocp-Apim-Subscription-Key"],
                    json.loads(self.rfile.read(int(self.headers["Content-Length"]))),
                )
            )
            self.send_response(status)
            self.send_header("apim-request-id", "synthetic-request-id")
            self.send_header(
                "Location", f"http://127.0.0.1:{self.server.server_port}/redirected"
            )
            self.send_header(
                "operation-location",
                f"http://127.0.0.1:{self.server.server_port}/not-for-diagnostic-evidence",
            )
            self.send_header("Retry-After", "0")
            self.end_headers()
            body = json.dumps(
                {"error": service_error} if status == 400 else {"status": "creating"}
            ).encode()
            self.wfile.write(body if status != 500 else b"not-json")

        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"status":"Succeeded"}')

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            result = diagnostic.diagnose(
                diagnostic.ROOT,
                tmp_path,
                f"http://127.0.0.1:{server.server_port}",
                key,
            )
        finally:
            server.shutdown()
            worker.join()
    text = (tmp_path / "evidence.json").read_text()
    report = json.loads(text)
    assert result == (0 if status == 202 else 1)
    assert report["httpStatus"] == status
    assert report["requestId"] == "synthetic-request-id"
    assert len(requests) == 1
    path, actual_key, definition = requests[0]
    assert path.endswith("?api-version=2025-11-01&allowReplace=false")
    assert path.startswith(
        "/contentunderstanding/analyzers/synapseml_purchase_order_ci_"
    )
    assert "-" not in path.split("?")[0].rsplit("/", 1)[1]
    assert actual_key == key
    if status in (202, 500):
        assert deletions == [path.replace("&allowReplace=false", "")]
        assert report["cleanup"]["status"] == "deleted"
    else:
        assert deletions == []
    assert definition == report["request"]["definition"]
    assert definition["baseAnalyzerId"] == "prebuilt-document"
    assert definition["models"] == {
        "completion": "gpt-6.1-sol",
        "embedding": "text-embedding-3-large",
    }
    assert set(definition["fieldSchema"]["fields"]) == {
        "Supplier",
        "TotalAmount",
        "RequestedDeliveryDate",
        "OrderSummary",
    }
    if status == 400:
        assert report["serviceError"] == {
            **service_error,
            "message": "Rejected [REDACTED]",
        }
    elif status == 500:
        assert report["responseWasJson"] is False
    for evidence in (text, capsys.readouterr().out):
        assert key not in evidence
        assert json.dumps(key)[1:-1] not in evidence
        assert "not-for-diagnostic-evidence" not in evidence


def test_model_inspection_only_reads_selected_resource_metadata(tmp_path, monkeypatch):
    requests = []
    models = {
        "completion": ["existing-completion"],
        "embedding": ["existing-embedding"],
    }

    def open_request(request, timeout):
        assert timeout == 60
        requests.append(request)
        body = (
            {"error": {"code": "DefaultsNotSet"}}
            if "/defaults?" in request.full_url
            else {"supportedModels": models, "otherData": "not-retained"}
        )
        response = io.BytesIO(json.dumps(body).encode())
        if "error" in body:
            raise HTTPError(request.full_url, 400, "Rejected", {}, response)
        response.code = 200
        return response

    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=open_request)
    )
    assert (
        diagnostic.inspect_models(
            diagnostic.ROOT, tmp_path, "https://example.invalid", "synthetic-key"
        )
        == 0
    )
    report = json.loads((tmp_path / "models.json").read_text())
    assert [request.get_method() for request in requests] == ["GET", "GET"]
    assert report["defaults"]["error"]["code"] == "DefaultsNotSet"
    assert report["baseAnalyzer"] == {"httpStatus": 200, "supportedModels": models}


@pytest.mark.parametrize("failure", ["connect", "read"])
def test_timed_out_create_is_not_retried_and_preserves_cleanup_evidence(
    tmp_path, monkeypatch, failure
):
    response = Mock()
    response.code = 202
    response.headers = {}
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    response.read.side_effect = TimeoutError("synthetic-key")
    open_request = Mock(
        side_effect=TimeoutError("synthetic-key") if failure == "connect" else None,
        return_value=response,
    )
    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=open_request)
    )
    cleanup = Mock(return_value={"status": "deleted"})
    monkeypatch.setattr(diagnostic, "cleanup_analyzer", cleanup)
    assert (
        diagnostic.diagnose(
            diagnostic.ROOT, tmp_path, "https://example.invalid", "synthetic-key"
        )
        == 1
    )
    open_request.assert_called_once()
    assert open_request.call_args.kwargs == {"timeout": 60}
    cleanup.assert_called_once()
    report = json.loads((tmp_path / "evidence.json").read_text())
    assert report["diagnosticError"] == "TimeoutError"
    assert report["requestAccepted"] is False
    assert report["cleanup"] == {"status": "deleted"}
    assert "synthetic-key" not in (tmp_path / "evidence.json").read_text()


def test_accepted_request_with_failed_cleanup_is_not_success(tmp_path, monkeypatch):
    response = io.BytesIO(b'{"status":"ready"}')
    response.code = 202
    response.headers = {}
    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=Mock(return_value=response))
    )
    monkeypatch.setattr(
        diagnostic,
        "cleanup_analyzer",
        Mock(return_value={"status": "failed", "httpStatus": 503}),
    )
    assert (
        diagnostic.diagnose(
            diagnostic.ROOT, tmp_path, "https://example.invalid", "synthetic-key"
        )
        == 1
    )
    report = json.loads((tmp_path / "evidence.json").read_text())
    assert report["requestAccepted"] is True
    assert report["provisioningSucceeded"] is True
    assert report["cleanup"]["httpStatus"] == 503


@pytest.mark.parametrize(
    "terminal,http_status",
    [
        ("Succeeded", 200),
        ("Failed", 200),
        ("Canceled", 200),
        ("unknown", 200),
        ("", 503),
    ],
)
def test_accepted_creation_waits_for_terminal_result_before_cleanup(
    tmp_path, monkeypatch, capsys, terminal, http_status
):
    requests = []
    responses = [
        (201, {"status": "creating"}),
        (200, {"status": "Running"}),
        (
            http_status,
            {
                "status": terminal,
                "error": None
                if terminal == "Succeeded"
                else {"code": "ResourceError", "message": "Missing synthetic-key"},
            },
        ),
    ]

    def open_request(request, timeout):
        assert timeout == 60
        requests.append(request)
        status, body = responses.pop(0)
        response = io.BytesIO(json.dumps(body).encode())
        response.code = status
        response.headers = {
            "operation-location": "https://example.invalid/operations/creation",
            "Retry-After": "2",
            "apim-request-id": "poll-request",
        }
        if status != 200 and request.get_method() == "GET":
            raise HTTPError(
                request.full_url, status, "Rejected", response.headers, response
            )
        return response

    def cleanup(*args):
        assert responses == []
        requests.append("cleanup")
        return {"status": "deleted"}

    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=open_request)
    )
    monkeypatch.setattr(diagnostic, "cleanup_analyzer", cleanup)
    sleep = Mock()
    monkeypatch.setattr(diagnostic, "sleep", sleep, raising=False)
    result = diagnostic.diagnose(
        diagnostic.ROOT, tmp_path, "https://example.invalid", "synthetic-key"
    )
    assert result == (0 if terminal == "Succeeded" else 1)
    assert [request.get_method() for request in requests[:-1]] == ["PUT", "GET", "GET"]
    assert requests[-1] == "cleanup"
    assert [call.args for call in sleep.call_args_list] == [(2,), (2,)]
    report = json.loads((tmp_path / "evidence.json").read_text())
    assert report["requestAccepted"] is True
    assert report["provisioningSucceeded"] == (terminal == "Succeeded")
    assert report["provisioning"]["status"] == terminal
    assert report["provisioning"]["httpStatus"] == http_status
    assert report["pollCount"] == 2
    assert report["httpStatus"] == 201
    if terminal != "Succeeded":
        assert report["serviceError"]["message"] == "Missing [REDACTED]"
    assert "synthetic-key" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "location",
    [
        None,
        "https://other.invalid/operation",
        "http://example.invalid/operation",
        "https://user:password@example.invalid/operation",
    ],
)
def test_unsafe_or_missing_operation_location_is_not_polled(
    tmp_path, monkeypatch, location
):
    response = io.BytesIO(b'{"status":"creating"}')
    response.code = 201
    response.headers = {"operation-location": location} if location else {}
    open_request = Mock(return_value=response)
    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=open_request)
    )
    cleanup = Mock(return_value={"status": "deleted"})
    monkeypatch.setattr(diagnostic, "cleanup_analyzer", cleanup)
    assert (
        diagnostic.diagnose(
            diagnostic.ROOT, tmp_path, "https://example.invalid", "synthetic-key"
        )
        == 1
    )
    open_request.assert_called_once()
    cleanup.assert_called_once()
    report = json.loads((tmp_path / "evidence.json").read_text())
    assert report["requestAccepted"] is True
    assert report["provisioningSucceeded"] is False
    assert report["diagnosticError"] == "ValueError"


def test_poll_timeout_preserves_acceptance_and_cleans_up_without_resubmission(
    tmp_path, monkeypatch
):
    response = io.BytesIO(b'{"status":"creating"}')
    response.code = 201
    response.headers = {
        "operation-location": "https://example.invalid/operations/creation",
        "Retry-After": "0",
    }
    open_request = Mock(side_effect=[response, TimeoutError("synthetic-key")])
    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=open_request)
    )
    cleanup = Mock(return_value={"status": "deleted"})
    monkeypatch.setattr(diagnostic, "cleanup_analyzer", cleanup)
    assert (
        diagnostic.diagnose(
            diagnostic.ROOT, tmp_path, "https://example.invalid", "synthetic-key"
        )
        == 1
    )
    assert [call.args[0].get_method() for call in open_request.call_args_list] == [
        "PUT",
        "GET",
    ]
    cleanup.assert_called_once()
    report = json.loads((tmp_path / "evidence.json").read_text())
    assert report["requestAccepted"] is True
    assert report["provisioningSucceeded"] is False
    assert report["diagnosticError"] == "TimeoutError"
    assert "synthetic-key" not in (tmp_path / "evidence.json").read_text()


@pytest.mark.parametrize("retry_after,expected_polls", [("1000", 0), ("4", 2)])
def test_provisioning_deadline_preserves_evidence_and_cleans_up(
    tmp_path, monkeypatch, retry_after, expected_polls
):
    clock = [0.0]
    requests = []

    def open_request(request, timeout):
        requests.append((request.get_method(), timeout))
        assert len(requests) <= 3, "Provisioning failed to stop at its deadline"
        response = io.BytesIO(
            b'{"status":"creating"}'
            if request.get_method() == "PUT"
            else b'{"status":"Running"}'
        )
        response.code = 201 if request.get_method() == "PUT" else 200
        response.headers = {
            "operation-location": "https://example.invalid/operations/creation",
            "Retry-After": retry_after,
        }
        return response

    def advance_clock(seconds):
        clock[0] += seconds

    monkeypatch.setattr(diagnostic, "PROVISIONING_TIMEOUT_SECONDS", 10, raising=False)
    monkeypatch.setattr(diagnostic, "monotonic", lambda: clock[0], raising=False)
    monkeypatch.setattr(diagnostic, "sleep", advance_clock)
    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=open_request)
    )
    cleanup = Mock(return_value={"status": "deleted"})
    monkeypatch.setattr(diagnostic, "cleanup_analyzer", cleanup)

    assert (
        diagnostic.diagnose(
            diagnostic.ROOT, tmp_path, "https://example.invalid", "synthetic-key"
        )
        == 1
    )
    report = json.loads((tmp_path / "evidence.json").read_text())
    assert report["requestAccepted"] is True
    assert report["provisioningSucceeded"] is False
    assert report["provisioningTimedOut"] is True
    assert report["pollCount"] == expected_polls
    assert [method for method, _ in requests] == ["PUT"] + ["GET"] * expected_polls
    assert [timeout for _, timeout in requests[1:]] == (
        [] if expected_polls == 0 else [6, 2]
    )
    cleanup.assert_called_once()
    assert report["cleanup"]["status"] == "deleted"


def test_provisioning_does_not_accept_a_response_after_the_deadline(monkeypatch):
    clock = [0.0]
    response = io.BytesIO(b'{"status":"Succeeded"}')
    response.code = 200
    response.headers = {}

    def open_request(request, timeout):
        assert timeout == 6
        clock[0] = 11
        return response

    monkeypatch.setattr(diagnostic, "PROVISIONING_TIMEOUT_SECONDS", 10)
    monkeypatch.setattr(diagnostic, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        diagnostic, "sleep", lambda seconds: clock.__setitem__(0, seconds)
    )
    monkeypatch.setattr(
        diagnostic, "build_opener", lambda *args: Mock(open=open_request)
    )
    report = {}
    assert not diagnostic.poll_provisioning(
        "https://example.invalid/operations/creation", "synthetic-key", "4", report
    )
    assert report["provisioningTimedOut"] is True


def test_removed_defaults_configuration_option_is_rejected(
    monkeypatch, tmp_path, capsys
):
    diagnose = Mock()
    inspect = Mock()
    network = Mock(side_effect=AssertionError("Unexpected diagnostic network access"))
    monkeypatch.setattr(diagnostic, "diagnose", diagnose)
    monkeypatch.setattr(diagnostic, "inspect_models", inspect)
    monkeypatch.setattr(diagnostic, "build_opener", network)
    monkeypatch.setattr(diagnostic, "ROOT", tmp_path)
    monkeypatch.delenv("CONTENT_UNDERSTANDING_ENDPOINT", raising=False)
    monkeypatch.delenv("CONTENT_UNDERSTANDING_API_KEY", raising=False)
    with pytest.raises(SystemExit) as error:
        diagnostic.main(["--configure-defaults"])
    assert error.value.code == 2
    assert "unrecognized arguments: --configure-defaults" in capsys.readouterr().err
    diagnose.assert_not_called()
    inspect.assert_not_called()
    network.assert_not_called()


@pytest.mark.parametrize("arguments", [None, [], ["--inspect-models"]])
def test_cli_dispatches_only_the_selected_diagnostic(monkeypatch, tmp_path, arguments):
    diagnose = Mock(return_value=7)
    inspect = Mock(return_value=8)
    monkeypatch.setattr(diagnostic, "diagnose", diagnose)
    monkeypatch.setattr(diagnostic, "inspect_models", inspect)
    monkeypatch.setattr(diagnostic, "ROOT", tmp_path)
    monkeypatch.setenv("CONTENT_UNDERSTANDING_ENDPOINT", "https://example.invalid")
    monkeypatch.setenv("CONTENT_UNDERSTANDING_API_KEY", "synthetic-key")
    monkeypatch.setattr(sys, "argv", ["diagnose_content_understanding.py"])
    selected, unused = (inspect, diagnose) if arguments else (diagnose, inspect)
    assert diagnostic.main(arguments) == selected.return_value
    selected.assert_called_once_with(
        tmp_path,
        tmp_path / "target" / "cu-analyzer-diagnostic",
        "https://example.invalid",
        "synthetic-key",
    )
    unused.assert_not_called()


def test_help_explains_mutation_without_dispatch(monkeypatch, capsys):
    diagnose = Mock()
    inspect = Mock()
    monkeypatch.setattr(diagnostic, "diagnose", diagnose)
    monkeypatch.setattr(diagnostic, "inspect_models", inspect)
    with pytest.raises(SystemExit) as result:
        diagnostic.main(["--help"])
    assert result.value.code == 0
    output = " ".join(capsys.readouterr().out.split())
    assert "temporary analyzer" in output
    assert "create/delete permission" in output
    assert "GET requests only" in output
    diagnose.assert_not_called()
    inspect.assert_not_called()
