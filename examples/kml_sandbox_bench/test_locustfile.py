import csv
import json
import os
import socket
import subprocess
import sys
import threading
import time
from email import policy
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
LOCUSTFILE = Path(__file__).with_name("locustfile.py")
SAME_IMAGE = "registry.example/same-image:smoke"


class MockKmlState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.next_id = 1
        self.create_images: list[str] = []
        self.create_ttls: list[int] = []
        self.sandboxes: dict[str, dict[str, bytes]] = {}
        self.closed: list[str] = []
        self.create_delay = 0.1
        self.exec_delay = 0.0
        self.drop_create_connection = False

    def create(self, image: str, ttl: int) -> str:
        time.sleep(self.create_delay)
        with self.lock:
            sandbox_id = f"sandbox-{self.next_id}"
            self.next_id += 1
            self.create_images.append(image)
            self.create_ttls.append(ttl)
            self.sandboxes[sandbox_id] = {}
            return sandbox_id


def _handler_for(state: MockKmlState) -> type[BaseHTTPRequestHandler]:
    class MockKmlHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, _format: str, *_args: object) -> None:
            return

        def _body(self) -> bytes:
            return self.rfile.read(int(self.headers.get("Content-Length", "0")))

        def _json_body(self) -> dict[str, Any]:
            decoded = json.loads(self._body())
            assert isinstance(decoded, dict)
            return decoded

        def _reply(self, payload: dict[str, object], status: int = 200) -> None:
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _multipart(self) -> dict[str, bytes]:
            content_type = self.headers["Content-Type"]
            message = BytesParser(policy=policy.default).parsebytes(
                f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode() + self._body()
            )
            fields: dict[str, bytes] = {}
            for part in message.iter_parts():
                name = part.get_param("name", header="content-disposition")
                if name:
                    fields[name] = part.get_payload(decode=True)
            return fields

        def do_POST(self) -> None:
            if self.path == "/v2/create_sandbox":
                if state.drop_create_connection:
                    self.close_connection = True
                    try:
                        self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    self.connection.close()
                    return
                payload = self._json_body()
                assert payload["user_agent"] == "smoke-user"
                assert payload["resource_limit"]["cpu_limit"] == "4"
                sandbox_id = state.create(str(payload["image_url"]), int(payload["ttl"]))
                self._reply({"status": "Success", "sandbox_id": sandbox_id, "state": "Running"})
                return

            if self.path == "/v2/exec":
                payload = self._json_body()
                assert payload["sandbox_id"] in state.sandboxes
                time.sleep(state.exec_delay)
                self._reply({"status": "Success", "exit_code": 0, "stdout": "ready", "stderr": ""})
                return

            if self.path == "/v2/upload":
                fields = self._multipart()
                sandbox_id = fields["sandbox_id"].decode()
                target_path = fields["target_path"].decode()
                with state.lock:
                    state.sandboxes[sandbox_id][target_path] = fields["file"]
                self._reply({"status": "Success"})
                return

            if self.path == "/v2/read_file":
                payload = self._json_body()
                with state.lock:
                    content = state.sandboxes[str(payload["sandbox_id"])][str(payload["path"])]
                self._reply({"status": "Success", "content": content.decode()})
                return

            if self.path == "/v2/close_sandbox":
                payload = self._json_body()
                sandbox_id = str(payload["sandbox_id"])
                with state.lock:
                    state.closed.append(sandbox_id)
                self._reply({"status": "Success"})
                return

            self._reply({"status": "Fail", "error_msg": f"unknown path: {self.path}"}, status=404)

    return MockKmlHandler


@pytest.fixture
def mock_kml() -> tuple[str, MockKmlState]:
    state = MockKmlState()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler_for(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address
        yield f"http://{host}:{port}/v2", state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _run_locust(
    tmp_path: Path,
    base_url: str,
    workload_args: list[str],
    users: int,
    run_time: str,
    *,
    expected_returncode: int = 0,
) -> dict[str, Any]:
    result_path = tmp_path / f"{workload_args[1]}.json"
    request_log_path = tmp_path / f"{workload_args[1]}-requests.csv"
    wave_timeout_args = (
        []
        if workload_args[1] == "active-scaling"
        else ["--kml-wave-barrier-timeout", "5", "--kml-wave-completion-timeout", "5"]
    )
    command = [
        sys.executable,
        "-m",
        "locust",
        "-f",
        str(LOCUSTFILE),
        "--headless",
        "--host",
        base_url,
        "--kml-user-agent",
        "smoke-user",
        "--kml-image",
        SAME_IMAGE,
        "--kml-request-timeout",
        "2",
        "--kml-startup-timeout",
        "10",
        *wave_timeout_args,
        "--kml-result-json",
        str(result_path),
        "--kml-request-log",
        str(request_log_path),
        "--users",
        str(users),
        "--spawn-rate",
        str(users),
        "--run-time",
        run_time,
        "--stop-timeout",
        "2",
        "--only-summary",
        *workload_args,
    ]
    env = os.environ.copy()
    env["PYTHONPYCACHEPREFIX"] = str(tmp_path / "pycache")
    completed = subprocess.run(
        command,
        cwd=REPO_ROOT,
        env=env,
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert completed.returncode == expected_returncode, f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    return json.loads(result_path.read_text())


def _read_request_log(result: dict[str, Any]) -> list[dict[str, str]]:
    request_log = Path(result["config"]["request_log"])
    with request_log.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def test_request_logger_writes_from_native_thread(tmp_path: Path) -> None:
    log_path = tmp_path / "native-writer.csv"
    script = """
from locust.env import Environment

import csv
import json
import sys
import threading
import time

from gevent.monkey import get_original
from request_logger import KmlRequestCsvLogger

environment = Environment()
logger = KmlRequestCsvLogger(sys.argv[1])
write_threads = []
original_write = logger._write_record
original_sleep = get_original("time", "sleep")

def slow_write(writer, record):
    write_threads.append(threading.get_native_id())
    original_sleep(0.25)
    original_write(writer, record)

logger._write_record = slow_write
logger.register(environment)
main_thread = threading.get_native_id()
started = time.perf_counter()
environment.events.request.fire(
    request_type="KML",
    name="probe",
    response_time=1.0,
    response_length=0,
    context={"event_kind": "probe"},
)
enqueue_ms = (time.perf_counter() - started) * 1000
logger.close()
with open(sys.argv[1], newline="", encoding="utf-8") as file:
    row_count = len(list(csv.DictReader(file)))
print(json.dumps({"enqueue_ms": enqueue_ms, "main_thread": main_thread, "write_threads": write_threads, "rows": row_count}))
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(LOCUSTFILE.parent), env.get("PYTHONPATH")]))
    completed = subprocess.run(
        [sys.executable, "-c", script, str(log_path)],
        cwd=REPO_ROOT,
        env=env,
        text=True,
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert completed.returncode == 0, f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    probe = json.loads(completed.stdout)
    assert probe["enqueue_ms"] < 150
    assert probe["write_threads"]
    assert probe["main_thread"] not in probe["write_threads"]
    assert probe["rows"] == 1


def test_burst_create_barrier_tti_and_cleanup(tmp_path: Path, mock_kml: tuple[str, MockKmlState]) -> None:
    base_url, state = mock_kml
    result = _run_locust(
        tmp_path,
        base_url,
        ["--kml-workload", "burst-create", "--kml-new-create-count", "2"],
        users=2,
        run_time="5s",
    )

    assert state.create_images == [SAME_IMAGE, SAME_IMAGE]
    assert state.create_ttls == [65, 65]
    assert len(state.closed) == 2
    assert result["config"]["ttl"] == 65
    assert result["config"]["startup_timeout"] == 10
    assert result["config"]["wave_barrier_timeout"] == 5
    assert result["config"]["wave_completion_timeout"] == 5
    assert result["wave"]["success_count"] == 2
    assert result["wave"]["requested_wave_ready_milestones_ms"]["p100"] is not None
    assert result["lifecycle"]["unclosed"] == []

    http_rows = [row for row in _read_request_log(result) if row["event_kind"] == "http"]
    assert {row["operation"] for row in http_rows} == {"create_sandbox", "exec", "close_sandbox"}
    assert all(row["run_id"] == result["run_id"] for row in http_rows)
    assert all(row["request_type"] == "POST" for row in http_rows)
    assert all(row["status_code"] == "200" for row in http_rows)
    assert all(row["kml_res_status"] == "Success" for row in http_rows)

    rows_by_user: dict[str, list[dict[str, str]]] = {}
    for row in http_rows:
        rows_by_user.setdefault(row["user_id"], []).append(row)
    assert len(rows_by_user) == 2
    for user_rows in rows_by_user.values():
        assert len({row["sandbox_id"] for row in user_rows}) == 1
        assert user_rows[0]["sandbox_id"]
        create_row = next(row for row in user_rows if row["operation"] == "create_sandbox")
        assert create_row["url"].endswith("/v2/create_sandbox")
        context = json.loads(create_row["context"])
        assert context["request_payload"]["body"]["image_url"] == SAME_IMAGE
        assert context["response_json"]["sandbox_id"] == create_row["sandbox_id"]


def test_transport_error_is_preserved_in_wave_result(tmp_path: Path, mock_kml: tuple[str, MockKmlState]) -> None:
    base_url, state = mock_kml
    state.drop_create_connection = True

    result = _run_locust(
        tmp_path,
        base_url,
        ["--kml-workload", "burst-create", "--kml-new-create-count", "1"],
        users=1,
        run_time="5s",
        expected_returncode=1,
    )

    wave_result = result["wave"]["results"][0]
    assert wave_result["success"] is False
    assert wave_result["ready_offset_ms"] is None
    assert "transport error" in wave_result["error"]
    assert "NoneType" not in wave_result["error"]

    create_row = next(row for row in _read_request_log(result) if row["operation"] == "create_sandbox")
    assert "transport error" in create_row["exception"]


def test_forced_stop_does_not_mark_unfinished_exec_ready(tmp_path: Path, mock_kml: tuple[str, MockKmlState]) -> None:
    base_url, state = mock_kml
    # run-time 到期后，create 已成功但 exec 仍在等待；stop-timeout 会向该用户抛 GreenletExit。
    state.create_delay = 1.7
    state.exec_delay = 1.5

    result = _run_locust(
        tmp_path,
        base_url,
        ["--kml-workload", "burst-create", "--kml-new-create-count", "1"],
        users=1,
        run_time="1s",
        expected_returncode=1,
    )

    wave_result = result["wave"]["results"][0]
    assert wave_result["success"] is False
    assert wave_result["ready_offset_ms"] is None
    assert wave_result["error"] == "GreenletExit"
    assert result["wave"]["success_count"] == 0
    assert result["wave"]["failure_count"] == 1
    assert result["wave"]["requested_wave_ready_milestones_ms"]["p100"] is None
    assert state.closed == ["sandbox-1"]


def test_create_under_idle_occupancy_keeps_exact_cohort(tmp_path: Path, mock_kml: tuple[str, MockKmlState]) -> None:
    base_url, state = mock_kml
    result = _run_locust(
        tmp_path,
        base_url,
        [
            "--kml-workload",
            "create-under-occupancy",
            "--kml-occupancy-count",
            "1",
            "--kml-new-create-count",
            "1",
            "--kml-settle-time",
            "0",
        ],
        users=2,
        run_time="5s",
    )

    assert state.create_images == [SAME_IMAGE, SAME_IMAGE]
    assert len(state.closed) == 2
    assert result["cohort"]["success_count"] == 1
    assert result["wave"]["success_count"] == 1
    assert result["lifecycle"]["unclosed"] == []


def test_active_scaling_runs_steady_workload(tmp_path: Path, mock_kml: tuple[str, MockKmlState]) -> None:
    base_url, state = mock_kml
    result = _run_locust(
        tmp_path,
        base_url,
        [
            "--kml-workload",
            "active-scaling",
            "--kml-active-count",
            "1",
            "--kml-settle-time",
            "0",
            "--kml-think-time-min",
            "0.01",
            "--kml-think-time-max",
            "0.01",
        ],
        users=1,
        run_time="2s",
    )

    assert state.create_images == [SAME_IMAGE]
    assert len(state.closed) == 1
    assert result["cohort"]["success_count"] == 1
    assert result["config"]["wave_barrier_timeout"] is None
    assert result["config"]["wave_completion_timeout"] is None
    assert result["active"]["steady"]["exec"]["requests"] > 0
    assert result["active"]["steady"]["read_file"]["requests"] > 0
    assert result["active"]["steady"]["upload"]["requests"] > 0
    assert result["lifecycle"]["unclosed"] == []

    active_rows = [row for row in _read_request_log(result) if row["name"].startswith("active/steady/")]
    assert active_rows
    assert len({row["user_id"] for row in active_rows}) == 1
    assert len({row["sandbox_id"] for row in active_rows}) == 1
    assert active_rows[0]["sandbox_id"]


def test_mixed_workload_has_active_windows_and_exact_roles(tmp_path: Path, mock_kml: tuple[str, MockKmlState]) -> None:
    base_url, state = mock_kml
    result = _run_locust(
        tmp_path,
        base_url,
        [
            "--kml-workload",
            "mixed-interference",
            "--kml-active-count",
            "1",
            "--kml-new-create-count",
            "1",
            "--kml-settle-time",
            "0",
            "--kml-storm-delay",
            "0.3",
            "--kml-think-time-min",
            "0.01",
            "--kml-think-time-max",
            "0.01",
        ],
        users=2,
        run_time="2s",
    )

    assert state.create_images == [SAME_IMAGE, SAME_IMAGE]
    assert len(state.closed) == 2
    assert result["cohort"]["success_count"] == 1
    assert result["wave"]["success_count"] == 1
    assert result["active"]["baseline"]["exec"]["requests"] > 0
    assert result["active"]["during-storm"]["exec"]["requests"] > 0
    assert result["active"]["post-storm"]["exec"]["requests"] > 0
    assert result["lifecycle"]["unclosed"] == []
