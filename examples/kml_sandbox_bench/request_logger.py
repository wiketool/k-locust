from locust.env import Environment

import csv
import io
import json
import logging
import time
from _queue import SimpleQueue
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from gevent.threadpool import ThreadPool

if TYPE_CHECKING:
    from locust.stats import CSVWriter

LOGGER = logging.getLogger(__name__)

CSV_COLUMNS = (
    "timestamp",
    "request_type",
    "name",
    "response_time_ms",
    "response_length",
    "status_code",
    "exception",
    "url",
    "request_length",
    "request_content_type",
    "response_content_type",
    "event_kind",
    "run_id",
    "event_id",
    "user_id",
    "role",
    "sandbox_id",
    "workload",
    "operation",
    "kml_res_status",
    "context",
)

_STOP_WRITER = object()


@dataclass(frozen=True)
class RequestLogRecord:
    timestamp: float
    request_type: str
    name: str
    response_time: float
    response_length: int
    status_code: int
    exception: str
    url: str
    request_length: int | None
    request_content_type: str
    response_content_type: str
    context: dict[str, Any]


def _status_code(response: Any) -> int:
    try:
        return int(response.status_code)
    except (AttributeError, TypeError, ValueError):
        return 0


def _request_length(response: Any) -> int | None:
    try:
        request = response.request
        content_length = request.headers.get("Content-Length")
        if content_length is not None:
            return int(content_length)
        body = request.body
    except (AttributeError, TypeError, ValueError):
        return None

    if body is None:
        return 0
    if isinstance(body, str):
        return len(body.encode())
    if isinstance(body, bytes):
        return len(body)
    return None


def _csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, str | int | float | bool):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


class KmlRequestCsvLogger:
    """Queue request snapshots in Locust greenlets and write them from one native thread."""

    def __init__(self, filepath: str) -> None:
        self.filepath = filepath
        self._filehandle: io.TextIOWrapper | None = None
        self._writer: CSVWriter | None = None
        # gevent 会 monkey-patch queue.SimpleQueue；这里必须使用 _queue 的原生线程安全队列。
        self._queue: SimpleQueue[RequestLogRecord | object] = SimpleQueue()
        self._thread_pool: ThreadPool | None = None
        self._writer_job: Any = None
        self._environment: Environment | None = None
        self._accepting = False

    def register(self, environment: Environment) -> None:
        if self._writer_job is not None:
            raise RuntimeError("KML request logger is already registered")
        self._environment = environment
        self._open()
        assert self._writer is not None and self._filehandle is not None
        self._thread_pool = ThreadPool(1)
        try:
            self._writer_job = self._thread_pool.spawn(self._writer_loop, self._writer, self._filehandle)
        except BaseException:
            self._thread_pool.kill()
            self._thread_pool = None
            self._filehandle.close()
            self._filehandle = None
            self._writer = None
            raise
        self._accepting = True
        environment.events.request.add_listener(self._on_request)
        environment.events.quitting.add_listener(self._on_quitting)
        LOGGER.debug("Writing KML per-request log from a dedicated native thread to %s", self.filepath)

    def close(self) -> None:
        job = self._writer_job
        if job is None:
            return

        self._accepting = False
        if not job.ready():
            # FIFO sentinel：退出前先写完并 flush 所有已入队的请求。
            self._queue.put(_STOP_WRITER)

        writer_error: BaseException | None = None
        try:
            job.get()
        except BaseException as exc:
            writer_error = exc
        finally:
            if self._thread_pool is not None:
                self._thread_pool.kill()
            self._thread_pool = None
            self._writer_job = None
            self._filehandle = None
            self._writer = None

        if writer_error is not None:
            self._raise_writer_error(writer_error)

    def _open(self) -> None:
        self._filehandle = open(self.filepath, "w", newline="", encoding="utf-8")
        self._writer = csv.writer(self._filehandle)
        self._writer.writerow(CSV_COLUMNS)
        self._filehandle.flush()

    def _writer_loop(self, writer: "CSVWriter", filehandle: io.TextIOWrapper) -> None:
        try:
            while True:
                record = self._queue.get()
                if record is _STOP_WRITER:
                    return
                assert isinstance(record, RequestLogRecord)
                self._write_record(writer, record)
                # 写盘发生在原生线程；逐行 flush 继续保留异常退出时的诊断完整性。
                filehandle.flush()
        finally:
            filehandle.flush()
            filehandle.close()

    def _write_record(self, writer: "CSVWriter", record: RequestLogRecord) -> None:
        request_context = record.context
        writer.writerow(
            [
                round(record.timestamp, 6),
                record.request_type,
                record.name,
                round(record.response_time, 2),
                record.response_length,
                record.status_code,
                record.exception,
                record.url,
                _csv_value(record.request_length),
                record.request_content_type,
                record.response_content_type,
                _csv_value(request_context.get("event_kind")),
                _csv_value(request_context.get("run_id")),
                _csv_value(request_context.get("event_id")),
                _csv_value(request_context.get("user_id")),
                _csv_value(request_context.get("role")),
                _csv_value(request_context.get("sandbox_id")),
                _csv_value(request_context.get("workload")),
                _csv_value(request_context.get("operation")),
                _csv_value(request_context.get("kml_res_status")),
                _csv_value(request_context),
            ]
        )

    def _raise_writer_error(self, error: BaseException) -> None:
        if self._environment is not None:
            self._environment.process_exit_code = 1
        raise RuntimeError(f"KML request-log writer failed for {self.filepath}: {error}") from error

    def _on_request(
        self,
        *,
        request_type: str,
        name: str,
        response_time: float,
        response_length: int,
        exception: Any = None,
        response: Any = None,
        start_time: float | None = None,
        context: Any = None,
        **kwargs: Any,
    ) -> None:
        if not self._accepting:
            return

        if self._writer_job is not None and self._writer_job.ready():
            try:
                self._writer_job.get()
            except BaseException as exc:
                self._accepting = False
                self._raise_writer_error(exc)
            self._accepting = False
            self._raise_writer_error(RuntimeError("writer stopped unexpectedly"))

        request = getattr(response, "request", None)
        request_headers = getattr(request, "headers", {}) or {}
        response_headers = getattr(response, "headers", {}) or {}
        request_context = context if isinstance(context, Mapping) else {}
        timestamp = start_time if start_time is not None else time.time()

        self._queue.put(
            RequestLogRecord(
                timestamp=timestamp,
                request_type=request_type,
                name=name,
                response_time=response_time,
                response_length=response_length,
                status_code=_status_code(response),
                exception=str(exception) if exception is not None else "",
                url=str(kwargs.get("url", "")),
                request_length=_request_length(response),
                request_content_type=str(request_headers.get("Content-Type", "")),
                response_content_type=str(response_headers.get("Content-Type", "")),
                context=dict(request_context),
            )
        )

    def _on_quitting(self, **_kwargs: Any) -> None:
        self.close()
