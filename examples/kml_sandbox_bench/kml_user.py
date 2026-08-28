from locust.env import Environment

import logging
import math
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from config import BenchConfig
from constants import RESOURCE_LIMIT
from errors import BenchConfigError, KmlRequestError
from state import get_state

LOGGER = logging.getLogger(__name__)


class KmlSandboxMixin:
    """为具体 HttpUser 提供 KML 请求、校验、TTI 上报和清理能力。"""

    def __init__(self, environment: Environment) -> None:
        # 该类作为 mixin 放在 HttpUser 前面，super() 会继续完成 Locust HttpUser 初始化。
        super().__init__(environment)
        self.token = uuid.uuid4().hex
        self.sandbox_id = ""
        self.role = "unknown"
        # 每个用户生成独立内容，read_file 必须读回同一内容，避免只测到“接口返回 200”。
        seed = f"kml-locust-{self.token}\n".encode()
        repetitions = math.ceil(get_state().config.payload_bytes / len(seed))
        self.file_content = (seed * repetitions)[: get_state().config.payload_bytes]
        self.file_path = f"/tmp/kml-locust-{self.token}.bin"
        self.client.base_url = self.client.base_url.rstrip("/")

    @property
    def config(self) -> BenchConfig:
        return get_state().config

    def context(self) -> dict[str, object]:
        """Attach stable run/user identity and the current sandbox to every Locust request event."""

        state = get_state()
        return {
            "run_id": state.run_id,
            "user_id": self.token,
            "role": self.role,
            "sandbox_id": self.sandbox_id or None,
            "workload": state.config.workload,
        }

    def _next_event_context(self, event_kind: str, operation: str) -> dict[str, object]:
        return {
            "event_kind": event_kind,
            "event_id": uuid.uuid4().hex,
            "operation": operation,
        }

    @staticmethod
    def _request_payload_details(
        json_payload: dict[str, object] | None,
        data: dict[str, str] | None,
        files: dict[str, tuple[str, bytes, str]] | None,
    ) -> dict[str, object]:
        if json_payload is not None:
            return {"encoding": "json", "body": json_payload}

        details: dict[str, object] = {"encoding": "multipart", "form": data or {}}
        if files:
            details["files"] = {
                field: {
                    "filename": filename,
                    "size_bytes": len(content),
                    "content_type": content_type,
                }
                for field, (filename, content, content_type) in files.items()
            }
        return details

    def _complete_http_context(self, response: Any, decoded: Any) -> None:
        """Enrich the event just before Locust fires it, after response validation has updated sandbox state."""

        request_context = response.request_meta.get("context")
        if not isinstance(request_context, dict):
            return
        # create_sandbox only learns its ID from the response, so refresh the dynamic user fields here.
        request_context.update(self.context())
        if decoded is not None:
            request_context["response_json"] = decoded
            if isinstance(decoded, dict):
                request_context["kml_res_status"] = decoded.get("status")
        else:
            content = response.content or b""
            request_context["response_text"] = content.decode("utf-8", errors="replace")

    def _post_success(
        self,
        operation: str,
        metric_name: str,
        *,
        json_payload: dict[str, object] | None = None,
        data: dict[str, str] | None = None,
        files: dict[str, tuple[str, bytes, str]] | None = None,
        validate: Callable[[dict[str, Any]], None] | None = None,
    ) -> tuple[dict[str, Any], float]:
        error: KmlRequestError | None = None
        payload: dict[str, Any] | None = None
        decoded: Any = None
        request_context = self._next_event_context("http", operation)
        request_context["request_payload"] = self._request_payload_details(json_payload, data, files)
        # catch_response 允许把 HTTP 200 但业务 status=Fail、非法 JSON 等情况记为 Locust 失败。
        with self.client.post(
            f"/{operation}",
            name=metric_name,
            json=json_payload,
            data=data,
            files=files,
            headers={"Accept": "application/json"},
            timeout=self.config.request_timeout,
            catch_response=True,
            context=request_context,
        ) as response:
            try:
                if response.status_code == 0:
                    raise KmlRequestError(f"{operation}: transport error: {response.error}")
                try:
                    decoded = response.json()
                except (ValueError, UnicodeDecodeError) as exc:
                    preview = response.content[:400].decode("utf-8", errors="replace")
                    raise KmlRequestError(
                        f"{operation}: HTTP {response.status_code} returned invalid JSON: {preview!r}"
                    ) from exc
                if not isinstance(decoded, dict):
                    raise KmlRequestError(f"{operation}: expected JSON object, got {type(decoded).__name__}")
                if not 200 <= response.status_code < 300:
                    raise KmlRequestError(
                        f"{operation}: HTTP {response.status_code}, status={decoded.get('status')!r}, "
                        f"error={decoded.get('error_msg', decoded)!r}"
                    )
                if decoded.get("status") != "Success":
                    raise KmlRequestError(
                        f"{operation}: status={decoded.get('status', 'Fail')!r}, "
                        f"error={decoded.get('error_msg', decoded)!r}"
                    )
                if validate is not None:
                    validate(decoded)
                payload = decoded
            except KmlRequestError as exc:
                error = exc
                response.failure(exc)
            finally:
                self._complete_http_context(response, decoded)

        response_time_ms = float(response.request_meta["response_time"])
        if error is not None:
            error.response_time_ms = response_time_ms
            raise error
        assert payload is not None
        return payload, response_time_ms

    def _create_sandbox(self, metric_prefix: str) -> float:
        # 镜像和资源规格由一次运行的共享配置提供，保证同一轮所有沙箱完全一致。
        create_payload: dict[str, object] = {
            "user_agent": self.config.user_agent,
            "image_url": self.config.image,
            "resource_limit": RESOURCE_LIMIT,
            "ttl": self.config.ttl,
            "command": ["sleep", "999d"],
            "env": {},
        }
        if self.config.cluster:
            create_payload["cluster"] = self.config.cluster

        def validate_create(created: dict[str, Any]) -> None:
            sandbox_id = str(created.get("sandbox_id", "")).strip()
            if not sandbox_id:
                raise KmlRequestError("create_sandbox: successful response has no sandbox_id")
            self.sandbox_id = sandbox_id
            # 一拿到 ID 就登记，后续即使 ready_exec 失败也能在 on_stop 中尝试清理。
            get_state().lifecycle.created(self.token, self.role, sandbox_id)
            state = created.get("state")
            if state is not None and state != "Running":
                raise KmlRequestError(f"create_sandbox: expected state='Running', got {state!r}")

        _, response_time_ms = self._post_success(
            "create_sandbox",
            f"{metric_prefix}/create_sandbox",
            json_payload=create_payload,
            validate=validate_create,
        )
        return response_time_ms

    def _exec_checked(self, command: str, metric_name: str) -> dict[str, Any]:
        def validate_exec(result: dict[str, Any]) -> None:
            try:
                exit_code = int(result["exit_code"])
            except (KeyError, TypeError, ValueError) as exc:
                raise KmlRequestError("exec: successful response has no valid exit_code") from exc
            if exit_code != 0:
                raise KmlRequestError(
                    f"exec: command failed with exit_code={exit_code}, stderr={str(result.get('stderr', ''))[:400]!r}"
                )

        result, _ = self._post_success(
            "exec",
            metric_name,
            json_payload={"sandbox_id": self.sandbox_id, "command": command, "env": {}},
            validate=validate_exec,
        )
        return result

    def _read_file(self, metric_name: str, *, expected: str | None = None) -> str:
        def validate_read(result: dict[str, Any]) -> None:
            if "content" not in result:
                raise KmlRequestError("read_file: successful response has no content field")
            content = str(result["content"])
            if expected is not None and content != expected:
                raise KmlRequestError(
                    f"read_file: content mismatch, expected {len(expected)} chars, got {len(content)}"
                )

        result, _ = self._post_success(
            "read_file",
            metric_name,
            json_payload={"sandbox_id": self.sandbox_id, "path": self.file_path},
            validate=validate_read,
        )
        return str(result["content"])

    def _upload_file(self, metric_name: str) -> None:
        self._post_success(
            "upload",
            metric_name,
            data={"sandbox_id": self.sandbox_id, "target_path": self.file_path},
            files={"file": (Path(self.file_path).name, self.file_content, "application/octet-stream")},
        )

    def _close_sandbox(self, metric_name: str) -> None:
        if not self.sandbox_id:
            return
        sandbox_id = self.sandbox_id
        error: Exception | None = None
        try:
            self._post_success(
                "close_sandbox",
                metric_name,
                json_payload={"sandbox_id": sandbox_id},
            )
        except Exception as exc:
            error = exc
            raise
        else:
            self.sandbox_id = ""
        finally:
            get_state().lifecycle.close_result(self.token, error)

    def _close_best_effort(self, metric_name: str) -> None:
        if not self.sandbox_id:
            return
        try:
            self._close_sandbox(metric_name)
        except Exception as exc:
            LOGGER.error("Failed to close sandbox_id=%s role=%s: %s", self.sandbox_id, self.role, exc)

    def _report_tti(self, metric_name: str, elapsed_ms: float, error: BaseException | None) -> None:
        # TTI 跨越 create_sandbox 和首次 exec，不是单个 HTTP 请求，因此手动上报一条 Locust 指标。
        self.environment.events.request.fire(
            request_type="KML",
            name=metric_name,
            response_time=elapsed_ms,
            response_length=0,
            exception=error,
            start_time=time.time() - elapsed_ms / 1000,
            context={
                **self.context(),
                **self._next_event_context("derived_metric", "TTI"),
            },
        )

    def _setup_for_cohort(self, *, upload_initial_file: bool) -> None:
        # 存量用户先完成 create -> ready exec；活跃用户还要预置读写文件，之后才计为 setup 完成。
        state = get_state()
        cohort = state.cohort
        assert cohort is not None
        metric_prefix = self.config.cohort_metric_prefix
        setup_error: Exception | None = None
        tti_started = time.perf_counter()
        try:
            self._create_sandbox(metric_prefix)
            self._exec_checked("printf ready", f"{metric_prefix}/ready_exec")
        except Exception as exc:
            setup_error = exc
            tti_ms = (time.perf_counter() - tti_started) * 1000
            self._report_tti(f"{metric_prefix}/TTI", tti_ms, exc)
        else:
            ready_monotonic = time.perf_counter()
            self._report_tti(f"{metric_prefix}/TTI", (ready_monotonic - tti_started) * 1000, None)
            try:
                if upload_initial_file:
                    self._upload_file(f"{metric_prefix}/initial_upload")
            except Exception as exc:
                setup_error = exc

        # 最后一个完成 setup 的用户负责触发统一的 settle/release 时序。
        if cohort.record_setup(self.token, setup_error):
            state.cohort_completed()
        if setup_error is not None:
            return
        # 在统一放行前不进入 Locust task，避免不同用户的业务负载启动时间漂移。
        if not cohort.release.wait(timeout=self.config.startup_timeout):
            setup_error = BenchConfigError(
                f"{self.token}: timed out after {self.config.startup_timeout}s waiting for cohort release "
                "(--kml-startup-timeout)"
            )
            cohort.abort(str(setup_error))
            if state.wave is not None:
                state.wave.release_prerequisite(cohort.error)
            state.request_stop(str(setup_error), failed=True)
        elif cohort.error:
            setup_error = BenchConfigError(cohort.error)
        if setup_error is not None:
            return

    def on_stop(self) -> None:
        # 正常退出、提前失败和 --run-time 停止都会走这里，尽最大努力关闭仍持有的沙箱。
        metric_prefix = (
            self.config.wave_metric_prefix if self.role == "measured-create" else self.config.cohort_metric_prefix
        )
        self._close_best_effort(f"{metric_prefix}/cleanup_close")
