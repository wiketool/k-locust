import locust.stats
from locust import HttpUser, between, constant, events, task
from locust.env import Environment
from locust.exception import StopTest, StopUser

import json
import logging
import time
from pathlib import Path
from typing import Any

from config import BenchConfig, add_arguments
from greenlet import GreenletExit
from kml_user import KmlSandboxMixin
from request_logger import KmlRequestCsvLogger
from state import create_state, get_state
from trackers import WaveUserResult

LOGGER = logging.getLogger(__name__)


def _bucket_response_time_to_millisecond(response_time: int | float) -> int:
    return round(response_time)


locust.stats.bucket_response_time = _bucket_response_time_to_millisecond


def _exception_text(error: BaseException) -> str:
    return str(error) or type(error).__name__


# Locust 解析命令行时触发该事件，把 KML 专用参数并入原生 locust CLI。
@events.init_command_line_parser.add_listener
def add_kml_arguments(parser) -> None:
    add_arguments(parser)


class CreateSandboxUser(KmlSandboxMixin, HttpUser):
    """参加同步创建波次，并在全体用户产生结果后关闭沙箱。"""

    # 具体数量在 events.init 中根据 workload 写入，由 Locust 按 fixed_count 精确分配。
    fixed_count = 0
    wait_time = constant(0)

    def on_start(self) -> None:
        self.role = "measured-create"

    @task
    def create_ready_close_once(self) -> None:
        state = get_state()
        wave = state.wave
        assert wave is not None
        metric_prefix = self.config.wave_metric_prefix
        release_monotonic: float | None = None
        send_monotonic: float | None = None
        ready_monotonic: float | None = None
        outcome_monotonic: float | None = None
        create_latency_ms: float | None = None
        tti_ms: float | None = None
        error: BaseException | None = None
        control_error: BaseException | None = None

        try:
            # 第一层门闩：需要存量的 workload 先等存量沙箱准备好，其余 workload 在 test_start 时放行。
            wave.wait_for_prerequisite()
            # 第二层屏障：本轮所有创建用户到齐后，同时开始发送 create_sandbox。
            release_monotonic = wave.arrive_and_wait()
            send_monotonic = time.perf_counter()
            wave.mark_send(send_monotonic)
            create_latency_ms = self._create_sandbox(metric_prefix)
            # 创建接口返回不代表沙箱已经可用，首次 exec 成功才是本压测定义的 ready。
            self._exec_checked("printf ready", f"{metric_prefix}/ready_exec")
            ready_monotonic = time.perf_counter()
            outcome_monotonic = ready_monotonic
            tti_ms = (ready_monotonic - send_monotonic) * 1000
            self._report_tti(f"{metric_prefix}/TTI", tti_ms, None)
        except (GreenletExit, StopTest, StopUser) as exc:
            error = exc
            control_error = exc
            outcome_monotonic = time.perf_counter()
            wave.abort(_exception_text(exc))
            if send_monotonic is not None:
                tti_ms = (outcome_monotonic - send_monotonic) * 1000
                self._report_tti(f"{metric_prefix}/TTI", tti_ms, exc)
        except Exception as exc:
            error = exc
            outcome_monotonic = time.perf_counter()
            if send_monotonic is not None:
                if create_latency_ms is None:
                    response_time_ms = getattr(exc, "response_time_ms", None)
                    if isinstance(response_time_ms, int | float):
                        create_latency_ms = float(response_time_ms)
                tti_ms = (outcome_monotonic - send_monotonic) * 1000
                self._report_tti(f"{metric_prefix}/TTI", tti_ms, exc)
            else:
                wave.abort(_exception_text(exc))
        except BaseException as exc:
            # KeyboardInterrupt/SystemExit 等控制异常同样不能被记成 ready；完成本用户清理后继续抛出。
            error = exc
            control_error = exc
            outcome_monotonic = time.perf_counter()
            wave.abort(_exception_text(exc))
            if send_monotonic is not None:
                tti_ms = (outcome_monotonic - send_monotonic) * 1000
                self._report_tti(f"{metric_prefix}/TTI", tti_ms, exc)
        finally:
            # 即使请求失败也必须记录结果，否则其他绿线程会永远等不到 all_outcomes。
            ready_offset_ms = None
            send_offset_ms = None
            if outcome_monotonic is None:
                outcome_monotonic = time.perf_counter()
            if release_monotonic is not None and send_monotonic is not None:
                send_offset_ms = (send_monotonic - release_monotonic) * 1000
                if ready_monotonic is not None:
                    ready_offset_ms = (ready_monotonic - release_monotonic) * 1000
            wave.record(
                WaveUserResult(
                    token=self.token,
                    success=ready_monotonic is not None and error is None,
                    send_offset_ms=send_offset_ms,
                    create_latency_ms=create_latency_ms,
                    tti_ms=tti_ms,
                    ready_offset_ms=ready_offset_ms,
                    error=_exception_text(error) if error is not None else None,
                ),
                outcome_monotonic=outcome_monotonic,
            )
            # 全体用户产生结果前不关闭成功创建的沙箱，确保目标峰值存量真实存在过。
            if control_error is None:
                wave.wait_for_all_outcomes()
            self._close_best_effort(f"{metric_prefix}/close_sandbox")
            state.wave_user_cleaned()
        if control_error is not None:
            raise control_error
        raise StopUser()


class IdleSandboxUser(KmlSandboxMixin, HttpUser):
    """建立存量沙箱，并依靠 Locust 的 wait_time 保持空闲。"""

    fixed_count = 0
    # task 本身不发业务请求，返回后由 Locust 长时间休眠；停止测试时仍会执行 on_stop 清理。
    wait_time = constant(3600)

    def on_start(self) -> None:
        self.role = "idle-occupancy"
        self._setup_for_cohort(upload_initial_file=False)

    @task
    def keep_sandbox_open(self) -> None:
        cohort = get_state().cohort
        assert cohort is not None
        if cohort.error or not self.sandbox_id:
            raise StopUser()


class ActiveSandboxUser(KmlSandboxMixin, HttpUser):
    """在已创建的沙箱上循环执行 exec、read_file 和 upload。"""

    fixed_count = 0
    wait_time = between(1, 3)

    def on_start(self) -> None:
        self.role = "active"
        self._setup_for_cohort(upload_initial_file=True)

    def _run_active_operation(self, operation: str, window: str) -> None:
        metric_name = f"active/{window}/{operation}"
        try:
            if operation == "exec":
                self._exec_checked("true", metric_name)
            elif operation == "read_file":
                self._read_file(metric_name, expected=self.file_content.decode("utf-8"))
            elif operation == "upload":
                self._upload_file(metric_name)
            else:
                raise AssertionError(f"unknown active operation: {operation}")
        except Exception as exc:
            LOGGER.debug("Active operation failed role=%s operation=%s: %s", self.role, operation, exc)

    @task
    def active_cycle(self) -> None:
        state = get_state()
        cohort = state.cohort
        assert cohort is not None
        if cohort.error or not self.sandbox_id:
            raise StopUser()
        # 每个操作开始时根据创建风暴状态打窗口标签，便于比较风暴前、中、后的延迟。
        for operation in ("exec", "read_file", "upload"):
            self._run_active_operation(operation, state.active_window())


@events.init.add_listener
def initialize_benchmark(environment: Environment, **_kwargs: Any) -> None:
    config = BenchConfig.from_environment(environment)
    # fixed_count 是 Locust 原生的精确角色配比机制；三类数量之和必须等于 --users。
    CreateSandboxUser.fixed_count = config.wave_count
    IdleSandboxUser.fixed_count = config.idle_count
    ActiveSandboxUser.fixed_count = config.active_user_count
    ActiveSandboxUser.wait_time = between(config.think_time_min, config.think_time_max)
    create_state(environment, config)

    request_log = Path(config.request_log).expanduser()
    request_log.parent.mkdir(parents=True, exist_ok=True)
    KmlRequestCsvLogger(str(request_log)).register(environment)
    LOGGER.info(
        "Configured same-image KML benchmark workload=%s image=%s users=%s (wave=%s idle=%s active=%s) request_log=%s",
        config.workload,
        config.image,
        config.total_users,
        config.wave_count,
        config.idle_count,
        config.active_user_count,
        request_log,
    )


@events.test_start.add_listener
def start_benchmark(environment: Environment, **_kwargs: Any) -> None:
    state = get_state()
    if state.environment is not environment:
        raise RuntimeError("KML benchmark environment changed after initialization")
    # 等 Locust 正式进入测试态后再释放无需存量前置条件的创建波次。
    state.start()


@events.test_stop.add_listener
def write_result(environment: Environment, **_kwargs: Any) -> None:
    state = get_state()
    if state.environment is not environment:
        return
    # 用户未全部完成也要返回非零退出码，避免把提前停止误判为成功数据。
    if state.wave is not None and len(state.wave.results) != state.wave.expected:
        environment.process_exit_code = 1
    if state.cohort is not None and state.cohort.completed != state.cohort.expected:
        environment.process_exit_code = 1

    output = Path(state.config.result_json).expanduser()
    try:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(state.result(), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    except Exception:
        environment.process_exit_code = 1
        LOGGER.exception("Failed to write KML benchmark result JSON to %s", output)
    else:
        LOGGER.info("Wrote KML benchmark result JSON to %s", output)
