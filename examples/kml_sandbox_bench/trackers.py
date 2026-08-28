import math
import time
from dataclasses import asdict, dataclass
from datetime import datetime

from errors import BenchConfigError
from gevent.event import Event
from gevent.lock import Semaphore


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


@dataclass
class WaveUserResult:
    token: str
    success: bool
    send_offset_ms: float | None
    create_latency_ms: float | None
    tti_ms: float | None
    ready_offset_ms: float | None
    error: str | None


class WaveTracker:
    """协调一次同步创建波次，并保存每个用户的创建与就绪结果。"""

    def __init__(
        self,
        expected: int,
        *,
        prerequisite_timeout: float,
        barrier_timeout: float,
        completion_timeout: float,
    ) -> None:
        self.expected = expected
        self.prerequisite_timeout = prerequisite_timeout
        self.barrier_timeout = barrier_timeout
        self.completion_timeout = completion_timeout
        self._lock = Semaphore()
        self.prerequisite = Event()  # 前置存量已准备好，可以进入创建屏障。
        self.barrier_release = Event()  # 所有创建用户已到齐，可以同时发送请求。
        self.all_outcomes = Event()  # 每个创建用户都已成功或失败。
        self.all_cleaned = Event()  # 每个创建用户都已执行关闭清理。
        self.prerequisite_error: str | None = None
        self.abort_error: str | None = None
        self.arrived = 0
        self.cleaned = 0
        self.release_monotonic: float | None = None
        self.release_wall_time: str | None = None
        self.outcomes_monotonic: float | None = None
        self.outcome_times: list[float] = []
        self.send_times: list[float] = []
        self.results: list[WaveUserResult] = []

    def release_prerequisite(self, error: str | None = None) -> None:
        with self._lock:
            if error and self.prerequisite_error is None:
                self.prerequisite_error = error
            self.prerequisite.set()

    def wait_for_prerequisite(self) -> None:
        if not self.prerequisite.wait(timeout=self.prerequisite_timeout):
            raise BenchConfigError(
                f"timed out after {self.prerequisite_timeout}s waiting for workload prerequisite "
                "(--kml-startup-timeout)"
            )
        if self.prerequisite_error:
            raise BenchConfigError(self.prerequisite_error)

    def abort(self, error: str) -> None:
        with self._lock:
            if self.abort_error is None:
                self.abort_error = error
            # 失败时也必须唤醒屏障内的其他用户，让它们退出而不是一直阻塞。
            self.barrier_release.set()

    def arrive_and_wait(self) -> float:
        with self._lock:
            self.arrived += 1
            if self.arrived == self.expected:
                # 最后一个用户到达的时刻就是波次统一的时间零点。
                self.release_monotonic = time.perf_counter()
                self.release_wall_time = now_iso()
                self.barrier_release.set()

        if not self.barrier_release.wait(timeout=self.barrier_timeout):
            self.abort(
                f"wave barrier timed out after {self.barrier_timeout}s: "
                f"arrived={self.arrived}, expected={self.expected}"
            )
        if self.abort_error:
            raise BenchConfigError(self.abort_error)
        if self.release_monotonic is None:
            raise BenchConfigError("wave barrier released without a release timestamp")
        return self.release_monotonic

    def mark_send(self, send_monotonic: float) -> None:
        with self._lock:
            self.send_times.append(send_monotonic)

    def record(self, result: WaveUserResult, *, outcome_monotonic: float) -> None:
        with self._lock:
            self.results.append(result)
            self.outcome_times.append(outcome_monotonic)
            if len(self.results) == self.expected:
                # outcomes_monotonic 同时也是 mixed-interference “风暴中”窗口的结束点。
                # 使用实际请求完成/失败时刻，而不是结果入表时刻，避免日志事件处理污染波次时长。
                self.outcomes_monotonic = max(self.outcome_times)
                self.all_outcomes.set()

    def wait_for_all_outcomes(self) -> None:
        if not self.all_outcomes.wait(timeout=self.completion_timeout):
            self.abort(
                f"timed out after {self.completion_timeout}s waiting for wave outcomes: "
                f"received={len(self.results)}, expected={self.expected}"
            )
            self.all_outcomes.set()

    def mark_cleaned(self) -> bool:
        with self._lock:
            self.cleaned += 1
            if self.cleaned == self.expected:
                self.all_cleaned.set()
                return True
        return False

    @property
    def failure_count(self) -> int:
        return sum(not result.success for result in self.results)

    def window(self) -> str:
        if self.release_monotonic is None:
            return "baseline"
        if self.outcomes_monotonic is None:
            return "during-storm"
        return "post-storm"

    def summary(self) -> dict[str, object]:
        ready_offsets = sorted(
            result.ready_offset_ms for result in self.results if result.success and result.ready_offset_ms is not None
        )

        def requested_milestone(fraction: float) -> float | None:
            # 分母始终是请求规模 expected，而不是成功数；失败过多时里程碑应为 null。
            rank = max(1, math.ceil(self.expected * fraction))
            return ready_offsets[rank - 1] if len(ready_offsets) >= rank else None

        send_span_ms = None
        if self.send_times:
            send_span_ms = (max(self.send_times) - min(self.send_times)) * 1000
        wave_duration_ms = None
        if self.release_monotonic is not None and self.outcomes_monotonic is not None:
            wave_duration_ms = (self.outcomes_monotonic - self.release_monotonic) * 1000

        success_count = len(ready_offsets)
        ready_throughput = None
        if success_count and wave_duration_ms and wave_duration_ms > 0:
            ready_throughput = success_count / (wave_duration_ms / 1000)

        return {
            "expected": self.expected,
            "arrived_at_barrier": self.arrived,
            "release_time": self.release_wall_time,
            "send_span_ms": send_span_ms,
            "wave_duration_ms": wave_duration_ms,
            "success_count": success_count,
            "failure_count": self.failure_count,
            "successful_ready_throughput_per_s": ready_throughput,
            "requested_wave_ready_milestones_ms": {
                "p50": requested_milestone(0.50),
                "p90": requested_milestone(0.90),
                "p99": requested_milestone(0.99),
                "p100": requested_milestone(1.00),
            },
            "abort_error": self.abort_error,
            "cleaned_users": self.cleaned,
            "results": [asdict(result) for result in sorted(self.results, key=lambda item: item.token)],
        }


class CohortTracker:
    """汇总 occupancy/active workload 的前置存量用户是否全部完成创建和就绪检查。"""

    def __init__(self, expected: int) -> None:
        self.expected = expected
        self._lock = Semaphore()
        self.release = Event()
        self.completed = 0
        self.successes = 0
        self.errors: list[str] = []

    def record_setup(self, token: str, error: Exception | None) -> bool:
        with self._lock:
            self.completed += 1
            if error is None:
                self.successes += 1
            else:
                self.errors.append(f"{token}: {error}")
            return self.completed == self.expected

    def abort(self, error: str) -> None:
        with self._lock:
            self.errors.append(error)
            self.release.set()

    @property
    def error(self) -> str | None:
        if not self.errors:
            return None
        return f"cohort setup failed for {len(self.errors)}/{self.expected} users: {self.errors[0]}"

    def summary(self) -> dict[str, object]:
        return {
            "expected": self.expected,
            "completed": self.completed,
            "success_count": self.successes,
            "failure_count": len(self.errors),
            "errors": self.errors,
        }


class LifecycleTracker:
    """记录沙箱从拿到 sandbox_id 到确认 close 成功的完整生命周期。"""

    def __init__(self) -> None:
        self._lock = Semaphore()
        self.sandboxes: dict[str, dict[str, object]] = {}

    def created(self, token: str, role: str, sandbox_id: str) -> None:
        # token 在创建前就存在，用它关联用户；sandbox_id 只有接口成功后才能拿到。
        with self._lock:
            self.sandboxes[token] = {
                "role": role,
                "sandbox_id": sandbox_id,
                "closed": False,
                "close_errors": [],
            }

    def close_result(self, token: str, error: Exception | None) -> None:
        with self._lock:
            record = self.sandboxes.get(token)
            if record is None:
                return
            if error is None:
                record["closed"] = True
            else:
                close_errors = record["close_errors"]
                assert isinstance(close_errors, list)
                close_errors.append(str(error))

    def summary(self) -> dict[str, object]:
        with self._lock:
            records = list(self.sandboxes.values())
            unclosed = [
                {
                    "role": record["role"],
                    "sandbox_id": record["sandbox_id"],
                    "close_errors": record["close_errors"],
                }
                for record in records
                if not record["closed"]
            ]
            return {
                "created_count": len(records),
                "closed_count": sum(bool(record["closed"]) for record in records),
                "unclosed": unclosed,
            }
