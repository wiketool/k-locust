from locust.env import Environment

import logging
import uuid
from dataclasses import asdict

import gevent
from config import BenchConfig
from constants import (
    ONE_SHOT_WORKLOADS,
    RESOURCE_LIMIT,
    WORKLOAD_ACTIVE_SCALING,
    WORKLOAD_MIXED_INTERFERENCE,
)
from gevent.lock import Semaphore
from trackers import CohortTracker, LifecycleTracker, WaveTracker, now_iso

LOGGER = logging.getLogger(__name__)


class RunState:
    """保存一次 Locust 运行内共享的屏障、生命周期和汇总状态。"""

    def __init__(self, environment: Environment, config: BenchConfig) -> None:
        self.environment = environment
        self.config = config
        self.run_id = uuid.uuid4().hex
        self.started_at = now_iso()
        self.finished_at: str | None = None
        self.lifecycle = LifecycleTracker()
        # wave 管新创建用户；cohort 管提前建立的空闲/活跃存量用户。
        if config.wave_count:
            assert config.wave_barrier_timeout is not None
            assert config.wave_completion_timeout is not None
            self.wave: WaveTracker | None = WaveTracker(
                config.wave_count,
                prerequisite_timeout=config.startup_timeout,
                barrier_timeout=config.wave_barrier_timeout,
                completion_timeout=config.wave_completion_timeout,
            )
        else:
            self.wave = None
        cohort_count = config.idle_count + config.active_user_count
        self.cohort = CohortTracker(cohort_count) if cohort_count else None
        self._stop_lock = Semaphore()
        self._stop_requested = False

    def cohort_completed(self) -> None:
        """存量用户全部完成 setup 后，按 workload 时序释放存量和创建波次。"""

        assert self.cohort is not None
        error = self.cohort.error
        if error:
            self.cohort.release.set()
            if self.wave is not None:
                self.wave.release_prerequisite(error)
            else:
                self.request_stop(error, failed=True)
            return

        def release_after_settle() -> None:
            assert self.cohort is not None
            # 先放行存量用户：空闲用户进入等待，活跃用户开始业务循环。
            self.cohort.release.set()
            if self.wave is None:
                return
            if error := self.cohort.error:
                self.wave.release_prerequisite(error)
                return
            if self.config.workload == WORKLOAD_MIXED_INTERFERENCE:
                # mixed-interference 先采集一段活跃基线，再放创建风暴。
                gevent.spawn_later(self.config.storm_delay, self.wave.release_prerequisite)
            else:
                self.wave.release_prerequisite()

        gevent.spawn_later(self.config.settle_time, release_after_settle)

    def start(self) -> None:
        # 不需要前置存量的 create workload，在 Locust test_start 后即可进入创建波次屏障。
        if self.cohort is None and self.wave is not None:
            self.wave.release_prerequisite()

    def active_window(self) -> str:
        if self.config.workload == WORKLOAD_ACTIVE_SCALING:
            return "steady"
        assert self.wave is not None
        # mixed-interference 的窗口由创建屏障释放和全体创建结果完成两个时刻切分。
        return self.wave.window()

    def wave_user_cleaned(self) -> None:
        assert self.wave is not None
        if not self.wave.mark_cleaned():
            return
        if self.config.workload in ONE_SHOT_WORKLOADS:
            # 仅测创建的 workload 是一次性波次，全部关闭后主动退出，不必等到 --run-time。
            self.request_stop("one-shot create wave completed", failed=self.wave.failure_count > 0)
        elif self.wave.failure_count > 0 or self.wave.abort_error:
            # mixed-interference 正常时继续跑活跃负载；只有创建风暴失败才提前退出。
            self.request_stop("mixed-interference create wave failed", failed=True)

    def request_stop(self, reason: str, *, failed: bool) -> None:
        # 多个用户可能同时发现失败，锁保证 runner.quit 只请求一次。
        with self._stop_lock:
            if self._stop_requested:
                return
            self._stop_requested = True
            if failed:
                self.environment.process_exit_code = 1
            LOGGER.info("Stopping KML benchmark: %s", reason)
            if self.environment.runner is not None:
                gevent.spawn_later(0.1, self.environment.runner.quit)

    def _stats_entry(self, name: str) -> dict[str, object] | None:
        entry = self.environment.stats.entries.get((name, "POST"))
        if entry is None or entry.num_requests == 0:
            return None
        return {
            "requests": entry.num_requests,
            "failures": entry.num_failures,
            "p50_ms": entry.get_response_time_percentile(0.50),
            "p95_ms": entry.get_response_time_percentile(0.95),
            "p99_ms": entry.get_response_time_percentile(0.99),
            "max_ms": entry.max_response_time,
        }

    def active_summary(self) -> dict[str, object] | None:
        if self.config.workload not in {WORKLOAD_ACTIVE_SCALING, WORKLOAD_MIXED_INTERFERENCE}:
            return None
        windows = (
            ("steady",)
            if self.config.workload == WORKLOAD_ACTIVE_SCALING
            else ("baseline", "during-storm", "post-storm")
        )
        result: dict[str, object] = {}
        for window in windows:
            operations: dict[str, object] = {}
            for operation in ("exec", "read_file", "upload"):
                operations[operation] = self._stats_entry(f"active/{window}/{operation}")
            result[window] = operations

        if self.config.workload == WORKLOAD_MIXED_INTERFERENCE:
            ratios: dict[str, float | None] = {}
            baseline = result["baseline"]
            during = result["during-storm"]
            assert isinstance(baseline, dict) and isinstance(during, dict)
            for operation in ("exec", "read_file", "upload"):
                base_stats = baseline[operation]
                loaded_stats = during[operation]
                ratio = None
                if isinstance(base_stats, dict) and isinstance(loaded_stats, dict) and base_stats["p99_ms"]:
                    # 大于 1 表示创建风暴期间该操作的 P99 变慢。
                    ratio = float(loaded_stats["p99_ms"]) / float(base_stats["p99_ms"])
                ratios[f"{operation}_p99"] = ratio
            result["interference_ratio_loaded_over_baseline"] = ratios
        return result

    def result(self) -> dict[str, object]:
        self.finished_at = now_iso()
        lifecycle = self.lifecycle.summary()
        unclosed = lifecycle["unclosed"]
        assert isinstance(unclosed, list)
        if unclosed:
            # 结果文件仍照常落盘，但退出码标失败，让调用方能继续做人工清理。
            self.environment.process_exit_code = 1

        config = asdict(self.config)
        config["resource_limit"] = RESOURCE_LIMIT
        return {
            "schema_version": 1,
            "run_id": self.run_id,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "config": config,
            "cohort": self.cohort.summary() if self.cohort is not None else None,
            "wave": self.wave.summary() if self.wave is not None else None,
            "active": self.active_summary(),
            "lifecycle": lifecycle,
            "locust_total": {
                "requests": self.environment.stats.total.num_requests,
                "failures": self.environment.stats.total.num_failures,
                "fail_ratio": self.environment.stats.total.fail_ratio,
            },
        }


# Locust 单进程内的用户绿线程共享同一个状态；这也是当前禁止多进程/分布式运行的原因。
_RUN_STATE: RunState | None = None


def create_state(environment: Environment, config: BenchConfig) -> RunState:
    global _RUN_STATE
    _RUN_STATE = RunState(environment, config)
    return _RUN_STATE


def get_state() -> RunState:
    if _RUN_STATE is None:
        raise RuntimeError("KML benchmark state has not been initialized")
    return _RUN_STATE
