from locust.env import Environment
from locust.runners import LocalRunner

import argparse
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from constants import (
    WORKLOAD_ACTIVE_SCALING,
    WORKLOAD_BURST_CREATE,
    WORKLOAD_CREATE_BASELINE,
    WORKLOAD_CREATE_UNDER_OCCUPANCY,
    WORKLOAD_MIXED_INTERFERENCE,
    WORKLOADS,
)
from errors import BenchConfigError


def _non_empty(value: str) -> str:
    value = value.strip()
    if not value:
        raise argparse.ArgumentTypeError("must not be empty")
    return value


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _non_negative_int(value: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be zero or greater")
    return parsed


def _positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _non_negative_float(value: str) -> float:
    parsed = float(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be zero or greater")
    return parsed


@dataclass(frozen=True)
class BenchConfig:
    """从 Locust 命令行归一化出的单次压测配置。"""

    workload: str
    host: str
    user_agent: str
    image: str
    result_json: str
    request_log: str
    ttl: int
    cluster: str | None
    request_timeout: float
    startup_timeout: float
    wave_barrier_timeout: float | None
    wave_completion_timeout: float | None
    settle_time: float
    storm_delay: float
    think_time_min: float
    think_time_max: float
    payload_bytes: int
    new_create_count: int
    occupancy_count: int
    active_count: int
    run_time: int
    stop_timeout: float
    total_users: int
    spawn_rate: float

    @property
    def wave_count(self) -> int:
        if self.workload in {
            WORKLOAD_CREATE_BASELINE,
            WORKLOAD_BURST_CREATE,
            WORKLOAD_CREATE_UNDER_OCCUPANCY,
            WORKLOAD_MIXED_INTERFERENCE,
        }:
            return self.new_create_count
        return 0

    @property
    def idle_count(self) -> int:
        return self.occupancy_count if self.workload == WORKLOAD_CREATE_UNDER_OCCUPANCY else 0

    @property
    def active_user_count(self) -> int:
        return self.active_count if self.workload in {WORKLOAD_ACTIVE_SCALING, WORKLOAD_MIXED_INTERFERENCE} else 0

    @property
    def expected_users(self) -> int:
        # Locust 的总用户数必须正好容纳当前 workload 所需的三类用户，不能留给权重随机分配。
        return self.wave_count + self.idle_count + self.active_user_count

    @property
    def wave_metric_prefix(self) -> str:
        return {
            WORKLOAD_CREATE_BASELINE: "create-baseline",
            WORKLOAD_BURST_CREATE: "burst-create",
            WORKLOAD_CREATE_UNDER_OCCUPANCY: "create-under-occupancy/measured-create",
            WORKLOAD_MIXED_INTERFERENCE: "mixed-interference/create-storm",
        }.get(self.workload, "create-wave")

    @property
    def cohort_metric_prefix(self) -> str:
        if self.workload == WORKLOAD_CREATE_UNDER_OCCUPANCY:
            return "create-under-occupancy/setup-occupancy"
        if self.workload == WORKLOAD_ACTIVE_SCALING:
            return "active-scaling/setup-active"
        return "mixed-interference/setup-active"

    @classmethod
    def from_environment(cls, environment: Environment) -> "BenchConfig":
        options = environment.parsed_options
        if options is None:
            raise BenchConfigError("Locust parsed options are unavailable")

        if not options.headless:
            raise BenchConfigError("the first benchmark version is headless-only; pass --headless")
        # 屏障和生命周期表都只存在于本进程，分布式运行会把一次全局突发拆成多个局部突发。
        if options.master or options.worker or options.processes:
            raise BenchConfigError(
                "the same-image barrier is process-local; do not use --master, --worker, or --processes"
            )
        if not isinstance(environment.runner, LocalRunner):
            raise BenchConfigError("the same-image barrier currently requires Locust LocalRunner")
        if options.num_users is None:
            raise BenchConfigError("pass an explicit --users value")
        if options.spawn_rate is None:
            raise BenchConfigError("pass an explicit --spawn-rate value")
        if options.run_time is None:
            raise BenchConfigError("pass an explicit --run-time safety limit")
        if options.stop_timeout < options.kml_request_timeout:
            raise BenchConfigError(
                "--stop-timeout must be at least --kml-request-timeout so on_stop can close sandboxes"
            )

        host = (options.host or "").rstrip("/")
        parsed_host = urlparse(host)
        if parsed_host.scheme not in {"http", "https"} or not parsed_host.netloc:
            raise BenchConfigError("pass --host as an absolute http(s) KML v2 URL")
        if parsed_host.path.rstrip("/") != "/v2":
            raise BenchConfigError("--host must point exactly at the KML /v2 API root")

        workload = options.kml_workload
        new_count = options.kml_new_create_count
        occupancy_count = options.kml_occupancy_count
        active_count = options.kml_active_count
        ttl = options.kml_ttl if options.kml_ttl is not None else options.run_time + 60

        # 先校验每种 workload 允许出现的角色，避免不小心压出另一种负载模型。
        if workload in {WORKLOAD_CREATE_BASELINE, WORKLOAD_BURST_CREATE}:
            if new_count <= 0 or occupancy_count != 0 or active_count != 0:
                raise BenchConfigError(
                    f"{workload} requires --kml-new-create-count > 0 and both occupancy/active counts equal to 0"
                )
        elif workload == WORKLOAD_CREATE_UNDER_OCCUPANCY:
            if new_count <= 0 or active_count != 0:
                raise BenchConfigError(
                    "create-under-occupancy requires --kml-new-create-count > 0, "
                    "--kml-occupancy-count >= 0, and --kml-active-count 0"
                )
        elif workload == WORKLOAD_ACTIVE_SCALING:
            if active_count <= 0 or new_count != 0 or occupancy_count != 0:
                raise BenchConfigError(
                    "active-scaling requires --kml-active-count > 0 and both new-create/occupancy counts equal to 0"
                )
        elif workload == WORKLOAD_MIXED_INTERFERENCE:
            if active_count <= 0 or new_count <= 0 or occupancy_count != 0:
                raise BenchConfigError("mixed-interference requires active/new-create counts > 0 and occupancy count 0")

        config = cls(
            workload=workload,
            host=host,
            user_agent=options.kml_user_agent,
            image=options.kml_image,
            result_json=options.kml_result_json,
            request_log=options.kml_request_log,
            ttl=ttl,
            cluster=options.kml_cluster,
            request_timeout=options.kml_request_timeout,
            startup_timeout=options.kml_startup_timeout,
            wave_barrier_timeout=options.kml_wave_barrier_timeout,
            wave_completion_timeout=options.kml_wave_completion_timeout,
            settle_time=options.kml_settle_time,
            storm_delay=options.kml_storm_delay,
            think_time_min=options.kml_think_time_min,
            think_time_max=options.kml_think_time_max,
            payload_bytes=options.kml_payload_bytes,
            new_create_count=new_count,
            occupancy_count=occupancy_count,
            active_count=active_count,
            run_time=options.run_time,
            stop_timeout=options.stop_timeout,
            total_users=options.num_users,
            spawn_rate=options.spawn_rate,
        )

        if config.think_time_max < config.think_time_min:
            raise BenchConfigError("--kml-think-time-max must be at least --kml-think-time-min")
        if Path(config.result_json).expanduser().resolve() == Path(config.request_log).expanduser().resolve():
            raise BenchConfigError("--kml-result-json and --kml-request-log must use different paths")
        if config.total_users != config.expected_users:
            raise BenchConfigError(
                f"--users must equal the workload total ({config.expected_users}), got {config.total_users}"
            )
        if config.spawn_rate <= 0:
            raise BenchConfigError("--spawn-rate must be greater than zero")

        # 三个超时分别守住启动、同步发送和请求完成，避免一个数同时表示不同阶段。
        spawn_budget = max(0.0, (config.total_users - 1) / config.spawn_rate)
        setup_request_count = 0
        if config.idle_count:
            setup_request_count = 2  # create_sandbox + ready exec
        elif config.active_user_count:
            setup_request_count = 3  # create_sandbox + ready exec + initial upload
        startup_floor = 0.0
        if config.idle_count or config.active_user_count:
            startup_floor = spawn_budget + setup_request_count * config.request_timeout + config.settle_time
        if config.workload == WORKLOAD_MIXED_INTERFERENCE:
            startup_floor += config.storm_delay
        if config.startup_timeout < startup_floor:
            raise BenchConfigError(
                f"--kml-startup-timeout must be at least {startup_floor:g}s for this workload's "
                "spawn, cohort setup, settle, and storm-delay budget"
            )
        if config.wave_count and config.wave_barrier_timeout is None:
            raise BenchConfigError("pass --kml-wave-barrier-timeout for a workload with a create wave")
        if config.wave_count and config.wave_completion_timeout is None:
            raise BenchConfigError("pass --kml-wave-completion-timeout for a workload with a create wave")
        if config.wave_count and config.wave_barrier_timeout is not None and config.wave_barrier_timeout < spawn_budget:
            raise BenchConfigError(
                f"--kml-wave-barrier-timeout must be at least {spawn_budget:g}s for the user spawn window"
            )
        wave_completion_floor = 2 * config.request_timeout
        if (
            config.wave_count
            and config.wave_completion_timeout is not None
            and config.wave_completion_timeout < wave_completion_floor
        ):
            raise BenchConfigError(
                f"--kml-wave-completion-timeout must be at least {wave_completion_floor:g}s "
                "for create_sandbox plus ready exec"
            )
        # TTL 比客户端安全时限多留 60 秒，既避免正常运行中被回收，也能兜底硬退出后的残留。
        if config.ttl < config.run_time + 60:
            raise BenchConfigError("--kml-ttl must be at least --run-time plus 60 seconds")
        if (
            config.workload == WORKLOAD_MIXED_INTERFERENCE
            and config.run_time <= config.settle_time + config.storm_delay
        ):
            raise BenchConfigError(
                "mixed-interference --run-time must exceed settle-time + storm-delay so the storm can start"
            )
        return config


def add_arguments(parser) -> None:
    """向 Locust 参数解析器注册同镜像压测参数。"""

    parser.add_argument(
        "--kml-workload",
        choices=WORKLOADS,
        required=True,
        is_required=True,
        env_var="LOCUST_KML_WORKLOAD",
        help="Same-image sandbox workload to run.",
    )
    parser.add_argument(
        "--kml-user-agent",
        type=_non_empty,
        required=True,
        is_required=True,
        env_var="LOCUST_KML_USER_AGENT",
        help="KML quota/accounting user_agent sent in every create_sandbox request.",
    )
    parser.add_argument(
        "--kml-image",
        type=_non_empty,
        required=True,
        is_required=True,
        env_var="LOCUST_KML_IMAGE",
        help="The one image URL shared by every sandbox in this run.",
    )
    parser.add_argument(
        "--kml-result-json",
        type=_non_empty,
        required=True,
        is_required=True,
        env_var="LOCUST_KML_RESULT_JSON",
        help="Explicit output path for wave milestones, active windows, and cleanup state.",
    )
    parser.add_argument(
        "--kml-request-log",
        type=_non_empty,
        required=True,
        is_required=True,
        env_var="LOCUST_KML_REQUEST_LOG",
        help="Explicit output path for the enriched per-request Locust CSV log.",
    )
    parser.add_argument(
        "--kml-ttl",
        type=_positive_int,
        help="Sandbox TTL in seconds; omitted means the resolved --run-time plus 60 seconds.",
    )
    parser.add_argument("--kml-cluster", type=_non_empty, help="Optional KML target cluster.")
    parser.add_argument(
        "--kml-request-timeout",
        type=_positive_float,
        default=600.0,
        help="Timeout in seconds for each KML request.",
    )
    parser.add_argument(
        "--kml-startup-timeout",
        type=_positive_float,
        required=True,
        is_required=True,
        env_var="LOCUST_KML_STARTUP_TIMEOUT",
        help="Timeout for user spawning, cohort setup, settle time, and workload prerequisite release.",
    )
    parser.add_argument(
        "--kml-wave-barrier-timeout",
        type=_positive_float,
        env_var="LOCUST_KML_WAVE_BARRIER_TIMEOUT",
        help="For create-wave workloads: timeout for all measured-create users to reach the send barrier.",
    )
    parser.add_argument(
        "--kml-wave-completion-timeout",
        type=_positive_float,
        env_var="LOCUST_KML_WAVE_COMPLETION_TIMEOUT",
        help="For create-wave workloads: timeout after release for every create_sandbox plus ready exec outcome.",
    )
    parser.add_argument(
        "--kml-settle-time",
        type=_non_negative_float,
        default=10.0,
        help=(
            "For workload: create-under-occupancy, active-scaling, mixed-interference; "
            "host-side quiet time after the occupancy/active cohort is ready."
        ),
    )
    parser.add_argument(
        "--kml-storm-delay",
        type=_non_negative_float,
        default=30.0,
        help=(
            "For workload: mixed-interference; baseline window between active workload release and the "
            "mixed-workload create storm."
        ),
    )
    parser.add_argument(
        "--kml-think-time-min",
        type=_non_negative_float,
        default=1.0,
        help=(
            "For workload: active-scaling, mixed-interference; "
            "minimum host-side think time after one active workload cycle."
        ),
    )
    parser.add_argument(
        "--kml-think-time-max",
        type=_non_negative_float,
        default=3.0,
        help=(
            "For workload: active-scaling, mixed-interference; "
            "maximum host-side think time after one active workload cycle."
        ),
    )
    parser.add_argument(
        "--kml-payload-bytes",
        type=_positive_int,
        default=4096,
        help=("For workload: active-scaling, mixed-interference; fixed read/upload payload size for active workloads."),
    )
    parser.add_argument(
        "--kml-new-create-count",
        type=_non_negative_int,
        default=0,
        help=(
            "For workload: create-baseline, burst-create, create-under-occupancy, mixed-interference; "
            "measured create-wave user count."
        ),
    )
    parser.add_argument(
        "--kml-occupancy-count",
        type=_non_negative_int,
        default=0,
        help="For workload: create-under-occupancy; pre-existing idle sandbox count.",
    )
    parser.add_argument(
        "--kml-active-count",
        type=_non_negative_int,
        default=0,
        help="For workload: active-scaling, mixed-interference; active sandbox count.",
    )
