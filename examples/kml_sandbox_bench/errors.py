class BenchConfigError(ValueError):
    """压测参数无法描述一个确定、可复现的运行时抛出。"""


class KmlRequestError(RuntimeError):
    """KML HTTP 响应不满足 v2 成功契约时抛出。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        # 由请求包装层在 Locust 完成 HTTP 计时后回填，供失败结果复用同一延迟口径。
        self.response_time_ms: float | None = None
