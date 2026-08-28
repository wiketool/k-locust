# KML 同镜像沙箱 Workload Benchmark

这套 Locust benchmark 用来测量 KML `/v2` 沙箱的创建能力、存量容量、活跃操作延迟，以及创建风暴对已有业务的干扰。它主要回答以下问题：

- 平台空闲或低负载时，创建一个可执行沙箱需要多久？
- 大量创建请求同时到达时，吞吐、排队和尾延迟如何变化？
- 平台已经保有大量空闲沙箱时，新建沙箱是否变慢？
- 大量沙箱持续执行命令和文件操作时，数据面延迟如何变化？
- 创建风暴是否会拖慢已经运行中的沙箱？

一次运行中的所有 `create_sandbox` 请求都使用 `--kml-image` 指定的同一个镜像，并固定为以下资源规格，避免镜像和资源配置成为额外变量：

```text
CPU：请求 4 核，上限 4 核
内存：请求 8 GiB，上限 8 GiB
磁盘：请求 10 GiB，上限 10 GiB
GPU：关闭
```

## Workload 类型

通过 `--kml-workload` 选择本次运行的 workload。

### `create-baseline`

用于建立低并发创建基线。通常依次测试 `1 / 8 / 32 / 64` 等较小并发，每个 Locust 用户只执行一次：

```text
create_sandbox
  → exec("printf ready")
  → close_sandbox
```

主要观察 `create_sandbox` 延迟、TTI 和关闭延迟。TTI 从创建请求开始发送算起，到首次 `exec` 成功结束。该 workload 和大规模突发创建使用相同的同步机制，区别在于并发规模较小，结果用作后续压力数据的基线。

### `burst-create`

用于模拟 rollout batch 等场景产生的大规模同步创建。`N` 个创建用户先在进程内屏障集合，到齐后同时发送 `create_sandbox`：

```text
N 个用户到达屏障
  → 同时发送 N 个 create_sandbox
  → 每个沙箱执行首次 exec
  → 全部用户产生成功或失败结果
  → 统一关闭沙箱
```

成功创建的沙箱会一直保留到本轮所有用户都已就绪或失败，避免提前关闭导致实际峰值低于请求规模。除接口延迟外，还会记录真实发送跨度、整个创建波次持续时间和请求规模 50%、90%、99%、100% 的就绪里程碑。

### `create-under-occupancy`

用于测量平台已经保有 `M` 个空闲沙箱时，再同步创建 `N` 个沙箱的性能：

```text
先创建 M 个空闲沙箱
  → 首次 exec 确认全部可用
  → 等待 --kml-settle-time
  → 同步创建 N 个新沙箱
```

存量沙箱保持在线但不持续执行操作。建议固定 `N`，只改变 `M`，例如 `0 / 128 / 256 / 512 / 768 + 128`，这样测到的是创建延迟随已有存量的变化。`M=0` 可以作为无存量对照点。

### `active-scaling`

用于测量 `A` 个沙箱同时保持活跃时的数据面能力。每个活跃用户先创建沙箱并上传测试文件，然后持续循环：

```text
exec("true")
  → read_file（默认 4 KiB）
  → upload（默认 4 KiB）
  → Locust host 侧 think time
  → 重复
```

think time 由 `--kml-think-time-min` 和 `--kml-think-time-max` 控制，发生在 Locust 客户端侧，不会在沙箱内部执行 `sleep`。该 workload 一直运行到 `--run-time`，主要观察 `exec`、`read_file`、`upload` 的吞吐、失败率和延迟百分位。

### `mixed-interference`

用于测量创建风暴对已有活跃沙箱的干扰。先启动 `A` 个活跃用户持续执行 `exec/read/upload`，收集一段基线，再同步创建 `N` 个新沙箱：

```text
A 个沙箱持续执行活跃 workload
  → 等待 --kml-storm-delay，采集 baseline
  → N 个新沙箱同步 create
  → 活跃 workload 继续运行到 --run-time
```

活跃操作按开始时间分为三个窗口：

- `baseline`：创建风暴释放前。
- `during-storm`：创建请求释放后、全部创建用户产生结果前。
- `post-storm`：创建波次结束后。

结果中会计算“风暴中 P99 / 风暴前 P99”。比值大于 1 表示创建风暴期间已有沙箱的操作变慢。

## Locust 用户与代码结构

- [locustfile.py](locustfile.py)：定义创建、空闲、活跃三种 `HttpUser`，注册 Locust 参数和运行事件。
- [config.py](config.py)：解析 workload 参数、计算各类用户数量并执行安全校验。
- [kml_user.py](kml_user.py)：封装 KML `/v2` 请求、响应校验、TTI 上报和停止清理。
- [request_logger.py](request_logger.py)：通过 Locust `request` 事件写入 KML 专用逐请求 CSV。
- [trackers.py](trackers.py)：实现创建屏障、存量队列、就绪里程碑和生命周期跟踪。
- [state.py](state.py)：编排 workload 时序、切分干扰窗口并汇总结果。
- [test_locustfile.py](test_locustfile.py)：使用本地模拟 KML 服务验证编排和协议处理。

Locust 启动后会根据 workload 把 `--users` 精确分配给三种用户：

| Workload | 用户组成 | `--users` |
| --- | --- | ---: |
| `create-baseline` | `N` 个创建用户 | `N` |
| `burst-create` | `N` 个创建用户 | `N` |
| `create-under-occupancy` | `M` 个空闲用户 + `N` 个创建用户 | `M + N` |
| `active-scaling` | `A` 个活跃用户 | `A` |
| `mixed-interference` | `A` 个活跃用户 + `N` 个创建用户 | `A + N` |

## Timeout 分工

四个 timeout 分别约束不同阶段，不再用一个屏障 timeout 同时代表多种等待：

- `--kml-request-timeout`：单个 KML HTTP 请求的 timeout。
- `--kml-startup-timeout`：等待用户生成、存量 cohort 完成 setup、`settle-time` 和 mixed workload 的 `storm-delay`。所有 workload 都必须显式设置。
- `--kml-wave-barrier-timeout`：前置条件放行后，等待所有 measured-create 用户到达同步发送屏障。有创建波次的 workload 必须显式设置。
- `--kml-wave-completion-timeout`：创建屏障放行后，等待每个用户完成 `create_sandbox + ready exec` 并产生结果。有创建波次的 workload 必须显式设置。

启动时会按下列最小预算校验，不足时直接报出具体参数：

```text
spawn_window = max(0, (users - 1) / spawn_rate)
startup_timeout >= spawn_window + setup_request_count * request_timeout + settle_time [+ storm_delay]
wave_barrier_timeout >= spawn_window
wave_completion_timeout >= 2 * request_timeout
```

`setup_request_count` 对空闲存量是 2（create + ready exec），对活跃存量是 3（再加 initial upload）。没有存量 cohort 时不计算 startup 下限；`active-scaling` 没有创建波次，可以不传两个 wave timeout。

## 指标口径

Locust 常规统计记录各 KML 接口的请求数、吞吐、失败和延迟。`--kml-result-json` 额外保存跨请求、跨用户的指标：

- `wave.send_span_ms`：第一个与最后一个创建请求开始发送的时间差，用于判断请求是否真正集中。
- `wave.wave_duration_ms`：从创建屏障释放到所有创建用户产生结果的时间。
- `wave.requested_wave_ready_milestones_ms`：请求规模 50%、90%、99%、100% 达到 ready 的时间；失败导致目标比例不可达时为 `null`。
- `active`：活跃操作在稳态或各干扰窗口中的请求数、失败数和延迟百分位。
- `lifecycle.unclosed`：创建成功但没有确认关闭成功的沙箱 ID。
- `locust_total`：本次运行的 Locust 请求总数、失败数和失败率。

`--kml-request-log` 是必须显式指定的逐请求 CSV。benchmark 的本地 `KmlRequestCsvLogger` 通过 Locust 公开的
`environment.events.request` 扩展点注册。请求绿线程只快照必要字段并放入原生线程安全队列；一个独立的原生写盘线程按 FIFO 顺序写入并逐行 flush，同时也记录手工上报的 TTI 事件，不修改 Locust 本体。主要字段包括：

- HTTP 原始维度：开始时间、方法、完整 URL、请求体大小、请求/响应 Content-Type、响应状态码、响应体大小、耗时和异常。
- 关联维度：`run_id`、`event_id`、`user_id`、角色、`workload`、`operation`、`sandbox_id` 和 `kml_res_status`。
- `context`：完整 JSON context，包含结构化请求 payload 和解析后的完整 KML JSON 响应；upload 文件只记录文件名、类型和字节数，不重复写入二进制内容。

同一个 Locust user 的 `user_id` 在整个生命周期中保持不变。`create_sandbox` 成功解析响应后，会在该请求事件发出前回填新获得的 `sandbox_id`；后续 `exec/read_file/upload/close_sandbox` 使用同一个 ID，因此可以离线重建每个沙箱的完整请求序列。HTTP 事件的 `event_kind` 为 `http`，跨请求 TTI 的 `event_kind` 为 `derived_metric`，分析 HTTP 流量时应据此过滤。

请求日志在启动时覆盖目标文件。独立写盘线程对每行立即 flush，以便异常退出后尽量保留已经落到队列中的请求；正常退出会先排空队列再关闭文件。磁盘 I/O 和 JSON/CSV 序列化不再发生在 Locust 请求绿线程的关键路径上。

`create_sandbox` 返回沙箱 ID 不算 ready；只有同一沙箱首次 `exec("printf ready")` 成功才算 ready。因此 TTI 和就绪里程碑包含创建接口返回后到沙箱真正可执行之间的等待。

Locust 指标名称也使用 workload 名称，例如：

```text
burst-create/create_sandbox
create-under-occupancy/setup-occupancy/ready_exec
mixed-interference/create-storm/TTI
active/baseline/exec
active/during-storm/read_file
```

## 运行前提

- 当前实现仅支持单进程、headless Locust。屏障和计数器位于本进程内，使用 `--master`、`--worker` 或 `--processes` 会直接报错。
- 压测前需要确认 KML 地址、鉴权、镜像权限和 `/v2` 接口契约可用。
- 如果目标是观察平台扩容而不是镜像拉取，需要提前预热镜像。本客户端只能保证请求使用同一个镜像地址，无法证明所有节点缓存均已命中。
- 必须设置 `--run-time` 作为安全上限。不传 `--kml-ttl` 时自动解析为 `run_time + 60` 秒；显式值可以更大，但不能更小。
- `--stop-timeout` 必须不小于 `--kml-request-timeout`，给 workload 结束时的 `close_sandbox` 留出时间。
- 强制终止客户端无法保证远端清理；TTL 是最终兜底，结果 JSON 会列出未确认关闭的沙箱。

## 运行示例

以下命令从仓库根目录运行 128 路同步突发创建：

```bash
uv run locust -f examples/kml_sandbox_bench/locustfile.py \
  --headless \
  --host http://kml-sandbox.internal/v2 \
  --kml-workload burst-create \
  --kml-user-agent YOUR_USER_AGENT \
  --kml-image YOUR_IMAGE \
  --kml-new-create-count 128 \
  --kml-request-timeout 600 \
  --kml-startup-timeout 60 \
  --kml-wave-barrier-timeout 60 \
  --kml-wave-completion-timeout 1200 \
  --kml-result-json results/burst-create-128.json \
  --kml-request-log results/burst-create-128-requests.csv \
  --users 128 \
  --spawn-rate 128 \
  --run-time 20m \
  --stop-timeout 600 \
  --csv results/burst-create-128
```

该示例的 `--run-time 20m` 会把未显式设置的 TTL 解析为 `1260` 秒，并把解析后的数值写入结果 JSON。

不同 workload 的核心人数参数如下：

```text
create-baseline:
  --kml-workload create-baseline --kml-new-create-count N --users N

burst-create:
  --kml-workload burst-create --kml-new-create-count N --users N

create-under-occupancy:
  --kml-workload create-under-occupancy
  --kml-occupancy-count M --kml-new-create-count N --users M+N

active-scaling:
  --kml-workload active-scaling --kml-active-count A --users A

mixed-interference:
  --kml-workload mixed-interference
  --kml-active-count A --kml-new-create-count N --users A+N
```

`create-baseline`、`burst-create` 和 `create-under-occupancy` 在创建波次及清理完成后主动退出，`--run-time` 只是安全上限。`active-scaling` 和 `mixed-interference` 持续运行到 `--run-time`。

## 本地回归

测试会启动只监听本机的模拟 KML `/v2` 服务，覆盖同步创建、空闲存量、活跃操作、混合干扰、同镜像请求、逐请求日志关联、结果 JSON 和关闭清理：

```bash
uv run pytest -q examples/kml_sandbox_bench/test_locustfile.py
```

该测试只验证客户端编排和协议处理，不代表真实 KML 环境的容量或延迟。
