# 授时网关（Time Gateway）

FastAPI 授时网关：通过 UDP 定时探测两台本地 NTP 样例源，按“主源优先、主源超时才用备源”的规则校准，并保证**按发放顺序，时间戳不会倒退**，即使切换到一台慢 2 秒的时钟。

## 快速开始

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

页面可以：

- 查看网关当前发放的时刻、来源（主源 / 备源 / 未同步）、是否在校准、残差；
- 给两台样例源单独设置 **时差**、**延迟应答**、**停答**；
- 在「节拍采样」卡片里设计**计划取时次数**与**间隔**，用**一次 HTTP 请求**（`GET /api/sample`，NDJSON 流）按节拍逐笔接收实际发放的时间戳与来源，边收边显示，可随时**中途停止**；连接断开即停止发放，已发放的记录保留；
- 查看最近探测轮（谁按时应答、本轮的校偏）与网关的发放记录。

> 旧页面那种「循环逐笔 `GET /api/time`」的连续取时已移除；`/api/time` 单笔接口保留，采样进行期间也可照常调用。

> 本机没有 Docker 时，可直接运行：
>
> ```bash
> python3 -m venv .venv
> .venv/bin/pip install -r requirements-dev.txt
> .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
> ```

网关与两台样例源都在同一进程内（样例源监听 `127.0.0.1:12345` 与 `127.0.0.1:12346`）。因此 `docker-compose.yml` 只需一个服务。

## 规则与实现

| 需求 | 实现位置 |
| --- | --- |
| 每轮优先主源，主源超时才用同轮按时应答的备源 | `app/gateway.py` 的 `GatewayClock.run_round` |
| 迟到答复作废 | `app/ntp.py` 到点关闭 socket；`GatewayClock._reject_late` 按轮截止时刻剔除迟到结果 |
| 两源都超时按上次校准走时并标记未同步 | `active_source = "unsynced"`，时间戳仍可发放，`synchronized=False` |
| 首次校准前暂不可用 | `NotCalibrated` → `GET /api/time` 返回 503 |
| 探测与换源时照常发放 | 探测在锁外进行，发放锁只覆盖校准/发放的短临界区 |
| 按发放顺序不得倒退 | `app/clock.py` 的 `IssuingClock.issue` 最终钳制 + 慢钟追赶策略 |
| 换源后追上新时钟；慢 2 秒的备源在 5 秒内使偏差 ≤ 100 ms | `IssuingClock` 先短暂保持、再以 0.5 倍速追赶，约 3.5 秒落后归零 |
| 页面一次 HTTP 请求按节拍逐笔取时，次数/间隔可设、可中途停止 | `app/sampling.py` 的 `SamplingSession`（绝对截止节拍、2 信用背压、跳拍不发放）+ `app/main.py` 的 `GET /api/sample` NDJSON 流 + `app/static/index.html` 采样卡片 |
| 写入受阻最多「正在写 1 笔 + 暂存 1 笔」，赶不上的节拍跳过并编号 | `SamplingSession` 交付信用（`MAX_OUTSTANDING_STAMPS=2`）与 `skip` 帧；跳过路径在 `gateway.issue()` 之前判定 |
| 连接断开即停止发放，已发放记录保留 | 流内断连看门狗 + 响应取消 → `SamplingSession.stop()`；戳记经 `GatewayClock.issue()` 已入 `_issued_log` |

### 为什么这样不会倒退

- 源时钟**向前**跳（新源更快）：立即对齐，时间戳只会更大。
- 源时钟**向后**跳（切换到慢 2 秒的备源）：不能直接回拨。发放值先短暂保持（不减小），再以半速前进，直到（更慢的）新源线追上它时正好落到新时钟上；此后全速前进。
  - 精确落点：设落后 `g` 秒、保持 `0.25g` 秒，则 `落点 = 切换时刻 + 0.25g + (g - 0.125g)/0.5 = 切换时刻 + 3.5g`；2 秒落后 → 3.5 秒后残差归零，满足“5 秒内 ≤ 100 毫秒”。
  - 追赶过程中的例行校准若只读到小幅正向偏差，视为噪声、不打断追赶；只有大幅前跳才立即切换。
  - 任何情况下 `issue()` 都会最终钳制到不小于上一次发放的值，杜绝倒退。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 演示页 |
| GET | `/api/time` | 发放一个时间戳（首次校准前 503）；采样期间照常可用 |
| GET | `/api/sample?count=N&interval=S` | **一次请求**的节拍采样流（NDJSON）；别名 `/api/sampling`、`/api/time/stream` |
| POST | `/api/sample/stop` | 停止当前活动采样会话（页面停止按钮直接中断流连接，此接口供测试/运维） |
| GET | `/api/state` | 网关状态、两台样例源状态、最近探测轮、发放记录与 `sampling` 会话快照 |
| POST | `/api/probe` | 立即执行一轮探测 |
| POST | `/api/source/{primary\|secondary}` | JSON：`skew_seconds`、`delay_seconds`、`stopped` |

### 节拍采样流（`GET /api/sample`）

查询参数：`count`（计划节拍数，1–5000，默认 10）、`interval`（节拍间隔秒，0–3600，默认 0.5；`0` 表示尽快但仍受背压上限约束）。响应 `Content-Type: application/x-ndjson`，每行一个 JSON 帧，顺序为：

1. `{"type":"start","session_id","count","interval",...}`；
2. 每个节拍一帧，按节拍号 `beat`（1 起）排序：
   - 发放帧 `{"type":"stamp","beat","elapsed", ...IssuedStamp}`：`timestamp / source / synchronized / slew / residual`，与 `GET /api/time` 的响应字段一致——因为它就是调用同一个 `GatewayClock.issue()` 得到的，且同样写入网关发放记录；
   - 跳过帧 `{"type":"skip","beat","reason":"write_backpressure",...}`：该节拍**没有发放**，因此不调用 `issue()`、不进入发放记录；
3. 终止帧 `{"type":"done"|"stopped"|"error","issued","skipped","skip_beats",...}`。

关键时序与背压规则（实现见 `app/sampling.py`）：

- **按实际经过时间排节拍**：第 `k` 拍的截止时刻是绝对单调时间 `start + (k-1)*interval`；等待可被停止事件唤醒，交付/调度卡顿不会累积漂移，过期节拍立即处理。
- **写入受阻的缓冲上限**：每个会话最多有 2 笔已发放采样在途——消费者（HTTP 写出）正握着 1 笔，事件队列里最多再暂存 1 笔；用两个交付信用（credit）实现，信用在该帧真正写出、生成器恢复后才归还。第 3 个节拍在截止时拿不到信用即判为赶不上，发 `skip` 帧并记录节拍号。
- **中途停止 / 连接断开**：页面「中途停止」用 `AbortController` 中断这唯一的流请求；服务端的断连看门狗（`Request.is_disconnected` 轮询）与响应任务取消都会调用 `SamplingSession.stop()`，节拍循环在下一个检查点退出并回 `stopped` 帧；真实 TCP 关闭实测在数十毫秒内停止。已经 `issue()` 的时间戳留在网关记录里。
- **并发**：采样线程与 `/api/time`、后台探测共用网关锁；`issue()` 的单调性钳制对所有调用方一致。

## 手动验收场景

1. **正常授时**：打开页面，状态为“已同步 · primary”，单笔取时来源均为 primary。
2. **主源停答**：勾选主源“停答”并应用，下一轮探测起来源变为 secondary；采样流与单笔发放时间戳仍单调。
3. **主源延迟**：把主源延迟设为大于探测超时（默认 1s，如 1.5s），该轮主源视为超时，备源接管。
4. **备源迟到**：主源停答、备源延迟大于探测超时，该轮备源答复作废，网关标记未同步并继续按上次校准走时。
5. **两源都停答**：状态变为“未同步 · 按上次校准走时”，`GET /api/time` 仍返回 200，来源 `unsynced`；采样流中对应发放帧来源为 `unsynced`。
6. **慢钟接替**：停答主源，切到稳定且慢 2 秒的备源，在节拍采样卡片设 `count=20、interval=0.25` 开始；表格中时间戳全程不倒退，最后几笔来源为 secondary、残差在 5 秒内 ≤100 ms、不再追赶。
7. **中途停止**：采样进行中点「中途停止」，流立即结束并显示“已停止”，已收到的行保留；刷新后网关发放记录里仍能看到已发放的那些戳。
8. **写入受阻 / 跳拍**：确定性的背压与跳拍由 `tests/test_sampling.py::test_blocked_writer_...` 和 `scripts/selfcheck_sampling.py` 的核心场景覆盖（用可阻塞的消费者模拟写卡住）：阻塞期间只发放 2 笔，第 3 拍起全部 `skip` 并带节拍号，跳拍不进发放记录；解除阻塞后跳过帧按序送达。

## 测试

```bash
.venv/bin/python -m pytest
```

覆盖：校准前不可用、主源优先、主源超时切备源、迟到答复作废、双源超时未同步、换源不倒退、慢 2 秒备源 5 秒内追平、HTTP 相关接口；以及新增的 `tests/test_sampling.py`（20 项）：

- NDJSON 流的帧顺序、节拍号、字段与发放记录落账；
- 绝对截止时刻的节拍精度；
- **写入受阻**：阻塞消费者下恰好 1 笔在写 + 1 笔暂存，第 3 拍起跳过且带节拍号，跳拍不调用 `issue()`、不写记录，解封后跳过帧按序送达；
- **中途停止**与消费者迭代器关闭（等价连接断开）：发放停止、记录保留；
- 采样穿过慢 2 秒备源切换：单调且 5 秒内对齐；
- 采样期间并发 `/api/time`（核心层）；
- HTTP 层：别名路由、参数 422、校准前 503、TestClient 断连清理、`POST /api/sample/stop` 终止长流。

另有两个对着运行中服务的自检脚本（`scripts/selfcheck.py` 为原有验收场景；`scripts/selfcheck_sampling.py` 覆盖采样的正常流、慢钟、断连中途停止、显式 stop，以及进程内确定性的写入受阻场景）：

```bash
docker compose up --build        # 或本地 .venv/bin/uvicorn app.main:app --port 8000
.venv/bin/python scripts/selfcheck.py http://127.0.0.1:8000
.venv/bin/python scripts/selfcheck_sampling.py http://127.0.0.1:8000
```

前端内联脚本另用 jsdom 做过一次冒烟（加载真实 `index.html`、桩掉流式 `fetch`），验证开始/逐行渲染/跳过行/完成与停止按钮行为。

## 已知限制 / 未完成

- **本沙箱没有 Docker 引擎**（无 `docker` CLI/daemon、无 `/var/run/docker.sock`），因此未能实际 `docker compose up --build`；已用 Compose v2.32.4 校验 `docker-compose.yml config` 通过，并用与镜像 `CMD` 完全相同的命令（`uvicorn app.main:app --host 0.0.0.0 --port 8000`）在本地虚拟环境完成全部实测。Dockerfile 只 `COPY app ./app`，新增的 `app/sampling.py` 与更新后的页面会自动进入镜像；运行时依赖仍只有 `requirements.txt` 中的 fastapi/uvicorn/pydantic（采样模块仅用标准库）。
- 样例源的「延迟」是服务端处理延迟：若延迟小于探测超时，该源仍按按时应答使用，但 NTP 偏移公式会带入约「延迟/2」的偏差。这是演示用简化，不是真实 NTP 的非对称路径模型；延迟大于超时则整轮作废。
- 样例源不校验请求的 originate 时间戳，不实现真实 NTP 的请求-答复配对与限速。由于网关每次探测都用新 socket、超时即关闭，迟到答复无法串到后续轮次。
- 时间戳只保证单调不倒退，不做跨重启持久化；进程重启后从头校准。采样会话是内存态，不跨进程/重启保留；`/api/sample` 为单节点演示设计，没有做多会话调度或鉴权限流。
- 没有客户端认证/限流，仅用于本地演示。
- 页面的流式消费依赖浏览器支持 `fetch` + `ReadableStream`（现代浏览器均支持）；未在真实图形浏览器中人工点击验证，前端行为由 jsdom 冒烟与静态检查覆盖。
