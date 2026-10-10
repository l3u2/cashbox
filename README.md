# AmazingData 本地网关

面向本机应用的 AmazingData REST 和实时 WebSocket 网关。服务固定监听
`127.0.0.1`，单进程运行，不对局域网或公网暴露。

## 联网安装

需要 Python 3.11，以及来自授权渠道的 `tgw` 和 AmazingData CPython 3.11
wheels。AmazingData 依赖 `tgw`，必须先安装 `tgw`。

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pip install "<tgw-wheel-path>"
.\.venv\Scripts\python.exe -m pip install "<AmazingData-cp311-wheel-path>"
Copy-Item .env.example .env
Copy-Item config\collection.example.toml config\collection.toml
```

## 完全离线安装

`<offline-wheelhouse-path>` 必须包含 `setuptools`、`wheel`、项目和 `.[dev]`
的全部依赖、`tgw`、AmazingData，以及两个私有包的全部公共依赖 wheel。以下流程
不访问包索引，也不升级 pip；AmazingData 必须在 `tgw` 之后安装：

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --no-index --find-links "<offline-wheelhouse-path>" setuptools wheel
.\.venv\Scripts\python.exe -m pip install --no-index --find-links "<offline-wheelhouse-path>" --no-build-isolation -e ".[dev]"
.\.venv\Scripts\python.exe -m pip install --no-index --find-links "<offline-wheelhouse-path>" "<tgw-wheel-path>"
.\.venv\Scripts\python.exe -m pip install --no-index --find-links "<offline-wheelhouse-path>" "<AmazingData-cp311-wheel-path>"
Copy-Item .env.example .env
Copy-Item config\collection.example.toml config\collection.toml
```

编辑 `.env`，填写自己的 `AMAZINGDATA_USERNAME`、`AMAZINGDATA_PASSWORD` 和
`AMAZINGDATA_ENDPOINTS`。示例文件只包含占位值，不能直接用于认证。

## 启动与检查

```powershell
.\.venv\Scripts\python.exe -m amazingdata_service serve
.\.venv\Scripts\python.exe -m amazingdata_service serve --port 8000
```

打开 `http://127.0.0.1:8000/docs` 查看 API 文档。可通过
`http://127.0.0.1:8000/health/live` 检查进程存活，通过
`http://127.0.0.1:8000/health/ready` 检查 SDK 登录状态。

```powershell
Invoke-RestMethod "http://127.0.0.1:8000/health/live"
$docs = Invoke-WebRequest "http://127.0.0.1:8000/docs" -UseBasicParsing
$docs.StatusCode
# PowerShell 7+ supports -SkipHttpErrorCheck, so credential-free 503 remains inspectable.
$ready = Invoke-WebRequest "http://127.0.0.1:8000/health/ready" -UseBasicParsing -SkipHttpErrorCheck
$ready.StatusCode
$ready.Content
```

预期 liveness 返回 `200` 和 `status=ok`，Swagger 返回 `200`。未配置凭据时 readiness
正常返回可检查的 `503`，其安全 JSON 仅包含 SDK、degraded、DuckDB 和 Parquet 就绪字段，
不包含凭据或端点。

服务只绑定回环地址 `127.0.0.1`，仅供本机进程使用。不要将其部署到公网或局域网，
不要使用反向代理、端口转发或防火墙规则将其暴露给其他主机。

## 运行配置

`.env.example` 中的每一项都是命名占位符；复制后必须替换为本站实际值。运行时环境
变量为 `AMAZINGDATA_HTTP_HOST`、`AMAZINGDATA_HTTP_PORT`、
`AMAZINGDATA_HTTP_WORKERS`、`AMAZINGDATA_USERNAME`、`AMAZINGDATA_PASSWORD`、
`AMAZINGDATA_ENDPOINTS`、`AMAZINGDATA_SDK_TIMEOUT_SECONDS`、
`AMAZINGDATA_MAX_QUERY_CODES`、`AMAZINGDATA_MAX_QUERY_DAYS`、
`AMAZINGDATA_COLLECTION_CONFIG_PATH`、`AMAZINGDATA_DATA_ROOT`、
`AMAZINGDATA_MAX_STORED_QUERY_ROWS` 和
`AMAZINGDATA_COLLECTION_WORKER_STOP_TIMEOUT_SECONDS`。不要把 `.env`、私有 wheel、
账户信息或 SDK 缓存提交到版本库。

`config/collection.toml` 是严格 TOML 配置：只允许 `[schedule]`、`[realtime]` 与
`[limit_up_screen]` 表及示例文件列出的键，未知表或键会使启动失败。示例默认三个模式
均为 `enabled = false`。启用定时采集前，必须显式填写 `enabled`、`hour`、`minute`、
`timezone`、`codes`、`period`、`lookback_days` 和 `batch_size`；时区只能是
`Asia/Shanghai`，代码必须非空且不重复，周期和整数范围必须受支持。实时订阅也必须
显式给出代码、周期和正的两项队列容量后才可启用。

`[limit_up_screen]` 默认关闭。启用后必须为 `hour = 16`、`minute = 10`、
`timezone = "Asia/Shanghai"`，并在每个深市交易日 16:10 于同一 FastAPI 进程内运行首板
筛选（不另起进程）。行业接口使用 `data/sdk_cache` 作为 SDK 本地缓存路径；同一交易日
重跑会覆盖当天四张结果表。SDK 超时进入 degraded 后需停止并重启进程，不能继续排队新的
筛选工作。

## 本地持久化采集

`AMAZINGDATA_DATA_ROOT` 默认为 `data`。`data/sdk_cache` 是为显式传入绝对
`local_path` 的厂商本地缓存 API 预留、由操作者指定的路径；该类 API 使用 HDF5。当前
FastAPI K 线采集调用的 `MarketData.query_kline(code_list, begin_date, end_date, period)`
不配置 `local_path`，因此不会自动创建或填充 `data/sdk_cache`。历史 K 线按周期和交易日
写入 `data/parquet/klines`；作业、作业状态和本地目录使用 `data/catalog.duckdb`。
手册中建议的 500 GB 以上本地容量仅适用于启用了这些厂商本地缓存 API 的场景；应按授权
数据范围、保留期和可用磁盘进行容量规划，服务不会自动保留或保证该额度。

手工采集会先持久化一个作业，再由单个后台 worker 串行经 SDK 执行器拉取并原子 upsert
Parquet，随后从 DuckDB 查询本地 Parquet 返回结果。作业状态如下：

- `pending`：已持久化，尚未被 worker 认领。
- `running`：worker 已认领且正在按批处理。
- `succeeded`：所有批次写入成功。
- `failed`：SDK 或写入失败，错误仅以安全的类别摘要保存。
- `interrupted`：进程崩溃或退出时遗留为 `running` 的作业会在下次启动时标记为中断；
  它不会自动重放，需由操作者重新提交。

每个代码批最多包含 `batch_size` 个代码，顺序与请求一致；每个日期窗口最多包含
`AMAZINGDATA_MAX_QUERY_DAYS` 个自然日（首尾日期都计入）。worker 按代码批、再按日期
窗口依次处理，每个组合写入后立即更新进度；`total_batches` 是代码批数与日期窗口数的乘积。
Parquet 读写和 DuckDB 操作共用一个独立的串行存储线程，避免阻塞 HTTP/WebSocket 事件循环。

重复提交相同日期、代码和周期是幂等的：Parquet 按 `code/kline_time/period` 合并，不会
重复增加已有行。上游更正同一键的数据会覆盖该键的旧值；作业的 `stored_rows` 只计算
新插入行，不能把它当作更正次数。

### 手工采集与查询

Swagger 中可直接调用 `POST /api/v1/collections/klines`、
`GET /api/v1/collections/{job_id}` 和 `GET /api/v1/klines`。PowerShell 也可按以下
流程操作（`curl.exe` 保留 Windows 自带 curl 的语义）：

```powershell
$body = @{ codes = @("600000.SH"); begin_date = "2026-09-18"; end_date = "2026-09-18"; period = "day"; batch_size = 50 } | ConvertTo-Json -Compress
$created = curl.exe -sS -X POST "http://127.0.0.1:8000/api/v1/collections/klines" -H "Content-Type: application/json" --data $body | ConvertFrom-Json
$created
curl.exe -sS "http://127.0.0.1:8000/api/v1/collections/$($created.job_id)"
curl.exe -sS "http://127.0.0.1:8000/api/v1/klines?codes=600000.SH&begin_date=2026-09-18&end_date=2026-09-18&period=day"
```

`GET /api/v1/klines` 只读取本地存储，受 `AMAZINGDATA_MAX_STORED_QUERY_ROWS` 限制；
请以时间窗口和代码列表分页，而不是提高上限来读取整个历史库。

### 备份、就绪和恢复

备份或恢复必须保持 DuckDB 作业目录和 Parquet 分区一致：先停止服务，再一起复制或恢复
`data/catalog.duckdb` 与 `data/parquet/klines`；也可使用能保证两者同一时点的一致性快照。
不要在服务写入期间分别复制这两个位置。当前平台的备份和恢复源数据仅为这组 DuckDB 与
Parquet；`data/sdk_cache` 不参与当前采集路径，也不是平台备份的一部分。

`/health/live` 只表示进程存活；`/health/ready` 还要求 SDK 登录、DuckDB 和 Parquet
可用，并且 SDK 执行器未降级。存储初始化、读写失败会令就绪检查返回 `503`，采集和
已存储 K 线接口也会返回安全的 `503` 错误；liveness 仍为 `200`，方便监督进程。
任一存储组件不可用时，手工及定时提交和后台 worker 的新认领都会停止。停止服务时会先停止
调度和 worker，再关闭 SDK 与存储；若存储操作卡住，关闭连接会排在该操作之后，生命周期
只等待有限时间，不会在仍有查询运行时并发关闭 DuckDB。此类卡住的线程同样可能需要终止
服务进程并重启。

SDK 调用超时或取消后，原生调用可能仍在运行，服务会进入 degraded 状态并拒绝新的 SDK
工作。处理步骤是记录故障、停止本地服务进程、确认没有遗留服务进程后重新启动，再检查
`/health/ready`。不要把重启当作继续等待原生调用结束的替代方案；Python 不能可靠终止
已阻塞的原生线程。

## 数据时间与实时队列

K 线、实时事件和 REST/WebSocket JSON 的时间统一为 **Asia/Shanghai 交易所本地
墙上时间，不携带时区后缀**，例如 `2026-09-18T15:00:00`。SDK 的无时区时间保持
原值；带时区时间先转换到 Asia/Shanghai，再移除时区信息。后续存储使用这个本地
交易日期分区，不把无时区交易时间当作 UTC。日历支持 `SH`、`SZ`、`BJ`；SDK
整数或字符串日历输出 `YYYYMMDD`，datetime/date 日历输出 ISO 字符串。

`config/collection.toml` 的 `[realtime]` 中，`ingress_queue_size`（默认 1000）限制
SDK 线程到事件循环的缓冲，`client_queue_size`（默认 100）独立限制每个客户端。
两者必须为正整数。队列满时丢弃最旧数据，保留最新事件；SDK 入口合并唤醒信号，
不会每个 tick 都向事件循环堆积回调。入口丢弃计数和深度分别可从
`app.state.realtime_runner.ingress_dropped`、`ingress_queue_depth` 读取，客户端
丢弃计数为 `RealtimeClient.dropped`。客户端只能筛选配置中的固定代码和周期。

SDK 调用超时或调用者取消等待而原生调用仍运行时，服务进入 degraded 状态，
就绪检查返回 503，并拒绝新的 SDK 工作。退出时先停止实时分发；执行器健康时
才串行尽力 logout，最长等待 SDK 超时配置与 1 秒中的较小值，然后关闭执行器。
degraded 时跳过 logout。Python 无法终止卡住的原生调用：应用关闭不等待它，
但解释器退出仍可能被原生执行线程阻塞，此时需要由操作者重启进程。

## 验证

默认测试清除继承的 `AMAZINGDATA_*` 配置，阻止私有 SDK 导入和外部网络访问。
仅本机临时端口用于 fake gateway 的实际 Uvicorn WebSocket 验证；测试会关闭
连接、监听端口和服务任务，并检查 SDK 线程清理。`websockets` 后端随项目依赖安装。

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check src tests
```

真实连接验证必须显式开启，并且可能消耗授权数据额度。它只验证登录和状态，
不会请求证券列表、交易日历或 K 线数据：

```powershell
$env:AMAZINGDATA_RUN_LIVE = "1"
.\.venv\Scripts\python.exe -m pytest -m live tests/live/test_sdk_connection_live.py -q
```
