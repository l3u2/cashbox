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
