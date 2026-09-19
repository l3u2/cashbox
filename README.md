# AmazingData 本地网关

面向本机应用的 AmazingData REST 和实时 WebSocket 网关。服务固定监听
`127.0.0.1`，单进程运行，不对局域网或公网暴露。

## 准备环境

需要 Python 3.11，以及来自授权渠道的 AmazingData CPython 3.11 wheel。

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pip install "<AmazingData-cp311-wheel-path>"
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

## 验证

默认测试不会导入、登录或访问真实 AmazingData SDK：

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
