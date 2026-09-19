# AmazingData FastAPI 数据平台设计

## 1. 背景与目标

本项目在 Windows 本机上运行，使用 Python 3.11、FastAPI 和中国银河证券星耀数智 AmazingData SDK，提供统一的数据查询、实时推送、定时采集和本地分析能力。

首版目标：

- 封装 SDK 登录、主备节点切换和连接状态。
- 提供证券列表、交易日历和历史 K 线 REST API。
- 通过 WebSocket 转发配置范围内的实时行情。
- 提供可追踪的历史 K 线采集和回补任务。
- 将 K 线保存为分区 Parquet，并通过 DuckDB 查询。
- 使用可替换 SDK 端口，使默认测试不接触真实账户和网络。

明确不在首版范围内：

- Level-2、逐笔委托、逐笔成交、期权和期货数据。
- 财务报表、股本、分红、融资融券等基本面数据。
- 公网部署、多租户、用户管理和 FastAPI 业务鉴权。
- 多进程 FastAPI worker、分布式任务队列和 ClickHouse。
- WebSocket 客户端动态改变 SDK 的底层订阅集合。

## 2. 已确认环境与约束

- 运行环境：Windows 本机，服务只监听 `127.0.0.1`。
- Python：`E:\Python311\python.exe`，版本 3.11。
- 已安装底层 SDK：`tgw 1.0.9.2`。
- 已提供 Python 3.11 对应的 `AmazingData 1.1.9` wheel；项目环境安装时使用本地 wheel，不将 wheel 提交到仓库。
- 开发手册版本为 V1.0.24。接口实现以本地 wheel 的公开签名和实际行为为准，手册作为语义依据。
- SDK 认证参数为 `username/password/host/port`。所有凭据和节点地址只从未跟踪的 `.env` 读取。
- SDK 是包含原生扩展的阻塞式接口。查询、采集和订阅不得在 asyncio 事件循环线程中直接运行。
- `SubscribeData` 公开能力只有 `register()` 和阻塞式 `run()`，没有停止、取消订阅或动态更新方法。

## 3. 方案选择

采用模块化单体：一个 FastAPI 进程内包含应用服务、SDK 适配器、串行查询执行器、订阅线程、采集 Worker、调度器和存储层。

选择原因：

- 当前是单机开发和运行，无需引入 Redis、消息队列或独立 Worker 服务。
- 查询和采集可以共用同一登录状态，降低重复登录和账号会话限制风险。
- 领域边界仍通过接口隔离，未来可将任务执行器或存储适配器拆为独立进程。

不采用通用的“类名 + 方法名 + 参数”SDK 转发接口。所有公开端点使用明确的请求模型、白名单参数和稳定响应结构。

## 4. 架构与组件

```text
FastAPI REST / WebSocket
          |
    Application Services
     /         |          \
SDK Gateway  Collection  Query Service
     |          |          |
AmazingData  Parquet    DuckDB
     |
subscription daemon thread -> bounded queue -> WebSocket clients
```

### 4.1 API 层

负责请求校验、错误映射和响应序列化。API 层不直接导入或调用 AmazingData。

### 4.2 应用服务

编排 SDK、采集任务和存储，不依赖 FastAPI 类型。主要用例包括读取证券列表、读取交易日历、查询历史 K 线、创建采集任务、查询已存储 K 线和管理实时行情分发。

### 4.3 SDK Gateway

定义可替换的 Python Protocol。真实适配器延迟导入 AmazingData，测试适配器返回确定性数据。

启动登录按 `.env` 中的节点顺序尝试。仅当一次登录明确失败时尝试下一个节点；成功登录后不做无证据的自动漂移。节点、账号和密码不得出现在日志、异常文本或健康检查响应中。

所有同步查询提交到单线程执行器，避免原生扩展的并发安全问题。API 超时只终止等待，不能强制终止原生调用；发生超时后服务进入 degraded 状态，拒绝新的 SDK 工作，等待运维重启。

### 4.4 实时订阅

底层订阅集合从配置文件读取，并在进程生命周期内保持固定。一个 daemon 线程调用阻塞式 `SubscribeData.run()`；SDK 回调只完成轻量转换并写入有界线程安全队列。

asyncio 分发任务读取队列并广播给 WebSocket 客户端。客户端只能筛选底层已经订阅的代码和周期。队列满或客户端持续落后时丢弃最旧消息并增加丢弃计数，不阻塞 SDK 回调。

由于 SDK 不提供停止接口，关闭服务时先停止分发和接受新连接，再调用 `logout` 做尽力清理。订阅线程为 daemon，进程退出不等待其永久阻塞。

### 4.5 采集 Worker 与调度器

采集请求写入 DuckDB 任务表并返回任务 ID。进程内单 Worker 串行消费任务，按配置的批大小拆分代码和日期范围。调度器只负责创建与手工请求相同的任务，不直接调用 SDK。

调度器默认关闭。用户必须明确配置代码范围、周期、执行时间和启用开关。应用重启时，原 `running` 任务标记为 `interrupted`，不会自动重跑。

任务状态：`pending -> running -> succeeded | failed | interrupted`。

## 5. API 设计

统一前缀为 `/api/v1`，健康检查除外。

### 5.1 健康检查

- `GET /health/live`：FastAPI 进程存活即返回 200。
- `GET /health/ready`：检查 SDK 登录状态、DuckDB 和数据目录；未就绪返回 503。

健康响应只包含组件状态、SDK 版本和当前所用节点的序号，不返回账号、密码、IP 或端口。

### 5.2 基础数据

- `GET /api/v1/securities?security_type=EXTRA_STOCK_A`
- `GET /api/v1/calendar?market=SH&data_type=str`

首版只允许配置白名单内的 `security_type`、`market` 和 `data_type`。

### 5.3 历史 K 线

- `POST /api/v1/klines/query`：直接查询 SDK，不落盘。
- `GET /api/v1/klines`：使用 DuckDB 查询已有 Parquet。

直接查询请求包含 `codes`、`begin_date`、`end_date` 和 `period`。虽然手册描述了 `begin_time` 和 `end_time`，但本地 AmazingData 1.1.9 的 `query_kline` 实际签名不包含它们，因此首版不提供分时段历史查询。默认限制为最多 100 个代码、最多 366 个自然日。

统一响应字段：

- `code`
- `kline_time`
- `open`
- `high`
- `low`
- `close`
- `volume`
- `amount`
- `period`

### 5.4 采集任务

- `POST /api/v1/collections/klines`：创建采集或回补任务，返回 202 和任务 ID。
- `GET /api/v1/collections/{job_id}`：读取状态、进度、时间和脱敏后的错误摘要。

### 5.5 实时行情

- `WS /ws/v1/market`

连接后客户端发送筛选消息，包含 `codes` 和 `periods`。请求超出服务端固定订阅集合时返回结构化错误，不重启 SDK 订阅线程。消息包含统一的 `type`、`code`、`period`、`timestamp` 和 `data` 字段。

## 6. 存储设计

SDK 自带 HDF5 缓存保存在独立 `data/sdk_cache` 目录，只作为 SDK 内部加速层。平台归档格式为 Parquet，查询引擎为 DuckDB。

目录约定：

```text
data/
  sdk_cache/
  parquet/
    klines/
      period=<period>/
        trade_date=<YYYY-MM-DD>/
          data.parquet
  catalog.duckdb
```

SDK 返回的 `dict[code, DataFrame]` 被转换为统一长表。每个交易日分区写入前与已有分区合并，并按 `code + kline_time + period` 去重。写入先生成同目录临时文件，完成校验后使用原子文件替换，避免部分文件暴露给查询。

DuckDB 保存任务元数据，并创建参数化查询所需的视图。所有用户筛选值使用绑定参数；文件路径和排序字段只能来自内部白名单。

## 7. 配置与安全

`.env` 存放：

- SDK 用户名和密码。
- 有序服务器节点列表。
- FastAPI 监听地址和端口。
- SDK 查询超时、最大代码数和最大日期跨度。
- 数据目录和日志级别。

`config/collection.toml` 存放非敏感采集配置：

- 是否启用调度。
- 证券范围或代码列表。
- K 线周期。
- 批大小和调度时间。
- 实时订阅的固定代码与周期。

仓库只提交 `.env.example` 和 `collection.example.toml`。服务固定监听 `127.0.0.1`，不启用 CORS，不提供公网部署配置。任何密码值都通过日志过滤器移除。

## 8. 错误处理与可观测性

统一错误结构包含稳定错误码、用户可读消息和请求 ID。

- 请求模型或白名单校验失败：422。
- SDK 未安装、未登录、超时后 degraded 或存储未就绪：503。
- SDK 调用超过配置时限：504。
- SDK 明确返回错误或抛出上游异常：502。
- 未分类内部错误：500。

日志记录请求 ID、接口、耗时、任务 ID、批次进度和异常类型。日志不得记录认证请求、密码、完整节点地址或大量行情正文。

## 9. 工程结构

```text
src/amazingdata_service/
  api/
  application/
  core/
  jobs/
  sdk/
  storage/
  main.py
  __main__.py
tests/
  unit/
  integration/
  live/
config/
  collection.example.toml
```

使用 `pyproject.toml` 管理依赖、测试、格式化和静态检查。AmazingData 私有 wheel 通过本地安装命令单独安装，不写入公开依赖源或仓库路径。

## 10. 测试策略

开发遵循 RED-GREEN：先建立失败测试，再做最小实现。

单元测试覆盖：

- 配置解析和敏感值遮蔽。
- 登录主备切换与失败状态。
- K 线字典到统一长表的转换。
- 参数限制和错误映射。
- 订阅队列背压与客户端筛选。
- 采集任务状态转换。

集成测试使用临时目录和真实 DuckDB/Parquet，覆盖去重、原子替换、存储查询、REST API 和 WebSocket；SDK 使用 Fake Gateway，不访问真实网络。

真实账户测试放在 `tests/live` 并使用 `live` 标记，默认测试命令明确排除。运行前必须由操作者提供 `.env` 并显式指定标记。

## 11. 运行与交付

首版使用单 Uvicorn worker。项目提供模块入口，默认启动命令、采集配置和可选真实账户验证命令都会写入 README 和对应可执行模块的文件头注释。

交付验证包括：

- 默认测试套件通过，且证明没有触发真实 SDK。
- Ruff 或等价静态检查通过。
- FastAPI 本地启动后，存活检查、未配置凭据时的就绪检查和 OpenAPI 文档可访问。
- 使用 Fake SDK 验证历史查询、采集、DuckDB 查询和 WebSocket 完整数据流。
- 真实 SDK 只做显式、最小范围的导入和登录验证，不自动拉取全市场数据。
