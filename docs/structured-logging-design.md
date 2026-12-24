# RaceRPC（飞驿）结构化日志补齐与生产默认值

> 对齐 Go slog 与 Python / Node 的关键链路日志点，并将三端默认值收敛为生产可用的 stderr WARN 输出。
> 目标：连接失败、重连、协议错误、handler panic 和过载拒绝在未注入 logger 时也可见。

## 1. 背景与约束

灰度方案明确：P2（Go）起强制结构化日志，P4（Python/Node）前必须补齐，否则灰度排障不可行。
当前现状（本轮盘点）：
- Java：SLF4J 全链路就绪（标杆）
- Go：server 9 个 slog 日志点 + client 2 个，默认 WARN 写 stderr，`SetLogger` 可替换
- Python：`racerpc.logging.StructuredLogger` 默认 WARN 写 stderr，`set_logger` 可替换
- Node：`logging.createLogger` 默认 WARN 写 stderr，`setLogger` 可替换

**硬约束**：
- 默认输出 WARN 及以上事件，避免正常 INFO 流量造成日志洪水，同时保留故障排障能力。
- `RACERPC_LOG_LEVEL` 支持 debug / info / warn / error / off，三端语义一致。
- 结构化：Python 用标准库 `logging`（key=value 风格 formatter，对齐 Go slog text handler），Node 用 JSON 序列化字段（对齐 slog JSON handler 语义，不引入 pino/winston 新依赖）。
- 字段命名对齐 Go：`addr` / `requestId` / `inflight` / `err` / `service` / `method` / `dialTimeout` 等。
- 不改变现有控制流，仅在既有关键节点追加日志调用。

## 2. 对齐的日志点清单（Go 已有 → Python/Node 复刻）

### Server 侧（9 点）
| # | 级别 | 事件 | 字段 |
|---|---|---|---|
| S1 | INFO | listening | addr |
| S2 | ERROR | listen failed | addr, err |
| S3 | INFO | shutdown: draining started | addr, inflight |
| S4 | INFO | shutdown: done | addr, drained, inflight |
| S5 | WARN | conn read error | addr, err |
| S6 | WARN | reject: draining | requestId |
| S7 | WARN | reject: inflight full | requestId, inflight |
| S8 | WARN | handler panic | requestId, panic |
| S9 | WARN | handler timeout | service, method, timeout |

### Client 侧（2 点）
| # | 级别 | 事件 | 字段 |
|---|---|---|---|
| C1 | WARN | dial failed | addr, err, dialTimeout |
| C2 | INFO | connected | addr |

## 3. Python 设计

### 3.1 日志门面
- `Server` / `Client` 使用 `racerpc.logging.default_logger()`，默认 WARN 写 stderr。
- `set_logger(logger)` 注入自定义 logger（测试用）。
- 封装 `_log(level, msg, **fields)`，默认 logger 输出单行 JSON，字段与 Go / Node 对齐。

### 3.2 注入点（server.py 行号为当前状态）
- `start()`（281）：S1 listening
- `start()` listen 异常：S2 listen failed（当前无 try，需补）
- `shutdown()`（254）：S3 draining started / S4 done
- `_serve` recv OSError（329）：S5 conn read error
- `_dispatch_unary` draining 分支（390）：S6 reject draining
- `_dispatch_unary` inflight full（395）：S7 reject inflight full
- `_handle_unary_async` handler 异常（_run 的 except）：S8 handler panic
- `_handle_unary_async` timed_out（485）：S9 handler timeout

### 3.3 Client 侧（racerpc/client.py，本轮一并补）
- 连接建立失败：C1 dial failed
- 连接建立成功：C2 connected

## 4. Node 设计

### 4.1 日志门面
- `Server` / `Client` constructor 使用 `defaultLogger`，默认 WARN 写 stderr。
- `setLogger(fn)` 注入：`fn(level, msg, fields)`，库内统一 `this._log('warn', 'listening', {addr})`。
- `createLogger({level, stream})` 可生成自定义 logger；业务侧仍可注入 `(level, msg, fields)` 接入现有日志平台。

### 4.2 注入点（server.js / client.js）
Server：
- `start` listen 回调（94）：S1 listening
- `start` error（93）：S2 listen failed
- `shutdown`（69）：S3 / S4
- `_serve` sock error（133）：S5 conn read error
- `_handleUnary` draining（151）：S6
- `_handleUnary` inflight full（160）：S7
- `_handleUnary` handler catch：S8 handler panic
- `_handleUnary` handler timeout：S9 handler timeout（service、method、requestId、timeout）

Client：
- `_connect` / `_scheduleReconnect` error（45/213）：C1 dial failed
- `_scheduleReconnect` connect 成功（204）：C2 connected

## 5. TDD 计划

### Python（racerpc-python/tests/test_logging.py）
- `test_server_listening_log`：注入捕获 logger，start 后断言收到 `listening` 含 addr
- `test_server_reject_draining_log`：shutdown 后发请求，断言 `reject: draining`
- `test_server_reject_inflight_full_log`：max_inflight=1，并发 2 请求，断言 `reject: inflight full`
- `test_server_handler_panic_log`：handler 抛异常，断言 `handler panic`
- `test_server_handler_timeout_log`：慢 handler + 短超时，断言 `handler timeout`
- `test_server_shutdown_logs`：shutdown 断言 draining started + done
- `test_client_dial_failed_log`：连不存在的端口，断言 `dial failed`
- `test_client_connected_log`：正常连接，断言 `connected`

### Node（racerpc-node/test/logging.test.js；handler timeout 日志由 backpressure.test.js 覆盖）
- `server listening log`
- `server reject draining log`
- `server reject inflight full log`
- `server handler panic log`
- `server handler timeout log`（位于 `racerpc-node/test/backpressure.test.js`）
- `server shutdown logs`
- `client dial failed log`
- `client connected log`

### 默认输出验证
- 默认 WARN 过滤 INFO 并输出连接失败。
- `off` 关闭内置 logger。
- `RACERPC_LOG_LEVEL` 控制阈值。

## 6. 风险与权衡

- **Node handler 超时已在批次七补齐**：S9 记录 `rpc handler timeout`。JS 单线程的定时器无法抢占同步 CPU 循环，该超时约束 Promise/异步 handler 的等待时间；CPU 密集逻辑需要移到 `worker_threads` 或独立服务。超时后 inflight 保留到原始 handler 真正结束。
- **默认 WARN**：三端只输出 WARN 及以上事件，INFO 需要显式开启，兼顾可排障与低噪音。
- **字段命名跨语言一致性**：以 Go 为准，Java SLF4J 字段名不强制对齐（Java 已生产化，改动成本高且无收益）。

## 7. 交付物

- `racerpc-python/racerpc/server.py` + `racerpc-python/racerpc/client.py`：日志门面 + 9+2 点注入
- `racerpc-python/tests/test_logging.py`：8 测试
- `racerpc-node/server/server.js` + `racerpc-node/client/client.js`：日志门面 + 9+2 点注入
- `racerpc-node/test/logging.test.js`：7 测试
- `docs/IntegrationGuide.md`：补 6⑩ 交付记录 + Node handler 超时补齐记录
- `docs/灰度上线方案.md`：就绪度表「结构化日志」行 Go/Python/Node → ✅，第 7 节 checklist 日志项 ✅
