# RaceRPC（飞驿）结构化日志补齐设计（Python + Node）

> 批次 6⑩。对齐 Go 6⑤ slog 已落地的关键链路日志点，补齐 Python logging 与 Node 结构化日志。
> 目标：灰度方案第 8 节就绪度表「结构化日志」行 Go/Python/Node 由 ❌ → ✅，放行 P4 门禁。

## 1. 背景与约束

灰度方案明确：P2（Go）起强制结构化日志，P4（Python/Node）前必须补齐，否则灰度排障不可行。
当前现状（本轮盘点）：
- Java：SLF4J 全链路就绪（标杆）
- Go：6⑤ 已补，server 9 个 slog 日志点 + client 2 个，默认 `io.Discard` 可 `SetLogger` 注入
- Python：`racerpc/` **完全空白**，零 logging 调用
- Node：`server.js` / `client.js` 库代码**零 console**，仅 cmd 有调试性输出

**硬约束**：
- 日志默认静默（默认不输出），可通过注入 logger 打开——对齐 Go `io.Discard` 默认语义，避免测试噪音与生产默认大量输出。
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
- `Server` / `Client` 新增 `self._logger`，默认 `logging.getLogger("rpc")` 且 `NullHandler`（默认静默，防 "No handlers could be found" 警告）。
- `set_logger(logger)` 注入自定义 logger（测试用）。
- 封装 `_log(level, msg, **fields)`：输出形如 `rpc WARN listening addr=127.0.0.1:8080`，字段以 `key=value` 拼接，对齐 slog text handler。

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
- `Server` / `Client` constructor 新增 `this._log = defaultLogger`，默认一个 no-op logger（`{debug,info,warn,error: ()=>{}}`）。
- `setLogger(fn)` 注入：`fn(level, msg, fields)`，库内统一 `this._log('warn', 'listening', {addr})`。
- 默认 no-op 保证测试静默；业务侧注入 `(level, msg, fields) => console.log(JSON.stringify({level, msg, ...fields}))` 即得结构化输出，不引入新依赖。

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

### 默认静默验证（两端各一）
- `test_default_logger_silent`：不注入 logger，跑完整流程，断言无任何输出写到 stderr/stdout

## 6. 风险与权衡

- **Node handler 超时已在批次七补齐**：S9 记录 `rpc handler timeout`。JS 单线程的定时器无法抢占同步 CPU 循环，该超时约束 Promise/异步 handler 的等待时间；CPU 密集逻辑需要移到 `worker_threads` 或独立服务。超时后 inflight 保留到原始 handler 真正结束。
- **默认静默 vs Go io.Discard**：Python 用 NullHandler、Node 用 no-op，语义对齐。测试默认静默验证用例保证不回退。
- **字段命名跨语言一致性**：以 Go 为准，Java SLF4J 字段名不强制对齐（Java 已生产化，改动成本高且无收益）。

## 7. 交付物

- `racerpc-python/racerpc/server.py` + `racerpc-python/racerpc/client.py`：日志门面 + 9+2 点注入
- `racerpc-python/tests/test_logging.py`：8 测试
- `racerpc-node/server/server.js` + `racerpc-node/client/client.js`：日志门面 + 9+2 点注入
- `racerpc-node/test/logging.test.js`：7 测试
- `docs/IntegrationGuide.md`：补 6⑩ 交付记录 + Node handler 超时补齐记录
- `docs/灰度上线方案.md`：就绪度表「结构化日志」行 Go/Python/Node → ✅，第 7 节 checklist 日志项 ✅
