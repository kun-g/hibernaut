# ADR-0003：可观测性与遥测底座（`src/telemetry/`）——分服务指标、结构化日志与分级只读观测

- **状态**：Accepted；基础包 `src/telemetry/` 交付后没有服务接入，2026-12-03 删除，接入时从提交 `aa7902d` 恢复
- **日期**：2026-12-01
- **关联范围**：Hibernaut 全仓常驻服务（`agent_runtime`、`switchboard`、`taskboard`、`runner`、`dashboard`、`connectors`）的结构化日志输出、Prometheus `/metrics` 暴露，以及面向远端观测 Agent（如 Regent）的只读查询边界
- **关联决策**：[ADR-0001](0001-cross-project-protocol-schema.md)、[ADR-0002](0002-connector-layer.md)

## 1. 背景（Context）

Hibernaut 已有旁路执行账本（`src/ledger/`）、`runtime_status` 摘要与只读看板（`src/dashboard/`），但仍存在三类观测盲区：

1. **缺少标准时序指标与结构化日志**：各服务输出格式不统一、缺乏 Prometheus `/metrics`，无法直接对接现网 Prometheus + Grafana + Loki 监控栈；
2. **周边基础设施不可见**：Linux 常驻后的 systemd 服务、独立凭据代理、队列积压与僵尸租约无法被远端 Agent 通过受控接口查询，导致排障时不得不登服务器执行 shell；
3. **公共设施重复建设风险**：全仓 10 个独立包互不导入，若没有公共零依赖基础包，各包会重复实现 JSON 日志格式化、脱敏与指标渲染并产生漂移。

## 2. 决策（Decision）

### 2.1 新建零业务依赖基础包 `src/telemetry/`

- 纯 Python 3.11+ 标准库实现，无外部依赖、无业务状态；
- `.importlinter` 强制约束 `telemetry-zero-business-deps`（`telemetry` 严禁导入任何业务包），允许仓内所有服务包单向导入；
- 只收敛三类无状态基础原语：
  1. `telemetry.scrub`：默认脱敏器（拦截 `Authorization`/`Bearer`、GitHub/LLM/Slack 令牌前缀、URL 内嵌口令、配置密钥字段，统一替换为 `[REDACTED]`）与单行长度截断；
  2. `telemetry.logs`：单行 JSON Lines / 本地文本日志格式化器与 `contextvars` 链路上下文绑定；
  3. `telemetry.metrics`：线程安全 Prometheus 文本格式（0.0.4）`Counter` / `Gauge` / `Histogram` 与 `MetricsRegistry`。

### 2.2 结构化日志规范（JSON Lines → Loki）

- 所有常驻服务统一输出单行 UTF-8 JSON 到 `stderr`（本地开发可通过 `HB_LOG_FORMAT=text` 切换可读文本），不自建文件轮转，交由 `systemd journald` / Docker + Alloy/Promtail 推入 Loki；
- 统一字段契约：
  - **必填字段**：`ts`（UTC ISO-8601 毫秒，`Z` 结尾）、`level`、`service`、`event`（小写点分机器事件名，如 `run.finished`）、`msg`（强制脱敏且单行截断，默认 ≤500 字符）；
  - **链路关联字段**（经 `log_context(...)` 自动注入，无则省略）：`inbox_id`、`session_id`、`run_id`、`event_id`、`project_key`；
  - **度量/异常字段**（按需）：`duration_ms`、`err_kind`；
- **Loki 低基数红线**：采集端仅将 `service`、`host`、`level` 设为 Loki Label；高基数字段（`run_id`、`session_id`、`event_id`、`inbox_id`）严禁设为 Label，保留在 JSON 正文内供 LogQL `| json` 过滤；
- **脱敏红线**：默认强制脱敏，绝不向日志输出事件 payload 原文、Prompt 正文或文件全文。

### 2.3 指标分服务暴露（Prometheus Pull 模型）

- 每个独立常驻进程（`hb`、`switchboard`、`taskboard`、`runner` 等）各自暴露自己的 `/metrics` 端点，保留进程内存态指标与 Prometheus 原生 `up` 存活告警语义；
- `src/dashboard/` 保持纯只读聚合定位，不代管其他服务的内存态指标。

### 2.4 面向远端 Agent（如 Regent）的分级只读观测边界

远端 Agent 查询运行状况必须走独立只读鉴权接口（替代 SSH / 裸 Shell），按敏感度分为三级：

| 级别 | 开放策略 | 暴露内容 |
| :--- | :--- | :--- |
| **L0 · 摘要级** | 默认常驻开放 | 全局健康态、白名单服务存活、磁盘/内存水位、队列积压与僵尸租约、失败/挂起计数与首行报错（≤200 字） |
| **L1 · 排障元数据级** | 按 `run_id` / `session_id` / `unit` 点查 | 单次 Run 阶段耗时、退出码、跨转投血缘、工具调用名列表（不含敏感参数值）、systemd 重启状态 |
| **L2 · 脱敏日志尾部** | 显式升级 / 独立只读 Scope（记审计） | 按 `run_id` 或白名单 `unit` 读取经 `scrub` 脱敏的尾部日志（严格限行数与字节上限） |

## 3. 后果（Consequences）

- 全仓日志与指标格式由单一零依赖包锚定，避免多包各自实现导致格式漂移；
- 保持 Hibernaut 纯 Python 标准库零运行时依赖约束；
- 后续各服务可分批渐进接入 `configure_logging()` 与 `/metrics`，无需一次性大改。
