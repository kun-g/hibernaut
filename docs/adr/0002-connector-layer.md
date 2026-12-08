# ADR-0002：连接器层（`src/connectors/`）——薄连接器、PDP/PEP 二分与渐进收口

- **状态**：Accepted
- **日期**：2026-12-01
- **关联范围**：Hibernaut 接入的外部系统（GitHub、飞书、Google Drive、Dokploy、SCYS、GitLab）的凭据隔离、协议适配、原子工具暴露与调用授权；手动运行的 Claude Code / Codex 对同一批工具的直接使用
- **关联决策**：[ADR-0001](0001-cross-project-protocol-schema.md)（契约采用 JSON Schema Draft 2020-12）

## 1. 背景（Context）

Hibernaut 已接入 6 个外部系统，凭据代理、权限校验与工具暴露分散在四处：

| 位置 | 内容 |
| :--- | :--- |
| `switchboard/github_app_broker.py` | GitHub App 安装令牌签发方 |
| `agent_runtime/adapters/credential_proxy/` | Drive 队列代理、Dokploy 代理、GitLab 合并代理、Codex OAuth 所有方客户端 |
| `agent_runtime/adapters/host_mcp.py` | 本机 SCYS 只读 MCP 的 Broker、Unix socket 与审批终端 |
| `agent_runtime/app/*_tools.py` | Steward 运维、建仓、`release_tag` 等组合工具 |

问题：

1. 每接一个系统都重新决定「密钥放哪、谁判权限、工具长什么样」，同一类安全不变量（零真实密钥、逐次授权、只回摘要）各写一遍；
2. 通用部分（Unix socket 行协议、MCP stdio、凭据所有方客户端、审批终端）与 HB 业务（Inbox、会话、配置）交织，手动 Claude Code / Codex 无法脱离 HB 使用；
3. 「谁决定能不能调」与「谁在边界上拦截」没有分开：`PermissionPort` 既是业务审批，又被当作唯一的拦截点。

## 2. 决策（Decision）

### 2.1 薄连接器定位

连接器是同仓独立包 `src/connectors/`，只做四件事：

1. **凭据隔离**：真实凭据只在连接器（或它委托的所有方进程，如 Codex daemon）手里，调用方只拿到结果；
2. **协议适配**：把单个外部系统的协议（HTTP、OAuth 所有方的控制协议等）收敛为原子工具；
3. **单系统原子工具**：一个工具只对一个外部系统做一件事，经 MCP stdio 或本机 Unix socket（一行 JSON 一问一答）暴露；
4. **不可绕过的物理硬白名单（PEP）**：连接器代码里写死的服务、工具与参数形状（`connectors.host.SERVICES`），任何策略、Grant 或调用方都放不宽。

连接器**零业务依赖**：纯 Python 3.11+ 标准库，不认识 Inbox、会话、项目或审批卡，可脱离 HB 被手动 Claude Code / Codex 直接使用（`python -m connectors ...`）。由 `.importlinter` 双向守护：

- `connectors-zero-business-deps`：`connectors` 不得导入 `agent_runtime`、`switchboard`、`taskboard`、`runner`、`ledger`、`ccpeer`、`dashboard`、`memory_hub`、`collaboration`；
- `business-packages-no-connectors`：上述业务包（`agent_runtime` 除外）不得导入 `connectors`；
- `runtime-connectors-via-adapters`：`agent_runtime` 里只有 `adapters/` 接线层直接导入 `connectors`，`core/`、`engine/`、`app/` 不得直接导入。

### 2.2 与 Switchboard 正交

| | Switchboard | 连接器 |
| :--- | :--- | :--- |
| 方向 | 被动入站：外部事件 → 验签、去重、归一为 `CanonicalEvent` → 路由；统一出站投递 | 主动调用：调用方 → 原子工具 → 外部系统 → 结果 |
| 状态 | 事件、投递日志、Relay 连接 | 无业务状态；只有凭据、限流截止时间与 nonce 窗口 |
| 触发者 | 外部平台 | Agent / 人（经 MCP 客户端） |

两者互不导入。同一外部系统可以同时有 Switchboard 入站适配器（收事件）和连接器（调接口），例如 GitHub。

### 2.3 双层权限模型：PDP vs. PEP

- **PDP（Policy Decision Point）= 控制面的 `PermissionPort`**：持有业务上下文（哪个 Inbox、哪个会话、哪个项目、是否需要人批准），返回 `allow / block / defer`，在 `allow` 时可为**这一次调用**签发短期 Grant。
- **PEP（Policy Enforcement Point）= 连接器 Guard**：不判断业务，只核对：
  1. **OS `uid`**：socket 与 profile 在属主专用（0700）目录里，profile grant 文件 0600，其他用户进不来；
  2. **Grant**（启用时）：签名、有效期、服务、工具、参数哈希与 nonce 全部吻合才放行；
  3. **硬白名单**：服务、工具、参数形状不在连接器代码里即拒绝；
  4. **策略回调**：连接器接受任意结构上满足 `connectors.guard.Policy`（`check(tool_name, args) -> .action`）的对象。HB 传入自己的 `PermissionPort`（`AutoModePermissionAdapter`）；脱离 HB 时用 `connectors.guard.Allowlist`。

PDP 可以放宽或收紧业务许可，但永远放不宽 PEP 的硬白名单；PEP 拦截不依赖 PDP 正确。

### 2.4 无状态短时签名 Grant（Q1-A）

`connectors/grant.py`：本机共享密钥（≥ 32 字节，属主专用 0600 文件，`new_key()` / `load_key()`）上的 HMAC-SHA256。

- **线格式**：`v1.<base64url(claims JSON)>.<base64url(HMAC-SHA256(key, "v1." + 前一段))>`，无填充；
- **claims**：`v`、`service_id`、`tool_name`、`args_sha256`、`iat`、`exp`、`nonce`，契约见 [`schemas/connectors/v1/grant.schema.json`](../../schemas/connectors/v1/grant.schema.json)；
- **`args_sha256`**：参数按排序键、`,`/`:` 分隔、UTF-8、禁止 NaN/Infinity 序列化后的 SHA-256，签发方与连接器对同一字节求哈希；
- **TTL**：默认 60 秒；验签方拒绝 `exp - iat` 超过 `max_ttl`、`iat` 在未来（容差 5 秒）的 Grant；
- **验签顺序**：先常量时间比较签名，签名不对时不解析正文；之后依次检查过期、TTL、服务、工具、参数哈希，最后在内存 nonce 窗口里登记（已见过即 `replayed`）。拒绝原因只有固定词汇（`malformed`、`signature`、`expired`、`ttl`、`service`、`tool`、`arguments`、`replayed`）；
- **无状态**：签发方不记账；验签方只保存未过期的 nonce，过期即清除，窗口大小以 `max_ttl` 为界。进程重启会清空窗口，重启前签发且未过期的 Grant 至多在剩余 TTL 内可再用一次——这是选定无状态方案的已知代价，用短 TTL 限制。

`HostBroker(..., grants=GrantVerifier(key))` 启用后，每次 `call` 请求须带 `call_grant`；只做询问、不执行工具的 `claude-confirm` 不需要。HB 当前尚未由 PDP 签发 Grant，所以 HB 接线层不启用它，行为与此前一致。

### 2.5 审计回执

连接器对每个请求写一条回执，契约见 [`schemas/connectors/v1/receipt.schema.json`](../../schemas/connectors/v1/receipt.schema.json)：`operation`（`call` / `confirm`）、`service_id`、`tool_name`、`args_sha256`（与 Grant 同算法，可与 Grant 对账）、`outcome`（`ok`、`approved`、`denied`、`refused`、`rate_limited`、`upstream_error`、`unavailable`）、固定词汇的 `reason`、`result_sha256`、`grant_nonce` 与 `duration_ms`。**回执只有哈希**：参数原文与上游内容都不进入回执。Host 连接器默认把回执以 `connector-receipt <JSON>` 一行写到 stderr；嵌入方可传 `audit=` 回调改写去处（如 Ledger 的 `AuditRecord`）。

### 2.6 双层工具模型

- **原子工具**（连接器）：单系统、单动作、参数形状固定，例如 SCYS `contentSearch`；
- **组合工作流**（`agent_runtime`）：跨系统、带业务上下文的流程，例如 `release_tag`（打 tag → 部署 → 交给测试角色）、一句话建仓。它们留在 `agent_runtime`，经 `PermissionPort` 判定后调用原子工具，不进入连接器。

### 2.7 演进规则（渐进收口）

1. **新接外部系统一律走 `src/connectors/`**：凭据隔离、协议适配与原子工具写在连接器里，HB 只在 `agent_runtime/adapters/` 写薄桥接；
2. **旧代理按需迁移**：只有在改动它们时才评估迁移，迁移须保持现有 CLI、配置与测试不变；
3. **首个样板（Q2-A）只抽离 `HostBroker` 与 SCYS**；生产在用的 GitHub App 签发方（`switchboard/github_app_broker.py`）、Dokploy 代理（`credential_proxy/dokploy.py`）、Drive 代理（`credential_proxy/gdrive_queue.py`）与 GitLab 合并代理（`credential_proxy/gitlab_merge.py`）**本次不动**；
4. 契约破坏性变更升级 `schemas/connectors/v2/`（ADR-0001 的演化规则）。

## 3. 首个样板的落地（HostBroker + SCYS）

| 模块 | 内容 |
| :--- | :--- |
| `connectors/grant.py` | Grant 签发与验签、密钥文件 |
| `connectors/guard.py` | `Policy` 结构协议、`Allowlist`、`Service` 硬白名单条目、`ArgumentRefused` |
| `connectors/transport.py` | Unix socket 行协议（`line_server` / `ask`）、MCP stdio 服务端（`serve_stdio`）、私密文件读取 |
| `connectors/websocket.py` | 本机控制 socket 用的 WebSocket 客户端（只含客户端一半） |
| `connectors/scys.py` | SCYS 服务定义（上游全部只读工具，schema 钉在 `scys_tools.json`；写工具列在 `WRITES` 不放行）与 Codex OAuth 所有方客户端 |
| `connectors/gmail.py` | 第二个服务 Gmail，只读。搜索仅返回元数据，读取正文受连接器内的发件人域名硬白名单约束。 |
| `connectors/host.py` | 通用 `HostBroker`（PEP）、profile 登记与撤销、`serving` / `serve`、stdio 入口与 Claude 审批工具 |
| `connectors/confirm.py` | 前台终端逐次确认（一次性确认码、40 秒超时） |
| `connectors/receipt.py` | 审计回执 |
| `connectors/__main__.py` | 独立 CLI：`python -m connectors register|serve|entry|connect|claude-permission|revoke` |

HB 侧保留薄桥接：`agent_runtime/adapters/host_mcp.py`（HB 的启动命令、登记名 `hb_scys`、以 `AutoModePermissionAdapter` 作 PDP）、`agent_runtime/adapters/credential_proxy/codex_mcp.py`（旧名转出）与 `agent_runtime/app/host_mcp.py`（`python -m agent_runtime.app.main host-mcp ...` CLI）。`[runtime] host_mcp_profile` 与已登记的客户端入口不变；`executor_cli/tool_socket.py` 的 Unix socket 行协议改为复用 `connectors.transport`。

## 4. 后果与权衡（Consequences）

### 正面收益
- 安全不变量（uid 边界、硬白名单、逐次 Grant、只回摘要的回执）在一处实现、一处测试；
- 连接器可脱离 HB 被手动 Claude Code / Codex 使用，HB 只是它的一个调用方；
- PDP 与 PEP 分开，业务审批出错时硬白名单仍兜底。

### 已知代价与缓解措施
- **WebSocket 客户端重复**：`runner.transport.ws_protocol` 与 `connectors.websocket` 各有一份——两个零业务依赖包互不能导入，连接器只保留客户端一半；
- **nonce 窗口在内存**：重启后在剩余 TTL 内可重放，靠短 TTL 限制；需要跨进程防重放时再引入持久窗口；
- **共享密钥**：签发方与连接器同机共享对称密钥，密钥文件须属主专用；跨机签发时改为非对称签名并升级 `v2/`。
