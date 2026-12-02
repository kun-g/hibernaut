# Runner v2.0：总控台 × 自治执行节点（N0 + N1–N3）

这份文档定义了 Hibernaut v2.0「总控台 × 自治执行节点」的职责边界与配置方式，作为 `#217`（`[runner.sde]` 瘦开发节点）的演进形态。默认关闭，不配置 `[runner.autonomous]` 时不改变现有行为。

## 架构边界（N0–N3）

- **N0 · 执行归属**：完整 Agent（`SDEExecutor` + `Reviewer` + `PRDelivery` + `Orca` 终端或 headless CLI）直接在执行节点本地运行；总控台只负责外部接入、按 `work_key` 硬亲和派发、权限审批转发（`PermissionPort`）、挂起检查点存盘与统一账本（`RunLedger` / `Outbox`）。不再需要在总控建镜像 worktree 或经 `origin` 来回同步 `hb/*`。
- **N1-A · 挂起审批检查点**：节点返回 `Suspend` 时立即释放本地并发槽位，并把 `session_checkpoint` JSON 回传总控存盘（封装在 `AutonomousCheckpoint` 中，绑定原 `runner_id`）；人工批准后，总控把批准事件与原 `inner_checkpoint` 带回原节点续跑。
- **N2-A · PRDelivery 归属**：节点负责推分支、开 PR、检查 CI 和合并。启动开发（`sde.launch`）、开 PR（`delivery.open_pr`）和合并（`delivery.merge`）按主控权限策略处理，远端节点通过 Relay 请求授权。节点上的开发 CLI 沿用本机 SDE 的 Bash 权限，CLI 内的 Bash 命令不会逐条向主控申请批准。
- **N3-A · 三机平权**：配置 `include_host_node = true` 时，主控本机以 `AutonomousNodeDaemon` 身份注册进同一个 `RunnerRelayHub`（共享 `NodeRegistry`、`WorkspaceAffinityStore` 与 `RunnerRouter`），与 Mac Mini、MBP 三机平权调度。

## 总控台配置（`hibernaut.toml`）

```toml
[runner]
enabled = true
mode = "relay"
listen_host = "100.64.0.10"
listen_port = 8780
runner_id = "host"
tls_cert_file = "./secrets/relay-cert.pem"
tls_key_file = "./secrets/relay-key.pem"

[runner.nodes.mm5-auto]
address = "100.64.0.11"
token_file = "./secrets/mm5-auto.token"

[runner.autonomous]
roles = ["sde"]
timeout_seconds = 3600
node_wait_retry_seconds = 300
include_host_node = true   # N3-A: 本机与远端节点三机平权
```

- 自治角色须为 SDE。评审由 SDE 在节点内调用。切换时，已经挂起的主控会话继续使用主控工作区，有旧开发节点归属的会话继续使用该节点。
- 同一个 role 不能同时出现在 `[runner.sde].roles` 与 `[runner.autonomous].roles`。
- 与 `[runner.sde]` 不同，`[runner.autonomous].roles` 允许 `interactive = true`（节点原生运行 Orca 可见终端）。

## 节点端启动（Mac Mini / MBP）

参考 `deploy/runner/autonomous-node.example.toml`：

```bash
python -m agent_runtime.app.autonomous_node --config autonomous-node.toml --check
python -m agent_runtime.app.autonomous_node --config autonomous-node.toml
```
