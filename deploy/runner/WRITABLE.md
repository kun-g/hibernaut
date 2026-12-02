# 多机可写 SDE 开发节点部署指南（MBP + Mac Mini）

把 MacBook Pro、Mac Mini 等 macOS 机器接入 Hibernaut 主控，作为**可写、多槽、可开 Orca 可见终端**的 SDE 执行节点（`python -m runner.worker_service`）。设计见 [`docs/runner.md`](../../docs/runner.md) §11。

## 1. 与只读节点（`runner.agent_service`）的区别

| 能力 | `runner.agent_service`（只读查询） | `runner.worker_service`（可写 SDE 开发） |
| :--- | :--- | :--- |
| 并发槽位 | 固定 `max_concurrent = 1` | 多槽（如 Mac Mini 2–3、MBP 2） |
| 工作区 | 仅 `<root>/.readonly/` 跑完即删 | 持久化 `hb-*` 写 worktree，按 §6 三道保险回收 |
| 工具 | `Read, Grep, Glob` | `Read, Grep, Glob, Edit, Write, MultiEdit, Bash` |
| 节点守卫 | `workspace_read_refusal` | `workspace_write_refusal`：文件工具限本次 `hb-*` 内且不碰 `.git`；`Bash` 不许 push / 合并 PR / `gh api`，其余交主控 `PermissionPort` |
| 可见终端 | 无 | `interactive_surface = "orca"` 时在节点开 Orca 终端（可看、可关，不能键入接管） |
| 代码回流 | 无 | Run 成功后节点自己推受限的 `hb/*` 分支（不推 `main`、不强推、不推脏树），主控拿到分支与 `HEAD` |

## 2. 节点配置（每台 Mac 一次）

1. 在节点上建 0600、至少 32 个字符的令牌文件，并在主控 `hibernaut.toml` 登记 `[runner.nodes.<runner_id>]`（`token_file` 与 `address`）。
2. 复制 [`worker-runner.example.toml`](worker-runner.example.toml) 为 `worker-runner.toml`，改 `runner_id`、`checkout_path`、`command` 与 `relay.url`。`[executors.<名字>]` 的名字要与主控 `[runner] sde_roles` 里的角色名一致（例如 `sde`），并且不要与只读节点的执行器同名。
3. 要开 Orca 终端时 `worktree_backend` 与 `interactive_surface` 都写 `"orca"`，并确认节点上 `orca` 在 `PATH` 里、已登记该仓库；不开则两项写 `"git"` / `"none"`，执行器写 `interactive = false`。
4. 给节点上的检出配置只能推 `hb/*` 的凭据（配合 GitHub Branch Ruleset：允许 `hb/*`，禁止推 `main` 与强推）。
5. 启动：

   ```bash
   python3 -m runner.worker_service --config /path/to/worker-runner.toml
   ```

## 3. 主控配置

在 `hibernaut.toml` 的 relay `[runner]` 段加上 `sde_roles = ["sde"]`，并给该角色写 `max_concurrency`（它不占本机槽）。默认不写时 SDE 仍在本机执行。远端 Run 不走本机 SDE 的评审与 `PRDelivery`：结果消息首行给出节点、分支与 `HEAD`。主控角色的 `interactive`（默认 `true`）决定是否要求节点开 Orca 终端；节点不能开时 Run 被拒（`config_error`），不会降级为后台执行。

## 4. 合盖与亲和

- 某个 `work_key` 的 `hb-*` worktree 建在哪台机上，后续开发与返工轮就留在哪台机上，不跨机分叉。
- 该机离线（如 MBP 合盖）超过 `node_wait_seconds` 时，任务挂起并发出审批请求；开盖重连后批准即在原机按原任务续跑，拒绝则停止，工作区留在原机。
