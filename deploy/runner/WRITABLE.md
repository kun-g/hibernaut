# 多机可写 SDE 开发节点部署指南（MBP + Mac Mini）

> 状态：控制面还没有接入可写节点（`[runner]` 与组装根都不构造 `RemoteSDEExecutor`），按本文部署后 Hibernaut 也不会派发。已知差距见 [`docs/runner.md`](../../docs/runner.md) §11。

本文档说明如何把你的 MacBook Pro 与 Mac Mini 接入 Hibernaut 主控集群，作为**可写、多槽、支持 Orca 可见终端**的软件开发执行节点（`python -m runner.worker_service`）。

## 1. 与只读节点（`runner.agent_service`）的区别

| 能力 | `runner.agent_service`（只读查询） | `runner.worker_service`（可写 SDE 开发） |
| :--- | :--- | :--- |
| 并发槽位 | 固定 `max_concurrent = 1` | 支持多槽（如 Mac Mini `2–3`、MBP `2`） |
| 工作区 | 仅 `<root>/.readonly/` 跑完即删 | 持久化 `hb-*` 写 worktree + 三道保险安全回收 |
| 工具白名单 | `Read, Grep, Glob` | `Read, Grep, Glob, Edit, Write, MultiEdit, Bash` |
| 安全守卫 | `workspace_read_refusal` | `workspace_write_refusal`（文件锁死 `hb-*`、`Bash` 走主控 `PermissionPort`） |
| 可见终端 | 仅 headless | `interactive_surface = "orca"` 时在目标机的 Orca 终端里跑 CLI；CLI 以 `-p` 运行、输出写文件，终端里看不到内容，也不能接管 |
| 代码回流 | 无写操作 | 开发提交后推送受限 `hb/*` 分支（禁推 `main`、禁强推）；`RemoteSDEExecutor` 只把分支交给可选回调，不经 `SDEExecutor` 评审，也不开 PR |

## 2. 节点配置步骤（每台 Mac 重复一次）

1. 在目标机器（Mac Mini / MBP）签发独立的 0600 节点令牌文件（至少 32 字符），并在主控 `hibernaut.toml` 的 `[runner.nodes.<runner_id>]` 登记；
2. 复制 `deploy/runner/worker-runner.example.toml` 为 `worker-runner.toml`，修改 `runner_id`（如 `mac-mini` / `my-mbp`）、`checkout_path`、`command` 与 `relay.url`；
3. 为目标机器的 Git 仓库配置受限推送凭据（配合 GitHub Branch Ruleset：允许推 `hb/*`，禁止推 `main` 与强推）；
4. 启动节点服务：
   ```bash
   python3 -m runner.worker_service --config /path/to/worker-runner.toml
   ```

## 3. 合盖与亲和行为

- 某个 `work_key` 在哪台机上建了 `hb-*` 写 worktree，后续开发与返工轮就硬亲和留在哪台机上，绝不跨机分叉；
- 若 MBP 合盖离线，`RemoteSDEExecutor` 对已绑定到 MBP 的写任务返回 `Suspend`（给人发审批），不换节点；开盖重连后由人批准或重放才会再派发。
