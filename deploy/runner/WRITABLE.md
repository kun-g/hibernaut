# 多机可写 SDE 节点部署（macOS）

Hibernaut 的 SDE 角色列进 `[runner.sde] roles` 后，它的开发轮派到另一台 Mac 上的可写节点（`python -m runner.worker_service`）：节点在 `hb-*` worktree 里改代码、提交，Run 结束后把新提交打成 git bundle 经 Relay 交回；Hibernaut 把它取回本机任务工作区，由 Hibernaut 推 `hb/*`，评审、PR 交付和审批都在本机；评审或交付打回后的修复轮也是开发轮，同样派到节点。需求见 [`docs/requirements/writable-sde.md`](../../docs/requirements/writable-sde.md)，设计见 [`docs/runner.md`](../../docs/runner.md) §11。**默认关闭**；下面每一步由人在部署机上做，代码合入不会改线上配置，也不会启动服务。

| | 远端只读 Agent 节点（[`REMOTE.md`](REMOTE.md)） | 可写 SDE 节点（本文） |
| :--- | :--- | :--- |
| Hibernaut 配置 | `[runner]` relay + `[executors.remote-claude]` | 同一个 `[runner]` relay + `[runner.sde]` |
| 节点服务、配置、launchd 标签 | `runner.agent_service`、`agent-runner.toml`、`com.hibernaut.runner-agent` | `runner.worker_service`、`worker-runner.toml`、`com.hibernaut.runner-worker` |
| 槽位 | 1 | 可多个 |
| 工作区 | `.readonly/`，跑完即删 | `hb-*` 写 worktree，PR 合并、交付放弃、任务停掉或会话关闭后回收 |
| 工具 | `Read, Grep, Glob` | 再加 `Edit, Write, MultiEdit, NotebookEdit, Bash`（与本机 SDE 同一组，不问人）；文件工具只能动本任务 worktree，`Bash` 与本机 SDE 一样按策略判定，其中的 `git push` 被拦 |
| GitHub 凭据 | 无 | 无：提交以 bundle 交回，由 Hibernaut 推 |
| 节点不在 | 等 `node_wait_seconds` 后失败 | 任务等节点（每 5 分钟重试），不算失败、不发卡 |
| 终端 | headless | headless（Orca 终端以后再做，需求 R10） |

下文 `/Users/YOU`、`mm5` 是占位，实际的机器名、账号、地址只写在各机器自己的配置里，不进仓库。

节点服务和 CLI 跑在节点上现有的用户账号里，与只读节点一样是 launchd 用户服务；不另建账号，不需要 sudo（需求 C1 已删去）。节点上不放任何 GitHub 写凭据（C2）：没有 deploy key、令牌或 SSH 推送地址，`origin` 用只读的 https 地址即可；推 `hb/*` 的只有 Hibernaut 主机（C3）。

## 启用

### 节点（每台 Mac 一次）

1. **两份检出**：

   ```bash
   mkdir -p ~/runner-worker && cd ~/runner-worker
   git clone <仓库地址> src-checkout      # Runner 代码；Python ≥ 3.11，只用标准库
   git clone <仓库地址> hibernaut         # 开发用；hb-* worktree 建在它旁边，只从它的 origin 取，不推
   ```

   确认 CLI 可用（`claude -p 'hi'`，或 `[executors.sde] command` 指向的启动器）。令牌类环境变量不会传给 CLI。

   节点上的提交由 CLI 自己 `git commit`，仓库要有提交身份（worktree 共用这份配置）：

   ```bash
   git -C hibernaut config user.name "hibernaut-node-mm5"
   git -C hibernaut config user.email "hibernaut-node-mm5@users.noreply.github.com"
   ```

2. **Relay 令牌**：在 Hibernaut 主机生成（见下），经已有的安全通道用管道放到节点，权限 0600：`~/.config/hibernaut/runner-mm5.token`。不打印、不进日志。

3. **配置与检查**（不连接 Relay，打印能力后退出；不合格时退出码 2）：

   ```bash
   cp src-checkout/deploy/runner/worker-runner.example.toml worker-runner.toml   # 改 runner_id、路径、relay
   PYTHONPATH=src-checkout/src python3 -m runner.worker_service --config worker-runner.toml --check
   ```

   `[executors.sde]` 须 `interactive = false`；`runner_id` 与 Hibernaut 的 `[runner.nodes.<id>]` 相同。

4. **连接**：同 [`REMOTE.md`](REMOTE.md) 的隧道（第 5、8 步，端口换成 Hub 的 `listen_port`）或直连 TLS。

5. **交给 launchd**：

   ```bash
   cp src-checkout/deploy/runner/com.hibernaut.runner-worker.plist.example ~/Library/LaunchAgents/com.hibernaut.runner-worker.plist   # 改路径
   launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.hibernaut.runner-worker.plist
   ```

### Hibernaut 主机

6. **备份**：`cp hibernaut.toml hibernaut.toml.before-writable-sde`。
7. **令牌**：`umask 077; python3 -c 'import secrets; print(secrets.token_urlsafe(32))' > ~/.config/hibernaut/runner-mm5.token`，每个节点一枚，不与试点、只读节点共用。
8. **配置**（`[runner]` 已是 relay 时只加后两段；没有 CLI agent 要派远端时写 `executors = []`，否则 `[runner]` 会接管那些 agent）：

   <!-- hibernaut.toml -->
   ```toml
   [runner.nodes.mm5]
   token_file = "~/.config/hibernaut/runner-mm5.token"
   address = "127.0.0.1"     # 走 SSH 隧道时 Hub 看到的来源；直连 TLS 写节点的私网地址

   [runner.sde]
   roles = ["sde"]          # 须 interactive = false；项目的 [projects.<p>.delivery] 要 open_pr = true，否则仍在本机开发
   executor = "sde"         # 节点 [executors.<id>] 的名字
   # bash = "policy"（缺省）：节点上的开发轮与本机 SDE 用同一组工具，Bash、Edit、Write 不问人；"defer" 时每条 Bash 都问人
   ```

9. **检查后重启**：`python -m agent_runtime.app.main --config hibernaut.toml --check` 通过后再重启 Hibernaut（`[runner]` 段不热加载）。

## 验证（首单）

发一个小的真实 SDE 任务（改一行文档即可）：

1. Hibernaut 日志与账本：开发轮的 Run 在节点上（`runner_id = mm5`）；节点日志 `run … accepted (executor sde …)`、`ended: succeeded`；Hibernaut 日志 `development turn of … on mm5: hb/… fast-forwarded …`。
2. 使用默认的 `[runner.sde] bash = "policy"`，核对开发轮里的工具调用。通过节点守卫后，`Read`、`Grep`、`Glob`、`Edit`、`Write`、`MultiEdit`、`NotebookEdit`、`Bash` 和交回报告的 `StructuredOutput` 遇到策略判 `defer` 时直接放行，只有判 `block` 的调用被拦。检查本次 Run 的节点日志，正常调用应没有 `call refused on this node`，Hibernaut 也没有这项任务的工具审批卡。
3. 本机任务工作区的 HEAD 是节点的提交（节点上 `git -C <hb-* worktree> rev-parse HEAD` 相同）；评审在本机跑；交付时由 Hibernaut 推，`git ls-remote origin 'hb/*'` 才有该任务分支。
4. PR 从同一条 `hb/*` 分支开，回复里有 `Developed on runner mm5`；合并后回复有 `Runner worktree: reclaimed on mm5`，节点上 `git -C ~/runner-worker/hibernaut worktree list` 不再有它。
5. **断网再连**。在第二个任务开发时断开节点网络，或在节点上执行 `launchctl bootout gui/$(id -u)/com.hibernaut.runner-worker` 停掉服务。确认回复里有 `waiting for a runner node, retry in 300s`，任务等节点，不发卡、不记失败。断网的恢复网络，停服务的在节点上执行 `launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.hibernaut.runner-worker.plist` 启回服务。确认任务在下一次自动重试时（每 5 分钟一次）仍派到 `mm5`。
6. **放弃后回收**。再派一单，等它的第一个开发轮在节点上跑完（或停在审批上），在 Hibernaut 主机上依次调 `hibernaut_close_session`、`hibernaut_abandon_delivery`。确认 Hibernaut 日志有 `[hibernaut] [node-reclaim] reclaimed <work_key> on mm5`，`hibernaut_list_workspaces` 的 `node_workspaces` 里没有它；节点上 `git -C ~/runner-worker/hibernaut worktree list` 不再有它的 `hb-*` 目录，`sqlite3 <state_dir>/runner_workspaces.db "select work_key, status from workspaces"` 里也没有它。节点工作区有没提交的改动时，Hibernaut 主机的项目检出里多一个 `refs/hb-abandoned/mm5/<分支>`（`git for-each-ref refs/hb-abandoned/mm5`）。节点离线时放弃，`node_workspaces` 里它是 `pending`、结果写 `runner_offline`；节点重连后被回收。

## 回退

按影响从小到大，每步都可单独做：

1. **停派远端**：`hibernaut.toml` 删掉 `[runner.sde]`（或恢复 `hibernaut.toml.before-writable-sde`），重启 Hibernaut。SDE 回到本机开发；已在等节点的任务下一次重试时在本机开发（节点上还没交回的提交不会带回）。
2. **断开节点**：节点上 `launchctl bootout gui/$(id -u)/com.hibernaut.runner-worker`。在途 Run 被中断，任务进入等节点。
3. **收回令牌**：删 `[runner.nodes.mm5]` 和两端令牌文件，重启 Hibernaut。
4. **清理节点**：`git -C ~/runner-worker/hibernaut worktree list` 里的 `hb-*` 逐个确认提交已在 Hibernaut 推上去的分支里（`git branch -r --contains` 在 `git fetch` 之后有结果）再 `git worktree remove`。

升级节点时，先更新 Runner 代码，再刷新节点的开发检出，最后重启节点服务。Hibernaut 的自动更新不管节点。

```bash
git -C ~/runner-worker/src-checkout pull
git -C ~/runner-worker/hibernaut fetch origin
launchctl kickstart -k gui/$(id -u)/com.hibernaut.runner-worker
```

新任务工作区从节点开发检出当时的 `origin/main` 创建，节点不会自动刷新这个引用，跳过 `fetch` 就可能从比主控更旧的提交开始。
