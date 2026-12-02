# 多机可写 SDE 节点部署（macOS）

Hibernaut 的 SDE 角色列进 `[runner.sde] roles` 后，它的开发轮派到另一台 Mac 上的可写节点（`python -m runner.worker_service`）：节点在 `hb-*` worktree 里改代码、提交，Run 结束后把 `hb/*` 分支推到 `origin`；Hibernaut 把这条分支取回本机任务工作区，评审、PR 交付和审批都在本机；评审或交付打回后的修复轮也是开发轮，同样派到节点。需求见 [`docs/requirements/writable-sde.md`](../../docs/requirements/writable-sde.md)，设计见 [`docs/runner.md`](../../docs/runner.md) §11。**默认关闭**；下面每一步由人在部署机上做，代码合入不会改线上配置，也不会启动服务。

| | 远端只读 Agent 节点（[`REMOTE.md`](REMOTE.md)） | 可写 SDE 节点（本文） |
| :--- | :--- | :--- |
| Hibernaut 配置 | `[runner]` relay + `[executors.remote-claude]` | 同一个 `[runner]` relay + `[runner.sde]` |
| 节点服务、配置、launchd 标签 | `runner.agent_service`、`agent-runner.toml`、`com.hibernaut.runner-agent` | `runner.worker_service`、`worker-runner.toml`、`com.hibernaut.runner-worker` |
| 槽位 | 1 | 可多个 |
| 工作区 | `.readonly/`，跑完即删 | `hb-*` 写 worktree，PR 合并后回收 |
| 工具 | `Read, Grep, Glob` | 再加 `Edit, Write, MultiEdit, Bash`；文件工具只能动本任务 worktree，`Bash` 里的 `git push` 被拦 |
| 节点不在 | 等 `node_wait_seconds` 后失败 | 任务等节点（每 5 分钟重试），不算失败、不发卡 |
| 终端 | headless | headless（Orca 终端以后再做，需求 R10） |

下文 `/Users/YOU`、`mm5` 是占位，实际的机器名、账号、地址只写在各机器自己的配置里，不进仓库。

## 启用前提（需求 C1–C3）

就位之前保持 `[runner.sde] bash = "defer"`：节点上每次 `Bash` 都发卡问人。

1. **专用 macOS 账号**（非管理员，需要管理员建）。节点服务和 CLI 都在这个账号里跑；账号里只放 CLI 自己的登录、Relay 令牌和下面第 2 步的推送凭据，不放云服务、飞书等凭据，也不放能登录 Hibernaut 主机的 SSH 私钥。账号须保持图形登录（launchd 用户服务与 CLI 钥匙串登录依赖它）。CLI 的文件工具只能动任务 worktree，但 `Bash` 能读到本账号里的 Relay 令牌和推送凭据，所以 `bash = "defer"` 时每条命令先经人看过。
2. **只能推 `hb/*` 的凭据**：一把只给这个仓库的 deploy key（勾选写权限）或细粒度令牌，放在专用账号里，`git push origin hb/x` 能推。仓库侧由第 3 步的 ruleset 挡住其他分支。
3. **GitHub ruleset**（仓库 Settings → Rules，需要仓库管理员）：一条规则对「全部分支，排除 `hb/**`」限制创建、更新、删除并禁止强推，bypass 只放仓库管理员（和交付用的账号），不放节点的 deploy key；另一条对 `hb/**` 禁止强推。验证：用节点凭据 `git push origin HEAD:main`、`git push origin HEAD:refs/heads/other` 都被拒，`git push --force origin hb/x` 被拒，`git push origin hb/x` 能推。

三项都验证过后，`Bash` 仍能读到同账号里的令牌和推送凭据；要改 `bash = "policy"`，还要把节点服务和 CLI 分到两个账号（未做，需求文档「按默认定」）。在那之前保持 `defer`。

## 启用

### 节点（每台 Mac 一次）

1. **两份检出**（在专用账号里）：

   ```bash
   mkdir -p ~/runner-worker && cd ~/runner-worker
   git clone <仓库地址> src-checkout      # Runner 代码；Python ≥ 3.11，只用标准库
   git clone <仓库地址> hibernaut         # 开发用；hb-* worktree 建在它旁边，push 用它的 origin
   ```

   在该账号里登录 CLI，确认 `claude -p 'hi'` 可用。令牌类环境变量不会传给 CLI。

   节点上的提交由 CLI 自己 `git commit`，仓库要有提交身份（worktree 共用这份配置）：

   ```bash
   git -C hibernaut config user.name "hibernaut-node-mm5"
   git -C hibernaut config user.email "<只能推 hb/* 的那个身份的邮箱>"
   ```

2. **Relay 令牌**：在 Hibernaut 主机生成（见下），经已有的安全通道放到节点，属主为该账号、权限 0600：`~/.config/hibernaut/runner-mm5.token`。不打印、不进日志。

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
   bash = "defer"
   ```

9. **检查后重启**：`python -m agent_runtime.app.main --config hibernaut.toml --check` 通过后再重启 Hibernaut（`[runner]` 段不热加载）。

## 验证（首单）

发一个小的真实 SDE 任务（改一行文档即可）：

1. Hibernaut 日志与账本：开发轮的 Run 在节点上（`runner_id = mm5`）；节点日志 `run … accepted (executor sde …)`、`ended: succeeded`。
2. `bash = "defer"` 时每次 `Bash` 收到一张卡，卡里写明节点和命令；批准后同一会话继续。
3. `git ls-remote origin 'hb/*'` 有该任务分支；本机任务工作区的 HEAD 与它相同；评审在本机跑。
4. PR 从同一条 `hb/*` 分支开，回复里有 `Developed on runner mm5`；合并后回复有 `Runner worktree: reclaimed on mm5`，节点上 `git -C ~/runner-worker/hibernaut worktree list` 不再有它。
5. **断网再连**：第二个任务开发中关掉节点网络。任务停在等节点（回复里是 `waiting for a runner node, retry in 300s`，没有卡、没有失败）；恢复网络后 5 分钟内自动接着做，仍在 `mm5` 上。

## 回退

按影响从小到大，每步都可单独做：

1. **停派远端**：`hibernaut.toml` 删掉 `[runner.sde]`（或恢复 `hibernaut.toml.before-writable-sde`），重启 Hibernaut。SDE 回到本机开发；已在等节点的任务下一次重试时在本机开发（节点上未推送的提交不会带回）。
2. **断开节点**：节点上 `launchctl bootout gui/$(id -u)/com.hibernaut.runner-worker`。在途 Run 被中断，任务进入等节点。
3. **收回令牌**：删 `[runner.nodes.mm5]` 和两端令牌文件，重启 Hibernaut。
4. **收回推送**：GitHub 上删 deploy key / 令牌；ruleset 可保留。
5. **清理节点**：`git -C ~/runner-worker/hibernaut worktree list` 里的 `hb-*` 逐个确认已推送后 `git worktree remove`；`git push origin --delete hb/<分支>` 只删已合并的。

升级节点：`git -C ~/runner-worker/src-checkout pull` 后 `launchctl kickstart -k gui/$(id -u)/com.hibernaut.runner-worker`；Hibernaut 的自动更新不管节点。
