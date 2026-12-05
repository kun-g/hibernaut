# Runner 自治执行节点

每台机器启动一个节点进程。**节点只管声明「我有什么环境和安全上限」，主控只管按任务需求派活；除非有真实的安全、凭据、环境或资源隔离理由，否则不要给机器贴固定的“工种名牌”。**

节点向主控注册项目、执行器 ID、终端能力与并发槽位，主控按任务需求派发。主控本机启用 `include_host_node = true` 后注册到同一个 Relay，与 Mac Mini、MBP 共用调度、权限和回执机制。省略 `[runner.autonomous]` 即关闭自治派发。

## 与旧版 Runner 形态的边界

- **推荐默认形态（本文档，`[runner.autonomous]` / `python -m agent_runtime.app.autonomous_node`）**：每台机器只起一个统一进程，按配置同时承接开发（SDE）、独立评审、只读/通用 CLI 与自定义工厂执行器；完整开发、评审与 `PRDelivery` 在节点原地完成，异常中断或放弃时以 git bundle 交回主控保全。
- **受限开发节点（[`writable-sde.md`](writable-sde.md)，`[runner.sde]` / `python -m runner.worker_service`）**：过渡/受限形态，仅适用于**节点严禁持有 GitHub 推送/PR 凭据**的场景；节点只跑开发轮并以 git bundle 交回，评审与推分支开 PR 留在主控。同一执行器不能同时出现在 `[runner.sde]` 与 `[runner.autonomous]`。
- **旧只读查询节点（[`docs/runner.md`](../runner.md) §10，`runner.agent_service`）**：单槽只读形态，保留向后兼容（只读试点 `runner.service` 已删除）；新部署优先直接用单进程自治节点配合 `workspace = "snapshot"` / `"none"` 承接查询任务。要旧节点那样逐次硬拦的只读 agent（如 `remote-claude`），在 `[executors.<id>]` 写 `readonly = true` 和 `command`（Claude CLI 的绝对路径），列进 `[runner.autonomous] executors` 和节点的执行器名单：节点进程内按 §10 的形状跑（`app/readonly_agents.py`），见 [`docs/runner.md`](../runner.md) §10「搬到自治节点」。

## 两端最小配置

下例在同一临时目录启动主控和节点，`./repo` 是已有的 Git 仓库，`./relay.token` 是两端共享的 0600 文件。示例查询输出已提交代码里的函数定义和行号。开发和评审使用节点配置的 Claude Code 启动器。远端机器需提供自己的项目检出，跨机连接可用 SSH 隧道，或使用部署示例中的 TLS 和单节点令牌。

### hibernaut.toml

```toml
[runtime]
default_executor = "query"

[projects.demo]
repo = "local/demo"
checkout = "./repo"
inbox_id = ["demo:main", "demo:task-[0-9]+"]
worktree_backend = "git"

[executors.query]
command = "git"
args = ["grep", "-n", "-e", "^def ", "--", "*.py"]
workspace = "snapshot"

[executors.review]
role = "code-reviewer"
interactive = false

[executors.dev]
role = "sde"
interactive = false
review = false

[runner]
enabled = true
mode = "relay"
executors = []
token_file = "./relay.token"
listen_port = 18780
allow_tools = ["cli.launch"]

[runner.autonomous]
executors = ["query", "review", "dev"]
```

### autonomous-node.toml

```toml
[runner]
runner_id = "local-node"
state_dir = "./node-state"
max_concurrent = 2

[relay]
url = "ws://127.0.0.1:18780/ws/runner"
token_file = "./relay.token"

[hibernaut]
config_path = "./hibernaut.toml"
```

```sh
python -m agent_runtime.app.main --config hibernaut.toml --check
python -m agent_runtime.app.autonomous_node --config autonomous-node.toml --check
python -m agent_runtime.app.main --config hibernaut.toml
# 另一终端，同一目录
python -m agent_runtime.app.autonomous_node --config autonomous-node.toml
```

## 执行归属与续跑

- **N0** 主控处理接入、Inbox、审批、断点和账本。节点按项目查找请求指定的 ExecutorPort。独立评审用 `review_of` 指向同一 Inbox 的开发工作区，也可显式指定节点上的项目目录。
- **N1-A** 节点返回 Suspend 后立即释放槽位。主控把原节点 ID、原生会话、工具调用和内部断点存入会话。匹配的批准只放行同参数调用一次，拒绝、参数变化和策略封禁照常生效。回执丢失后主控按原 Run ID 查询原节点；关闭和迟到回执由同一事务裁决。
- **N2-A** 写任务按 namespace、项目、Inbox、work_key 持有独占工作区租约。CLI 的 `workspace` 默认为 `managed`；`snapshot` 在独立临时目录克隆当前已提交代码，`none` 使用独立空目录。后两种均无需 PR delivery，运行和回收都不占写工作区。部署者选择可信命令及其工具权限；副本隔离工作文件，进程仍以节点用户身份运行。CLI 入口向主控请求 `cli.launch`。命令内部的工具限制由所部署的 CLI 实施。SDE 保留本机 Bash 权限，开发、独立评审、开 PR 和合并分别检查各自的启动或交付权限。
  主控在派发自治写任务前登记节点和 Inbox 的工作区键。任务合并、关闭或通过 `hibernaut_abandon_delivery` 放弃后，主控将记录置为待回收。原节点重连、运行结束或定时重试时，后台循环向原节点发送 `ReclaimRequest`。独占写和任一共享读租约都会返回 `blocked`。节点核对项目检出、目录和 Git 分支，按需将未提交变更提交，把远端没有的提交打包。确认目录已移除后才清除工作区登记。主控将 bundle 保存在 `refs/hb-abandoned/<节点>/<分支>`；回执丢失或导入失败时按原节点重取。独立快照、空目录和 `workspace_lease = false` 的执行器均跳过写树登记。主控本机节点使用相同契约。
- **N3-A** 未挂起的便携任务可使用任一合格节点。依赖已有工作区的评审遵从开发任务的亲和记录，持有共享读租约直到评审结束；写入和回收须等待所有读者退出。原生会话、未确认的回执和批准后的恢复都保留原节点归属。执行器列进自治名单前在主控开的会话：停在半路的仍由原主人续；已经做完的没有节点归属，下次来消息时在节点上另开会话，附一条交接说明（见 `docs/architecture.md` 自治执行节点一节）。
- **N4 交付以主控为准** 主控把项目的 `[projects.<p>.delivery]` 随每个 Run 放进 `autonomous_envelope.delivery` 发给节点（项目在主控没写交付时发 `null`），节点上的 SDE 按它交付：开不开 PR、合不合并、`driver`、`checks`、`version_file`、`merge_method` 等都跟主控走，主控热加载改了，下一个 Run 就用新值。节点只用自己 `[projects.<p>.delivery]` 里的 `remote`、`git_command`、`gh_command`（本机检出的远端名和本机程序），所以主控的 `checks` 要写成每台节点都找得到的命令（裸命令名，按节点进程的 `PATH` 找）。节点配置里写的其他交付键在启动时记一行日志，说明它们改由主控决定。版本不一致时：
  - 主控新、节点旧（没有这个机制）：旧节点不认这个字段，照旧用自己的配置交付，与升级前相同。上线时三台节点都要升级。
  - 主控旧、节点新：信封里没有这个字段，节点用自己的 `[projects.<p>.delivery]`，与升级前相同；主控回滚时节点配置里的交付段要一起恢复。
  - 主控发来节点不认识的交付键，或发来本该节点自己定的键：节点拒绝这个 Run（`refused`，`config_error`），任务回执写明「cannot deliver by the control host's settings (...); update this node」，不悄悄丢掉一项交付设置。
  自定义工厂执行器拿到的仍是节点自己的 ProjectConfig。
- **N5 超时不丢工作** 写任务的自治 Run 跑满时限时，节点保留它的工作树（提交和没提交的改动都在），中断还在跑的交付检查后放槽；主控不当作完成，把同一批事件派回原节点，附一条说明让下一轮从工作树里的提交接着做，沿用原分支和原 PR。连续 3 次超时停下，以失败报给派活方，工作树仍保留，给任务发消息就从那里接着做；超时的那一轮是凭批准续上的，也这样停下，不把同一次批准用两次。只读执行器超时仍按失败结束。
- 旧的 `[runner.autonomous].roles` 和节点端 `[hibernaut].roles` 继续接受 SDE。新配置用 `executors`。节点端可用 `[hibernaut].executors` 选择部署子集；省略时采用主控配置中的自治名单。使用独立节点配置且未列名单时，公开其中声明的可在节点运行的执行器。Steward 依赖主控状态，显式选择会报错。自治名单与旧 `runner.executors` 或 `runner.sde.roles` 重叠时启动失败。
- 自定义执行器可在受信部署配置的 `[executors.<id>]` 中声明 `factory = "package.module:build"`。工厂接收执行器 ID 和 ProjectConfig，返回具有相同 ID 的 ExecutorPort，工具通过 `caps.permissions.check` 申请。需要批准时以返回的 `decision.request_id` 挂起，恢复后用原参数再检查一次。工厂代码需安装在执行它的节点上。默认占写租约；独立于工作区的实现可声明 `workspace_lease = false`。将 ID 加入自治名单即可。
