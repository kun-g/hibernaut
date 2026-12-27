# Hibernaut

Hibernaut 是常驻型 Agent（Always-on Agent）的运行时：平时休眠、不花 token；GitHub Issue、飞书消息、MCP 调用、Google Drive 任务文件或定时器到达时唤醒，在独立的 git worktree 里调用 Claude Code 等 CLI 干活，把结果写回后继续休眠。每轮执行只有三种结局：`Silent`（静默结束）、`Emit`（发一条消息）、`Suspend`（保存断点、等人审批）。

纯 Python 标准库实现（3.11+），运行不需要第三方依赖。

## 功能一览

| 功能 | 做什么 |
| :--- | :--- |
| 多入口接单 | `POST /events`、经 Switchboard 转入的 GitHub 和飞书事件、审批卡片回调、MCP、Google Drive 任务队列、定时器；重复事件只执行一次 |
| 定时检查建议 | 在示例配置中启用协作 Hub 和 `look-around` 定时器，绑定 `user:main` 的全局 Steward 会只读检查最近运行。工作台显示每轮最多 5 条建议，3 天过期，可驳回；同标题驳回后 30 天内不再出现。巡视前宿主先收掉明确的单子：没有 main 上缺的改动、同一 Drive 任务或 issue 已有合并 PR（按 `work_key`、分支或任务 ID 对，不看编号）或已经停下的，经 `hibernaut_close_session`、`hibernaut_abandon_delivery`、`hibernaut_reclaim_workspace` 放弃并回收，`HEAD` 留在 `refs/hb-abandoned/<branch>`；这样关掉的会话（操作员经 MCP 关的也一样）不往当初问话的群或话题发「结果不会回来」的通知，结果被人扣下或回不去的照旧通知；有 main 上缺的改动的留给人决定。更新远端基准分支失败时保留工作区，下次巡视再检查。可写节点上还没回收的工作区（任务已结束，节点不在或还被占着）也列进报告。巡视还找 Hibernaut 自己工作的四类跟进：近 3 天合并的 PR 里评审标了跟进的项、main 上最新 CI 挂在它合并的提交上、它开的 PR 和 main 冲突、最近一次运行因能重试的原因失败的任务；项目权限表把 `look_around.review` / `ci` / `conflict` / `retry` 设为 `allow` 的，投到项目主 Inbox（原任务还开着就直接补给它），晨报列出派了什么、投到哪、原任务；没放开的写成建议，`block` 的不提。晨报按 `[collaboration] look_around_report_at` 的 UTC 偏移划分日期（默认北京时间 08:30）。当天第一轮在该时刻或之后结束的巡视向审批渠道发报告，即使此前已有一轮提前结束。当天没有这样的巡视，之后也不会补发那一天的报告。报告列出已派出、已处理、要你定（附推荐）和其他建议，没事也发一行。 |
| 按 Inbox 并发 | 每个 `inbox_id` 一条串行队列，不同 Inbox 并行；同一个 Issue、Drive 文件或飞书话题的事件接着同一会话和 worktree 做 |
| 多 Agent 选路 | Agent（角色、Skill、模型、权限边界）与底层执行器（claude / cursor-agent / grok / dsh 等 CLI、Claude Code 启动器）分开配置；Inbox 与 Agent 多对多绑定，按事件指定、会话、Inbox 规则、Inbox 默认、项目与全局默认五级选择；事件指定的 Agent 不在 Inbox 白名单里就明确拒绝 |
| Steward 与转投 | 项目前台 `steward`：在主检出（或 `workdir`）的 Orca 终端里一次性只读运行，跑完即关；每轮开始前主检出快进到 origin 默认分支，这一轮里不再动；有本地改动、在别的分支、有本地提交、另有一轮正在读、或配置的目录不是仓库顶层时不动它，在提示词里说明并让 Steward 改读 origin 上的版本；没有 Orca 终端就挂起等人批准重试，不作 daemon 子进程；自己答复或用 `forward_to_inbox` 转投给别的 Agent（同项目、最多主动转投 3 次、回投不计、逐次过权限门禁）；单步活由接手的 Agent 直接回复来源，多步活的结果回投给 Steward 汇总。开发结果直接回复或经 Steward 汇总时，飞书单聊和群话题都收到中文短答复和已有的 PR 链接，完整报告可在 hb 查看 |
| 派活给 Orca bot | 项目 Steward 可把一件活转投给 Orca 里的 bot（如 `bot:AI助理`）：`[bots.<id>]` 声明的 Agent，只在 `[projects.<p>] bots` 列了它的项目里注册。Steward 照常 `forward_to_inbox` 到一个任务 Inbox（如 `proj:<p>:bot:<slug>`）并带 `return_to`；这一轮先过 `orca_bot.dispatch` 门禁（默认找人批，卡片附原文），再从一个专用的回信终端以 `handoff` 给 bot 开新对话发出任务，等第一行是 `HB-RESULT done` 或 `HB-RESULT failed` 的回信，其余回信当进展。结果和别的转投结果一样作为 `agent:return` 回到派活的 Inbox；`timeout_minutes`（默认 480）内没回就按失败回去，附上收到的进展。等待中重启不重发：发出的消息记在 Run 目录，也能按 `--thread-id` 在 Orca 里找回；等 bot 的 Run 不占本机槽位。**审批边界**：Hibernaut 只决定这件活发不发；bot 在 Orca 里以主人身份做事，它的工具调用和对外消息不经过 Hibernaut 的权限表 |
| 全局 Steward | 同一个 `steward` 角色绑到不属于项目的 Inbox（如 `user:main`）：能答的自己答（hb 运转得怎样用和系统 Steward 同一份只读的 `runtime_status` 直接答），新活按绑定的 `forward_to` 转投到列出的项目主 Inbox，由项目自己的规则选 Agent；同一个聊天派出的每件活各有会话与 worktree，补充用 `continues` 回到原来那件 |
| 系统 Steward | 绑在 `sys:ops`（写了 `system_tools = true`）的 `steward`：由全局 Steward 转交，或由绑定飞书群里名单上的人直接说（到了就算人提的，不再确认授权；群里的答复回群），接入新项目（克隆、登记 Orca、建标签、写项目段与 Steward 绑定、加进全局 Steward 的 `forward_to`）、检查各项目缺什么、补上缺的，用只读的 `runtime_status` 回答 hb 运转得怎样（失败和挂起的任务及原因、交付结果、发不出去的消息、各定时任务最近的触发和结果、各自治节点跑的版本和是否落后主控）；改动直接写进 `hibernaut.toml` 并热加载，留备份，热加载不成功就恢复。没有 Shell，不改执行器、权限、交付检查、凭据和自己的绑定。需求见 [`docs/requirements/system-steward.md`](docs/requirements/system-steward.md) |
| 项目群 | 和合作方的飞书群绑到一个项目的专用 Inbox（`[[feishu_groups]]`，默认 `proj:<p>:chat`），由项目 Steward 处理：名单上的人（含合作方）能问项目的事、派这个项目的开发、开 PR，答复回群；名单成员明确交办且目标清楚时，Steward 直接派工，验收后回原话题；缺材料先做可独立推进的部分。群里谁说的都转不出这个项目，改不了 hb 配置；这个项目的审批只认 `approvers`，卡片不发群里；交付默认只开 PR。需求见 [`docs/requirements/project-group.md`](docs/requirements/project-group.md) |
| 一句话开新项目 | 在单聊对 Ash（全局 Steward，绑定写 `repo_tools = true`）说「新建项目 X，从 Drive 下最新版本作初始提交，再配好预发布和生产」：Ash 用 `create_repo` 在指定的 GitHub 账号或组织下建私有仓库（没说就用默认 owner，名单外会拒绝。首次提交是 Drive 来源文件夹里该项目最新的文件，压缩包解开；仓库已存在就停），转给系统 Steward 接入 hb，再转给运维 agent（`sys:infra`，绑定写 `ops_tools = true`）在 Dokploy 上建环境：预发布直接部署，生产配好后第一次上线发审批卡、批了才上线。每步结果回同一个单聊，哪步失败停在哪步。Ash 仍没有命令行；运维 agent 只有 `dokploy` 一个工具（跑 workspace 的 Dokploy 脚本，令牌在 macOS 上从钥匙串取、在 Linux 上经 Dokploy 凭据代理，输出打码），生产和删除由代码判定后挂起等批准 |
| SDE 开发角色 | 在任务 worktree 里测试先行开发，送评审，按评审意见返工；Steward 把新任务转投到 `proj:<p>:sde:<slug>` 时指定 `agent_id = "sde"`（外部派单写的 agent 只作提示，由 Steward 定），项目或 Inbox 也可设为默认 Agent；GitHub Issue 以 `# 标题` + 正文为需求、标题为 PR 标题；整个任务期间能只读检索和打开本项目的记忆（`memory_search`、`memory_read`）；派单写 `attempt_notes = "<目标名>"` 时，SDE 在回执里按对象、文件哈希、方法、实测效果写本轮的记录，任务结束后 hb 把它记进项目记忆 `notes/attempts/<目标名>.md`，下一个同目标的任务按对象或方法查它，只作参考 |
| 代码评审 | 评审者可以是只读的 Claude Code 角色 `code-reviewer`，也可以是任意 CLI 执行器（如 grok，模板写 `terminal = "orca"` 可在 Orca 终端里旁观评审，命令结束、结果读回后立即关闭该终端，且不让 Orca 登记并续接这次会话，评审记录留终端句柄与 CLI 会话 ID）；按需求、实际 diff 和测试证据给出 `pass` / `changes_requested`；CLI 中途没正常结束（如 grok 的这一轮被取消）时不取输出里的结论，`pass` 的 summary 为空或是占位（placeholder、TODO、before a real verdict 之类）不算通过，都按评审没有有效结论处理（CLI 评审者先带原因重试一次）；SDE 内置评审第 1 轮通审，第 2 轮起只做增量复核：只有上一轮没修好的项和之后改动引入的新问题能打回，其余由程序降为跟进，交付时列在 PR 正文「跟进」小节和完成消息里。评审者可写成有序列表（评审候选）：按可用表取第一个可用的，任务内不换；报额度用完（`quota_errors`）才自动换下一个重跑这一轮并通知一次，全不可用则挂起等人 |
| PR 交付 | SDE 完成后由 Hibernaut 合入主干、按改动类型定版本号、跑检查、推分支、开 PR，可选在评审通过且 CI 绿后自动合并。等待 CI 或 GitHub 要求的人工评审时释放 Inbox 租约和 Worker 名额。Switchboard 按仓库、PR 编号和提交唤醒原任务，截止时再查一次。当前 Run 收尾后，Worker 在开始同 Inbox 的下一批新任务前，按最新会话状态检查新到的唤醒。截止事件即使在挂起断点保存前入队，只要检查时可认领且匹配等待中的请求，就能越过排在它前面的一连串新任务。合入主干冲突（版本号以外）或合入后检查失败时交回同一开发会话解决；PR 的 CI 失败时先用 hb 的 gh 身份在同一提交上重跑失败的检查一次，通过就合并，仍失败（或没有重跑权限）也交回同一开发会话，附失败的检查、用例与日志链接，开启评审时，手工解决冲突后一律复审上次通过的快照到合并结果的完整变更（含主干改动），检查失败后的修复按增量复审，超过次数上限才挂起等人；远端连接中断（含 HTTP EOF 和 TLS 握手中断）、其他网络故障、GitHub 查询服务内部错误、5xx 或限流时，依次等 1、5、15 分钟自动续交，仍失败再请人处理；合并后删除源分支并结案；任务要求在 PR 上回报时，SDE 在回执 `pr_comment` 写好评论（可用 `{head_sha}`、`{pr_url}` 等占位），推送并建好或复用 PR 后由 hb 的 gh 身份替换占位发到 PR，同一 head 只发一次，发送失败只记进交付记录和通知、不影响交付结果；与任务来源无关 |
| 可见终端 | 运行在 Orca 终端里打开，Claude Code 角色收到会话初始化报告便开始校验。人可以旁观、回答提问，后续事件回到同一对话。PR 交付达到项目目标，或开发者报告无需改动且核实无新提交、工作树干净时，默认退出本会话的终端并保留续接 ID。显式设置 `delivery.close_terminal = false` 可保留终端；有待处理工作、在线评审交流或缺少续接 ID 时也保留。项目设 `handoff = "peer"` 时任务、返工与结果经 ccpeer 消息往来，结果落在 launchd 常驻接收端的收件箱，hb 重启不丢；任务停止或失败时会话会收到「任务已停止」消息，之后仍交回的结果写日志、通知该 Inbox 并在看板标出；接收端发现 `src/ccpeer/` 代码变了会自己退出，由 launchd / systemd 拉起新代码 |
| 工作区管理 | 按任务自动建 `hb-*` worktree、复用，证据齐全（PR 已合并、无未提交改动等）后才回收；交付合并 PR 后自动关闭会话并回收 worktree 和本地分支；可写 SDE 节点离线时保留合并凭据，关闭会话不会改用放弃交付的回收方式；节点重连后仍检查工作树和提交再回收；当时被排队事件或在线会话挡住的，由后台清扫（启动时一轮，之后默认每 5 分钟，`[runtime] worktree_sweep_interval_seconds`）在其结束后回收；目录已被人手或 Orca 删掉的记录，在没有排队事件、未结束的 Run 等占用时清除，并关闭引用它的会话、发一条告警；作废的一单（重复、已在别处修好）用 MCP `hibernaut_abandon_delivery` 放弃交付（不推送，有开着的 PR、未提交改动或仍在用时拒绝），之后清扫先移除 worktree 并按认领删除工作区记录，再把放弃时的 `HEAD` 存进 `refs/hb-abandoned/<branch>`。写入失败时保留本地分支 |
| 项目规范注入 | 读取被改仓库的 `AGENTS.md` 与 `guidance.toml`，按任务类型挑选规范文档，从固定 commit 读取 |
| 人工审批 | 权限门禁返回 `defer`、开发需要人决定或交付受阻时挂起。开发的实现取舍和卡住的审批（交付失败、评审未过、开发没做完）先由派活的 Steward 处理，可沿转交链继续向上问：能处理的直接处理（如合并冲突让开发合 main 后重新评审再合并、只差重试的直接重试），建议拒绝且只会保留改动、结束任务的由派活方执行。派活方与巡视先查交付 PR 的当前状态，已合并或已关闭的自行拒绝，晨报「已处理」列出依据。开放 PR 的合并会扩大交付范围，或任一选择涉及丢改动、动生产、花钱、对外发消息时仍交给用户，卡片写明已经试过什么并给出建议；合并时 GitHub 报冲突（the merge commit cannot be cleanly created）由交付步骤直接交回开发合 main。派活方处理两次仍卡住的，下一张直接给用户。交给用户的卡片除标【即时】的（阻断上线或涉及数据安全）外，配置 `[runtime] approval_digest_at`（如 `"09:00+08:00"`）后推迟到每天这个时刻发（设成与 `[collaboration] look_around_report_at` 相同），巡视报告的「要你定」同时列出这些审批和建议；启动、开 PR、合并等权限按权限表：默认直接做（开 PR、合并另由 `[projects.<name>.delivery]` 的 `open_pr`、`auto_merge` 授权），写进 `person` 档的直接问人，写进 `steward` 档的先交派活方，派活方只能放行这一次或交给用户。本机 `/events` 派单可设 `payload.question_to` 为接收问题的 Steward Inbox（如 `user:main`）；直接派单且未指定时先交项目主 Inbox 的 Steward，任务就在主 Inbox 时才由用户回答。每天巡视把挂起超过一小时、审批卡已送达、还挂在用户那里、却从没经过派活方的审批（这套机制上线前挂起的、当时没有派活方的）补交给派活方，交不出去或派活方处理过仍挂着的列进报告「要你定」。超出派单边界才发开发提问卡，用任务标题、背景和卡住的原因说明要决定什么，列出建议和两个按钮的具体后果。可先回复任务补充要求，再点批准继续开发，点拒绝则停止。交付审批卡首句说明哪个任务卡在哪一步、为什么。批准后重试交付，拒绝则保留已有提交或 PR，任务按现状结束。任务已结束后才到的批准或拒绝（含 Outbox 文件里的 curl）不再起新的 Run。命令、路径等收在「详情」里 |
| 安全 | agent 进程不持有真实密钥（运营者在 `env` 里显式写的除外）：API key 由外置代理注入，Drive 密钥由独立系统用户保管，GitHub 走宿主机凭据 |
| 运维 | 配置热加载、跟随 `origin/main` 自动更新；Outbox 上报失败按 5/15/45/135/405 秒持久化退避，没送到 Hub 的网络错误再续约 24 小时，重启不丢进度 |
| 执行账本 | 同仓的独立包 `src/ledger/`：每个 Run 记一条档案（结局、执行器、耗时、错误类别、日志、token 与费用），同进程 Switchboard 的审计也记入，存在独立的 `ledger.db`；执行器失败按类别分流（瞬时故障 5/15/45 秒退避重试，配置或权限错误第 1 次即停，执行故障不重试），最终失败发告警；MCP 只读工具查询 Run、日志、审计与执行器统计，`hibernaut_replay_event` 重放失败事件。设计见 [`docs/observability-ledger-design.md`](docs/observability-ledger-design.md) |
| Memory Hub | 同仓的独立包 `src/memory_hub/`：项目记忆，同一项目的 Inbox 共用；基线按 token 预算加载，稳定部分排在 Prompt Cache 断点前；项目的规矩不进 Memory（写在项目仓库的 AGENTS.md），`shared://` 要人批准；全文检索记忆与只读知识库挂载（白盒执行器、Steward 与只读的 SDE 会话）；失败复盘落成笔记，定期清理。旧的按 Inbox 记忆首次访问时自动并入项目目录。见 [`docs/architecture.md`](docs/architecture.md) §14 |
| 个人人机协作 | 同仓的独立包 `src/collaboration/`，默认关闭：`user:main` 的薄幕僚长（Skill `builtin:chief-of-staff`）、项目按需抽调的共享专家（单项目读写记忆 + `role://` 角色记忆 + 只读共享与知识库）、收口卡确认后幂等回流到幕僚长、Taskboard 与记忆提案队列、飞书只推审批与阻塞、按需拉取的态势看板与审批页。见 [`docs/architecture.md`](docs/architecture.md) §15 |
| 连接器层 | 同仓的独立包 `src/connectors/`，只依赖标准库：凭据隔离、协议适配、单系统原子工具（MCP / Unix socket）与不可绕过的硬白名单；业务审批仍由 `PermissionPort` 决定，可为单次调用签发 60 秒的 HMAC Grant，同一验签器只放行一次仍在有效期内的 Grant。过期时若仍有消费记录，按重复使用拒绝；否则按过期拒绝。审计回执按[固定词表](schemas/connectors/v1/receipt.schema.json)记录原因，对参数和结果只记哈希。新接外部系统一律走这里，首个样板是本机 SCYS（HostBroker）。见 [ADR-0002](docs/adr/0002-connector-layer.md) |
| Switchboard | 同仓的独立包：外部事件归一、去重、路由、统一出站。飞书文字回复和 GitHub 评论只显示正文，审批卡显示标题。可与 Hibernaut 同进程运行，或经 Relay 连到公网的 Switchboard；`--check` 在发版前无副作用地校验配置，停机时先结清在途请求、投递和发送 |
| Taskboard | 同仓的独立包：多来源任务归集（一个任务可挂多个来源）、5 态状态机、DAG 依赖与环检测、上游完成后自动解锁下游，经 Switchboard 发 `work.ready` 或给人发待办通知；SQLite 存储。独立常驻服务 `python -m taskboard.app` 经 Relay 消费 Switchboard 事件、经 Switchboard `/mcp` 上行，并以 HTTP `/mcp`（可挂同域子路径，如 `/taskboard/mcp`）或 `--mcp-stdio` 提供 7 个 `tb_*` MCP 工具；Hibernaut 接 `work.ready` 执行，并以 `execution.reported` 回报 `claim` / `update_stage` / `complete` / `release`（审批挂起后恢复仍回写同一任务；失败 `release` 后在原会话续做并交付的，补 `claim` 再 `complete`）。设计见 [`docs/taskboard.md`](docs/taskboard.md) |
| Runner | 同仓的独立包，只依赖标准库：代码执行宿主，负责 worktree 隔离与安全回收、子进程监管（硬超时与静默看门狗）、多 CLI 驱动与会话续接；本机同进程直调，或经反向 WebSocket 由控制面按工作区亲和调度多个节点。`agent_runtime.adapters.runner_bridge.RunnerExecutorBridge` 把它适配为 `ExecutorPort`，CLI 里每次工具调用先经 `PermissionPort` 判定（放行、拒绝、挂起问人）。由 `hibernaut.toml` 的 `[runner]` 启用（`in_process` 或 `relay`），默认关闭，执行器不变。另一台 macOS 可作只读 Agent 节点（`python -m runner.agent_service`，经 SSH 隧道或私网 TLS 直连），只执行显式指名的专用 agent，节点不在线时可回落到本机以同样的只读形状执行，见 [`deploy/runner/REMOTE.md`](deploy/runner/REMOTE.md)。`[runner.sde]`（默认不写）让列出的 SDE 角色把开发轮派到别的 Mac 上的可写多槽节点（`python -m runner.worker_service`），节点不持有 GitHub 凭据，提交以 git bundle 经 Relay 交回、由本机推 `hb/*`，评审、PR 交付与审批仍在本机，节点不在时任务等它、不发卡；任务合并、被放弃、停掉或关闭会话后节点工作区都会回收（没提交的改动先提交并以 bundle 交回，存为 `refs/hb-abandoned/<节点>/<分支>`；节点不在就等它重连），还没回收的列在 `hibernaut_list_workspaces` 的 `node_workspaces`；开发轮的工具与本机 SDE 相同，不必逐项写进 `[runner] allow_tools`，策略的 `block` 仍生效；需求见 [`docs/requirements/writable-sde.md`](docs/requirements/writable-sde.md)，部署见 [`deploy/runner/WRITABLE.md`](deploy/runner/WRITABLE.md)、[`docs/runner.md`](docs/runner.md) §11。新部署推荐直接使用 v2 **自治执行节点**（`[runner.autonomous]`，`python -m agent_runtime.app.autonomous_node`）：每台机器单进程统一承接开发、独立评审、只读/通用 CLI 与自定义执行器，完整交付在节点原地完成、按主控的 `[projects.<p>.delivery]`（随 Run 发出，节点只用自己的 `remote`、`git_command`、`gh_command` 三项本机接线），挂起放槽回主控存断点，`include_host_node = true` 时主控本机平权参与调度，见 [`docs/requirements/autonomous-runner-v2.md`](docs/requirements/autonomous-runner-v2.md)。只读 agent（`[executors.<id>] readonly = true`，如 `remote-claude`）在自治节点上按只读节点的形状跑：只有 `Read` / `Grep` / `Glob`、路径限在用完即删的 worktree，每次调用节点先拦、再问主控（[`docs/runner.md`](docs/runner.md) §10）。底座设计见 [`docs/runner.md`](docs/runner.md) |
| Dashboard | 分布式部署可加 `--fleet-config ~/.config/hibernaut/dashboard/fleet.toml`，首页和 `/details#fleet` 展示主控健康、自治节点槽位与工作区回收结果（[观测来源与配置](docs/architecture.md#分布式部署的本机看板)）。同仓的独立包 `src/dashboard/`：只读本地 Web 看板，用于实时查看 Hibernaut、Taskboard 与 Switchboard 运转状态（拓扑与延迟、活跃 Run、挂起/异常告警（等自治节点的写明等哪个节点上线）、事件队列、PR 交付与 worktree、Taskboard 任务、Switchboard 路由与流量、执行账本、`ccpeer` 与 Outbox 报告）。运行 `PYTHONPATH=src python3 -m dashboard --config hibernaut.toml` 访问 `http://127.0.0.1:8877`；`GET /healthz` 给外部监控探活，禁用 Switchboard 的影子配置跳过其预留地址，relay 断线时长由 hb daemon 提供；看板持续拿不到有效的 relay 状态时，宽限期满也返回 503。基础设施检查失败（数据库、Switchboard/relay、卡死租约、`workspace-pull`）返回 503，`checks` 标明失败项，业务失败返回 200 与 `status: "degraded"`（见 [`deploy/linux/README.md`](deploy/linux/README.md)）。Linux 主控上 `hibernaut-dashboard-follow.timer` 让看板跟主控检出自动发布，保留上一版作回滚（[看板跟主控自动发布](deploy/linux/README.md#看板跟主控自动发布)） |

## 工作方式

| 概念 | 含义 |
| :--- | :--- |
| Event Inbox | 全局唯一的事件表（SQLite），所有入口的事件都写进这里 |
| Inbox / `inbox_id` | 逻辑队列。同一 `inbox_id` 同时只有一个 Run，不同 `inbox_id` 并行。常见粒度：`user:main`、`proj:<name>`、`<project>:<issue>` |
| `correlation_key` | 外部业务实体的稳定键，如 `github:kun-g/hibernaut#42`、`gdrive:<file_id>`；同键事件进入同一会话 |
| Session | 跨多次 Run 的对话与断点，记录绑定的 Agent 和 worktree |
| Run | 一次唤醒执行：处理一批事件，返回 `Silent` / `Emit` / `Suspend` |
| Agent | 干活的业务主体（`sde`、`code-reviewer`、`steward`，或一个普通 CLI）；Inbox 绑定的是 Agent |
| Executor | Agent 用的底层驱动：CLI（`claude`、`grok` 等）或 Claude Code 启动器，没有业务含义 |

一轮 Run：事件写入 Event Inbox 并立即 ACK → 找到或新建会话、选定 Agent → 执行，每次工具调用先过权限门禁 → 写回状态与结果，释放租约后休眠。术语定义见 [`docs/glossary.md`](docs/glossary.md)。

运行时主库和执行账本（`ledger.db`）各自在一个 SQLite 事务内创建基础表和索引。若建库失败，该库本次新增的表和索引会一起回滚。重新打开结构已完整的账本时，无需等待其他连接提交正在写入的记录。

## 快速开始

```bash
git clone https://github.com/kun-g/hibernaut.git
cd hibernaut

# 不需要 API key 的端到端演示：Silent -> Suspend -> 人工批准 -> 恢复 -> Emit
PYTHONPATH=src python3 -m agent_runtime.app.demo

# 正式运行：复制配置，填写主检出路径、执行器和环境变量名
cp hibernaut.example.toml hibernaut.toml
PYTHONPATH=src python3 -m agent_runtime.app.main --config hibernaut.toml
```

没有配置执行器时，daemon 以 ingest-only 模式启动：照常接单，事件保持待处理，等配置补好再执行。

派一个开发任务（模板见 [`docs/dispatch/`](docs/dispatch)）：

```bash
curl -s localhost:8080/events -H 'Content-Type: application/json' -d @docs/dispatch/sde-task.json
```

外部来的事件都先到项目主 Inbox，由 Steward 判断是已有任务的补充还是新任务；新任务开自己的 Inbox `proj:<p>:<role>:<slug>`（一件任务一个 Inbox）。键（同一个 Issue、PR、飞书话题、任务键）对上一件还开着的任务的，直接投给那件任务。回执里的 `inbox_id` 是实际落点。规则见 [`docs/inbox-conventions.md`](docs/inbox-conventions.md)「入口与分诊」。

为同一个目标反复派活（例如给测试提速）时，payload（或 Drive frontmatter）可加 `attempt_notes`，值是目标名，如 `"test-speed"`：任务的结局记进项目记忆，供下一单先读。一次性任务不要写，每个目标在 `index.md` 占一行。目标名不合格时 `/events` 返回 400，见 [`docs/architecture.md`](docs/architecture.md) §14「任务记录」。

`source` 不能用 `agent:forward`、`agent:return`、`agent:return_cancelled`、`agent:close`：这些由 Hibernaut 自己入队，外部提交返回 400。

在 Claude Code 等客户端里接入 MCP：`python3 -m agent_runtime.app.main --mcp-stdio --config <hibernaut.toml>`；远程接入设 `mcp_enabled = true`，用 `Authorization: Bearer <HIBERNAUT_MCP_TOKEN>` 访问 `POST /mcp`。

本机还可把已授权的 SCYS 只读工具（搜索、详情、评论、航海手册与进度、课程等，写工具一律拒绝）共享给手动启动和 HB 托管的 Claude Code、Codex。入口为 `python -m agent_runtime.app.main host-mcp`（不装 HB 时用独立连接器 `python -m connectors`），Claude 打印模式可把逐次审批交给本机前台终端，安装与退出见[本机 SCYS MCP 试点](docs/host-mcp.md)。

本机的 Claude Code 和 Codex 也可共享只读 Gmail 入口 `host_gmail`。搜索返回发件人、主题、日期、标签和邮件 ID。取正文前会再次读取发件人元数据，只有两次检查都命中指定行程与订单服务的域名才请求全文。登记和本机验收见[只读 Gmail](docs/host-mcp.md#只读-gmail)。

手动启动或 HB 托管的 Claude Code、Codex 也可通过权限中心申请合并指定 GitLab MR 的一个 head，并用原申请 ID 查询结果。中心要求该 head 的流水线在申请和执行前均已通过。默认关闭。部署、本人审批、会话恢复和回退见[GitLab 合并试点](docs/gitlab-merge-mcp.md)。

## 配置

Hibernaut 的配置在 `hibernaut.toml`，带注释的模板是 [`hibernaut.example.toml`](hibernaut.example.toml)。保存后自动热加载：入口、消息发送和 Drive 轮询继续运行，进行中的任务用旧配置跑完，新事件用新配置；非法配置保留当前设置；改存储路径、`[switchboard]`、`[memory_hub]`、`[collaboration]` 或 `[experts]` 需要重启。

改配置时，在原文件同目录编辑副本，运行 `python -m agent_runtime.app.main --config 候选文件.toml --check`。退出 0 时会显示项目数、Inbox 绑定数（全局与项目之和）和定时器数。退出 1 时按 stderr 里的路径和字段修正。替换原文件后可再查一次。问 Steward 配置是否生效，`runtime_status` 的 `config_reload` 会列出拒绝原因及仍在用的配置指纹。

| 配置段 | 管什么 |
| :--- | :--- |
| `[runtime]` | 数据库与记忆目录、新事件策略（`defer` / `fold` / `interrupt`）、全局默认 Agent（`default_agent`，旧键 `default_executor`）；`ledger_db_path` 是执行账本的独立数据库（默认 `db_path` 同目录的 `ledger.db`，运行日志在它旁边的 `logs/runs/`）；`approval_digest_at`（如 `"09:00+08:00"`）把派活方交给人、又不紧急的审批推迟到每天这个时刻发 |
| `[[runtime.inbox_bindings]]` | 不属于项目的 Inbox（`sys:*` / `user:*`）：键同项目绑定，另须写启动目录 `workdir`，可选 `checkout_access`（`readwrite` / `readonly`）；可写目录只能给一个 Inbox，不能是项目检出或 Steward 的 `workdir`。可用 CLI agent；`checkout_access = "readonly"` 的绑定还可用 `steward`，可选 `forward_to` 列出它能转投的项目主 Inbox 或系统 Inbox；`system_tools = true` 把只读的单个精确 `sys:<name>` 变成系统 Inbox，`ops_tools = true` 变成运维 Inbox（同样只收人的请求）；`repo_tools = true` 给全局 Steward 加 `create_repo`。规范见 [`docs/inbox-conventions.md`](docs/inbox-conventions.md) |
| `[[feishu_groups]]` | 把飞书群绑到系统 Inbox：`chat_id`（`oc_…`）、`inbox_id`（带 `system_tools` 的绑定的精确 pattern）、`members`（算数的人的 open_id `ou_…`）。名单上的人在群里 @机器人发的消息直接进该 Inbox，答复回群；名单外的人的消息丢弃不回；一个系统 Inbox 只绑一个群，它的审批卡发到这个群，只认名单上的人在这个群里点；没绑定的群照旧。也可绑项目 Inbox（项目群，默认 `proj:<p>:chat`）：`members` 可含合作方，另须 `approvers`（这个项目所有 Inbox 的审批只认他们在飞书审批卡上的点击：群 Inbox 认本群的 `approvers`，项目里其他 Inbox 认各群共同的 approver；本机或远端的 `POST /events`、MCP 审批工具都决定不了，返回 403 或报错；卡片发到 Switchboard 的审批聊天，不发群里）；群里谁说的都只算对这个项目的请求，转不出项目；该 Inbox 只由全是 `steward` 的绑定处理、只收这个群，远端 `POST /events` 403。需求见 [`docs/requirements/project-group.md`](docs/requirements/project-group.md) |
| `[repo_tools]` | 全局 Steward 的 `create_repo`（绑定写 `repo_tools = true` 时必填）：`owner` 是默认账号，`allowed_owners` 是允许的账号和组织（例如 `["kun-g", "LambdaTheory"]`，须含默认账号，省略时只允许 `owner`）。`max_bytes` 首个版本的上限（默认 512 MiB）；gh 用守护进程的本机登录，每个目标都需要私有建仓及首次推送权限。Drive 经 `[gdrive]` 凭据代理读（按项目名查找需配置 `sources_folder_id`，代理开启 `allow_any_source_folder` 后可直接给共享的项目文件夹链接，四个任务队列文件夹、附件文件夹及其直接文件除外） |
| `[ops_tools]` | 运维 Inbox 的 `dokploy` 工具（绑定写 `ops_tools = true` 时必填）：`dokploy_script` Dokploy 脚本路径，`staging_environments` 算预发布的环境名（默认 `["staging"]`，其余按生产、上线等批准），`timeout_seconds`；Linux 上另写 `dokploy_proxy_url` 与 `dokploy_proxy_token_file`（两项同写，见 [`deploy/dokploy-proxy/`](deploy/dokploy-proxy/README.md)） |
| `[onboarding]` | 系统 Steward 接入项目：`label_owners` 列出可以在其仓库上建标签的 GitHub owner，默认空 = 不建，列为待人做 |
| `[channels]` | HTTP 端口、MCP 的密钥环境变量名；`outbox_dir` 设置后每条 Outbox 消息另存为该目录下一个带任务上下文的 Markdown 文件；配置了 `auto_merge` 却停在 PR 未合并时，状态为「待合并」并写明 PR 链接与未合并原因；Steward 只因要人先做一件事（装 App、绑群、给链接）才停下时，状态为「需要人」，不算失败 |
| `[executors.<id>]` | 底层驱动：CLI 模板（写 `command`），或供 Agent 引用的 Claude Code 启动器与计费（都不写）。旧写法仍可用：写 `role` 或 `command` 即同时是同名 Agent。可选 `max_concurrency` 限制同时跑该执行器的 Inbox 数（跨项目、跨引用它的 Agent 合计；只限某个 Agent 就写在 `[agents.<id>]`）。CLI 模板的提示词默认写进 stdin（`prompt_via = "stdin"`，单独一项 `{prompt}` 从参数里去掉），因为 Linux 限制单个参数不超过 128 KiB；CLI 读不了 stdin 时写 `prompt_via = "argv"` |
| `[agents.<id>]` | Agent：`executor` 指向驱动，`role` 为 `sde` / `code-reviewer` / `steward` 或 `[roles]` 里声明的角色，另有 `model`、`effort`、`skills`、`description`，可选 `max_concurrency` 只限这个 Agent（不影响共用同一驱动的别的 Agent）。SDE 的 `review`、`reviewer` 决定评审开关和评审者（一个名字，或评审候选的有序列表）；`steward` 有 `checkout_access = "readonly"`（唯一取值）、可选 `workdir`（工作目录，未写用项目检出）与 `branch`（每次运行前核对该目录的分支，不一致则挂起，不切换）。也可直接写极简声明式 Agent（见下一行） |
| 声明式 Agent（Directory-as-Agent） | `[agents.<id>]` 可用 `from = "<dir>"` 挂载自包含目录：目录内至少一个 `SOUL.md` / `SKILL.md`（两者按此顺序加载），可选 `agent.toml` 写 `description`、`model`、`effort`、`workspace`（`none` / `readonly` / `worktree`，默认 `readonly`）、`workdir`、`toolsets`、`report`、`interactive`、`skills`、`env`；也可用 `instructions` 内联指令，不写 `[roles.*]` / `[executors.*]`，省略 `executor` 时自动用内置 `claude-code` 驱动（有 `[launchers.claude]` 即采用）。`inbox = "<inbox_id>"` 自动生成隐式 Inbox 绑定（与显式绑定或项目冲突会拒绝加载），`workdir` 在无项目归属且 `workspace != "none"` 时必填。`report` 省略时按自由文本回复直接 `Emit`，写了则严格按 JSON Schema 校验；`workflow = "sde"` 等价于重型 SDE 流水线，原有 `role = "sde"` 写法照旧。`toolsets` 从注册表组合 `read_files`（`Read` / `Grep` / `Glob`）、`memory`、`forward`、`system_ops`、`dokploy`、`github_repo`，未知名称加载即报错；`readonly` 始终禁用写文件与 `Bash` 并在运行前后核对工作目录指纹，所有启动与受控工具调用仍经 `PermissionPort`，`dokploy` / `github_repo` 保留 `[ops_tools]`、`[repo_tools]` 与 `[gdrive]` 前置校验。目录内文件每次 Run 重新读取，`SOUL.md` 与 `agent.toml` 改动下次运行生效；配置中禁止真实密钥与越界 `../` 路径 |
| `[bots.<id>]` | 由 Orca bot 干活的 Agent：`bot`（`orca bot list` 里的名字）、`worktree`（回信终端开在 bot 那台机器 Orca 的哪个工作区，如 `path:/Users/me/workspace`）、可选 `environment`（Hibernaut 和 bot 不在同一台机器时，`orca environment list` 里 bot 那台 Orca 的名字）、`timeout_minutes`（默认 480）、`poll_seconds`（默认 30）、`description`（进路由清单）、`max_concurrency`。只在列了它的项目里注册：项目写 `bots = ["<id>"]`；没列它的项目、项目和运行时的默认 Agent、共享专家和 `[runner]` 都不能用它 |
| `[roles.<name>]` | 用数据加一个角色，不改代码：`instructions`（SKILL.md 列表）、`tools` / `denied_tools`（Claude Code 工具）、`report`（交付的 JSON Schema，文件或内联表，必填）、可选 `description`、`launch_tool`（默认 `<name>.launch`，`-` 换成 `_`，档位写在项目权限表里，没写时找人）、`interactive`（默认 `false`）。这类角色由通用执行器在项目主检出里只读跑一轮，跑完核对检出（含暂存区）没被改、交付合 schema；`tools` 只能是 `Read`、`Grep`、`Glob`，每个工具的档位与 `launch_tool` 一起决定启动（有一个找人就整次启动找人批；`block` 的工具不给），`report` 只能用执行器核对得了的 schema 关键字（`enum` 只能是字符串，`turn`、`task_id`、`attempt_id` 字段保留），不能用 `checkout = "worktree"`，不能与内置角色同名。内置的 `sde`、`code-reviewer`、`steward` 也是这样描述的（包内 `skills/<role>/role.toml`） |
| `[availability]` | 选评审候选用：`file` 是外面写的可用表（JSON，可选，支持 `~`），`quota_cooldown_seconds` 是报额度用完的评审者多久内不再选（默认 3600）。额度报错的正则写在 `[executors.<id>]` 的 `quota_errors` |
| `[launchers.<name>]`、`[credential_proxy]` | Claude Code 启动命令；`billing = "api"` 时经外置凭据代理。启动器与执行器的 `env` 原样传给 Claude Code，`model` 可写任意模型名，例如经本机网关跑非 Claude 模型（示例见模板里的 `gpt-reviewer`）。凭据类键（`*_KEY`、`*_TOKEN`、`*_SECRET` 等）只能配在指向本机回环地址的 `ANTHROPIC_BASE_URL` 旁，值只能是短占位，像真实密钥（`sk-`、`ghp_` 等前缀或超过 24 个字符）即报错，报错不打印值；`subscription` 下网关不在本机即报错；配置写明的网关与 token 在会话开始时核对生效值，被启动器改掉即中止 |
| `[projects.<name>]` | 仓库、检出路径（`checkout` 不写时按 `repo` 在 Orca 已登记的仓库里找主检出，找不到则加载报错）、服务的 `inbox_id`（字符串或正则数组；两个项目的范围有交集时拒绝加载，正则只用可比较的语法，见 `docs/architecture.md`）、`default_agent`、worktree 与终端后端；可选 `max_concurrency` 限制本项目同时在跑的 Inbox 数，可选 `description` 写进全局 Steward 的路由清单 |
| `[[timers]]` | 按 `interval_seconds` 往绑定的 `inbox_id` 投 `timer:<name>`，由普通 CLI 执行器跑配置指定的脚本。睡眠或停机错过多次只补一次，上一次尚在排队或运行时跳过本次。可选 `start_at`（带时区的时间，如 `2026-12-07T09:40:00+08:00`）把触发钉在 `start_at + k × interval_seconds` 上，例如每周一 09:40；不写则从生效时刻起算。白盒工具创建的周期任务也采用新的补跑规则。配置例见 [`hibernaut.example.toml`](hibernaut.example.toml)。 |
| `[[projects.<name>.inbox_bindings]]` | Inbox 与 Agent 的绑定：`pattern`（整串匹配的正则）、`default_agent`、`agents` 白名单、`rules`（按 `source` / `event_type` / `tags` 选 Agent；具名定时器的来源是 `timer:<timer_name>`）。写了绑定的项目，转投只能到有绑定覆盖的 Inbox |
| `[projects.<name>.delivery]` | PR 交付（只写授权和接线）：开 PR、自动合并、检查命令、是否要求评审和 CI、冲突、检查失败与 CI 失败交回开发的次数上限（`max_handbacks`）、合并后是否删除源分支（`delete_branch`）、来自 GitHub Issue 的任务在 PR 正文里怎么写这个 Issue（`issue_link`：`closes` 合并后关闭 / `refs` 只关联，默认 / `none` 不写）。开 PR、等 CI、合并是三个各带关卡的交付工具：合并只在评审通过、CI 在 PR 当前 head 上通过、权限表放行时才做；`driver = "agent"` 让 SDE 会话在评审通过后自己调这三个工具（CI 失败、冲突由它判断修复，修完再过增量评审），不写按 sde 角色数据的默认 `code`，由代码按固定顺序调。版本文件 `version_file`（仓库内路径；`.py` / `.pyw` 读只有字面量和别名赋值（不运行代码）的模块里唯一、直接赋字符串的 `__version__ = "X.Y.Z"`，`.go` 读包级 `const Version = "X.Y.Z"`，其他扩展名或有歧义时读不到、交付和发布停下，不写则不改版本号）和合并方式 `merge_method`（`squash` 默认 / `merge` / `rebase`）是接线，写在这里；项目自己的规矩写在项目仓库的 AGENTS.md |
| `[projects.<name>.permissions]` | 权限表：`allow`（直接做）、`steward`（先问派活的 Steward，它处理不了再找人）、`person`（找人）、`block`（不做）四个工具名列表，盖在代码默认值上；`[projects.<name>.permissions.roles.<角色>]`（`sde`、`steward`、`code-reviewer` 或 `[roles]` 里声明的角色）再盖一层，只对该角色的 Agent 生效。没写的项目和非项目 Inbox 用默认值：花钱、对外、删除、不可撤回、业务判断类的工具和门禁不认识的工具找人，其余直接做。代码或 `[runner] block_tools` 拒绝的工具不能在表里放开；调用方只会执行或拒绝、从不挂起等人的工具（启动评审、Orca 会话和协议检查、Memory 工具、Steward 的查询与系统工具等，见 `WAITLESS_TOOLS`）只能写进 `allow` 或 `block`。启动别的角色（如 SDE 启动评审）按发起方的角色表判。`steward` 档目前由 SDE 的启动和交付门禁（开 PR、合并）先交派活方，其他执行器按 `person` 处理。派活给 Orca bot 的 `orca_bot.dispatch` 默认 `person`：bot 以主人身份在 Orca 里做事，Hibernaut 的审批管不到，按「对外、不可撤回」一类处理；项目信任某个用途时可写进 `allow` |
| `[projects.<name>.release]` | 项目 Steward 的 `release_tag(tag)` 工具（要同时写 `delivery`）：`staging_prefix`（默认 `c`，预发布，在远端 main 的最新提交上打，直接推）、`production_prefix`（默认 `v`，生产，打在同号预发布 tag 的提交上，先挂起走审批卡；只有 `production_approvers` 里的飞书 open_id 亲手点的批准、且批的就是这个 tag 和这个提交，才推得出去，名单为空则生产 tag 一律不推），写了 `version_file`（产品版本所在的仓库文件，读法同 delivery）时 tag 写成 `c0.9.54`，推之前核对目标提交上这个文件的版本字符串与 tag 一致，不一致不推；没写时用带序号的 `c0.9.47-1`（大写、前导零、`refs/tags/` 等写法拒绝），远端已有则拒绝；两个前缀不分大小写不能互为前缀，预发布前缀也不能与 `v` 重叠（部署工作流把 `v*` 当生产），否则加载报错；以 delivery 的 `git_command` 推注解 tag，之后等 `workflow`（默认 `deploy.yml`）的 Actions 运行结束（`deploy_timeout_seconds`，默认 2400；`poll_seconds`），成功再查 `staging_health_url` / `production_health_url`（https），结果作为一条 `source = "release"` 的事件回到项目主 Inbox。写了 `pretest_inbox`（如 `sys:exploratory-testing`，须有绑定；默认空 = 不测）时，预发布健康后向它投一条测试单，payload `test` 写明环境、tag、提交和报告投回的 `<项目主 Inbox>:pretest-<tag>`；旧键 `pretest_bot`（Orca bot 地址，如 `bot:探索式测试`）照旧可用：只写它时照旧用 `orca orchestration send` 交 bot 测，加载时记 WARNING 建议改用 `pretest_inbox`；两个都写时以 `pretest_inbox` 为准 |
| `[gdrive]` | Drive 任务队列，部署见 [`deploy/gdrive-proxy/`](deploy/gdrive-proxy/README.md)。任务可引用队列根下 `附件/` 里的文件（frontmatter `attachments` 写文件 ID 或原名，逗号分隔、`[a, b]` 或逐行 `- a` 均可，或正文里写该文件的 Drive ID），Run 开始时下载到 `attachments_dir`（默认数据库旁的 `attachments/`，在 worktree 之外），任务正文末尾附上路径、大小和 sha256，会话结案后删除。上传 `.md` 任务文件时关掉 Drive「将上传的文件转换为 Google 文档格式」。若 Google 文档导出时把 `created_at: … scope: proj:x base_ref: origin/main` 挤在未闭合 frontmatter 的同一行，仍会读出 `scope` 和 `base_ref`。若 `note: keep this instruction` 拼在 `base_ref` 后，`keep this instruction` 和后续各行会作为任务正文入队。`base_ref` 须是一个 git 引用（如 `origin/main`，不含空白），不合格的任务不派发，文件移到 `失败/` 并写明原因 |
| `[memory_hub]` | 项目记忆：`[memory_hub.budget]` 基线预算（`[memory_hub.projects.<project_key>.budget]` 按项目覆盖）、`[memory_hub.mounts.<name>]` 只读知识库、`[memory_hub.inbox_projects]` 指定 Inbox 归哪个项目、`gc_interval_seconds` 清理周期、`[memory_hub.http]` 可选的 HTTP 与 MCP 服务。不写用默认值 |
| `[collaboration]`、`[experts.<role>]` | 个人人机协作（默认关闭）：`chief_inbox` 幕僚长的 Inbox、`[collaboration.taskboard]` 后续任务与简报用的 Taskboard、`[collaboration.hub]` 看板与审批页；`[experts.<role>]` 声明共享专家，项目用 `experts = ["<role>"]` 抽调。见 `docs/architecture.md` §15 |
| `[switchboard]` | 同进程运行 Switchboard 或经 Relay 连接远程 Switchboard；公网 VPS 容器部署见 [`deploy/switchboard/`](deploy/switchboard/README.md)，与 Taskboard 同域部署见 [`deploy/taskboard/`](deploy/taskboard/README.md) |

要定期整理项目记忆，在 `[memory_hub]` 填入 `tidy_model`，配置支持该模型的 `[credential_proxy]`，保留正数 `gc_interval_seconds` 后重启。每轮有新材料才调用模型。用 `memory_list_proposals` 查看摘要和来源，批准后摘要成为可检索笔记，拒绝则只保留原文。提示词放不下记忆时会列出省略条数和检索方法。

看板会标出因 Claude 登录失败而受阻的活跃任务。运营者可以重新登录并继续原任务，也可以在确认原执行者结束后，使用 `hibernaut_replay_event` 为原事件指定该 Inbox 已允许的开发角色。

升级 Taskboard 或 Switchboard 前，可用部署指南里的 `scripts/backup_sqlite.py` 在线备份各自的 SQLite 数据库。两端的 HTTP `/mcp` 都在读请求体前校验 Bearer 令牌，读取空闲超时为 10 秒。

并发按 Runner 算：本机是一个 Runner，槽位写在 `[runner.local] max_concurrent`（不写为 4；旧写法 `[runtime] max_concurrency` 仍可读，加载时告警）。本机执行的 Run（本机 CLI、SDE 等角色、Steward、Orca 终端、Relay 节点都不在时的回落）各占一个本机槽；派给 Relay 节点的 Run 不占，节点的槽位在它自己的节点配置文件（如 `autonomous-node.toml`、`worker-runner.toml` 或 `agent-runner.toml`）里配。回落与本机工作共用本机槽，先到先得。项目、执行器（驱动）、Agent 三级 `max_concurrency` 是策略上限，跨所有 Runner 合计，不写就不限制；本机执行器的上限大于本机槽位时以本机槽位为准。派给节点的 Agent（项目 Inbox 里、名字列在 relay 的 `[runner] executors`）必须显式写 `max_concurrency`，改它要重启。满额的一级只让受它限制的 Inbox 按到达顺序排队，其他 Inbox 照常运行。

GitHub 入站只经 Switchboard。把 GitHub Webhook 指向 Switchboard 的 `/webhooks/github`，在 `switchboard.toml` 里设置 `[github] require_label` 和仓库路由，使路由目标匹配 Hibernaut 项目的 `inbox_id`，再启用同进程桥接或 Relay。未部署 Taskboard 时，按 `switchboard.example.toml` 的 `[routing.event_consumers]` 示例把 `work.opened`、`work.updated`、`work.closed` 路由到 Hibernaut。部署 Taskboard 时保持默认路由，按 [`taskboard.example.toml`](taskboard.example.toml) 写 `taskboard.toml`，设置 `SWITCHBOARD_RELAY_TOKEN`、`SWITCHBOARD_MCP_TOKEN`、`TASKBOARD_MCP_TOKEN` 后运行 `python -m taskboard.app --config taskboard.toml`；`[intake] auto_ready_sources`（默认 `["github"]`）来源的 Issue / PR（包括后贴触发标签的旧 Issue）直接进入 `ready`，由 Taskboard 发 `work.ready` 给 Hibernaut，Hibernaut 执行时把状态回写 Taskboard（这些内部同步不发评论）。人工待办与依赖异常通知没有可回复的来源时发往 `switchboard.toml` 的 `[outbound] notify_target`，未设置则发往 `approval_target`。Switchboard 与 Taskboard 共用一个域名时，`[http] base_path`（如 `/switchboard`）让 Switchboard 在带前缀和不带前缀的路径上都可访问。升级前使用本机 Issue 轮询或 daemon Webhook 的部署需要先切换入口。

飞书事件订阅和卡片回调都指向 Switchboard 的 `/webhooks/feishu`。在 `switchboard.toml` 设置聊天路由和应用凭据环境变量名。要为无来源会话发审批卡，请配置 `[outbound]` 的 `approval_channel = "feishu"` 和 `approval_target`（接收卡片的聊天 ID）。发往飞书的消息遇到限频（`230020`、`99991400`）会等待后自动重发，不早于飞书给出的恢复时间；次数用完才记 `failed`。

旧 `hibernaut.toml` 仍可加载。以下键各自触发 `UserWarning` 并被忽略，可从对应配置段删除：

| 配置段 | 已停用的键 |
| :--- | :--- |
| `[runtime]` | `poll_mode`、`poll_interval_seconds` |
| `[channels]` | `github_token_env`、`github_webhook_secret_env`、`feishu_app_id_env`、`feishu_app_secret_env`、`feishu_verification_token_env`、`feishu_default_chat_id` |
| `[projects.<name>]` | `github_poll`、`poll_labels`、`feishu_chat_id` |

`[gdrive] poll_interval_seconds` 继续控制 Drive 任务队列的轮询周期。

Switchboard 自己的配置在 `switchboard.toml`（模板 [`switchboard.example.toml`](switchboard.example.toml)）。发版或重启前先校验：`PYTHONPATH=src python3 -m switchboard.app --config switchboard.toml --check`，不建目录和数据库、不监听端口、不访问网络；通过时退出码 0，否则在 stderr 给出配置路径和字段名并以 1 退出。顶层 `shutdown_timeout_seconds`（默认 10 秒，正数，写在第一个 `[表]` 之前）是停机等待在途工作的上限，`docker stop`、systemd 等的强杀时限要比它长。Relay 与 `/mcp` 可以给每个 `consumer_id` 签自己的令牌：`[auth.relay]`、`[auth.mcp]` 只存令牌的 SHA-256，列出的 consumer 不再认共享的 `SWITCHBOARD_*_WEBHOOK_SECRET`，撤一台机器（值改成 `[]`）不影响其他机器；不配这两张表时行为不变。细节见 [`deploy/switchboard/`](deploy/switchboard/README.md)。

## 运行

长期运行用自动更新监督进程（需在一个专用的、位于 `main` 的检出里）：

```bash
python3 scripts/run_updating.py --config hibernaut.toml
```

除 `--interval`、`--wait-log-interval` 与 `--drain-timeout` 外的参数原样传给 daemon。它每 300 秒检查一次 `origin/main`，能快进时让旧 daemon 停机排空，旧 daemon 退出后再更新代码并重启；检出不干净、不在 `main` 或历史分叉时保持现状，排空期间检出被改动则跳过这次更新。origin 必须是你信任其提供可执行代码的来源。

停机（SIGINT / SIGTERM，自动更新也走这条路）分两步：先只停止认领新事件，进行中的 Run 照常跑完并写回结果（正在等 Orca 终端里 agent 结果的 Run 例外：旧进程不等它、不关终端，登记和 `runs/` 下的状态目录留给新进程接着等，agent 不会收到重复任务），期间 HTTP 入口（`/events`、`/mcp`）照常接收入库并返回 202、留给下一个进程处理，Outbox 投递、定时器和 Drive 轮询照常运行（worktree 回收清扫不再开始新一轮）；Run 全部结束后才关闭 HTTP（等已接收的请求写完）、停后台服务并退出。新进程启动后先接回这些 Run，再处理同一 Inbox 的新事件。

经 `run_updating.py` 重启时 HTTP 入口不拒绝连接：旧 daemon 停止接收后把监听 socket 交还监督进程，监督进程带着它快进、`execv`，再交给新 daemon 直接使用；这段时间到达的连接在内核 backlog（128）里排队，新 daemon 开始监听后按序处理。排队时长取决于新进程的导入与组装耗时，客户端超时须长于这段时间。Switchboard 中继（`mode = "relay"`）在旧 daemon 退出前主动断开，新 daemon 组装时立即重连，断开期间的事件由 Switchboard 暂存，重连后立即重投。不经监督进程直接运行 daemon、或第一次启动时，daemon 照旧自己绑定端口；进程内 Switchboard（`mode = "in_process"`）自己的 HTTP 端口不在交接范围内，重启期间仍会拒绝连接；它在 daemon 停机的最后排空在途工作（上限 `shutdown_timeout_seconds`）再关闭。

再发一次 SIGINT / SIGTERM（直接发给 daemon，或发给 `run_updating.py`，它会转给 daemon）则不再等待：进行中的 Run 按中断处理，不写半成品，事件回到 `pending`，由下一个进程重跑。

### 更新时会发生什么

`run_updating.py` 发现 `origin/main` 能快进后，按上面的停机两步换代码。排空等的只有本进程里还在跑的 Run，最多 `--drain-timeout` 秒（默认 600，`0` 表示一直等）：

| 停机时在做的事 | 更新时 | 新进程里 |
| :--- | :--- | :--- |
| 转给自治节点、节点声明 `keeps_runs` 的 Run | 不等。登记和 `runs/` 下的状态目录（请求与节点）留给新进程，节点上的 Run 照跑 | 启动时把同一请求（同一 `run_id`）发回原节点：还在跑就等它，跑完了直接取结果；不重跑，不重复发消息 |
| 转给没声明 `keeps_runs` 的节点（旧版本节点）的 Run | 和本机的 Run 一样等，到上限后取消；节点随连接断开中断它 | 事件回到 `pending`，新进程重跑这一批 |
| 本机的 Run（Steward、评审、本机 CLI 等） | 等它写完结果；到上限还没完，监督进程替你发第二次停止信号（日志 `Runs still in progress after …s`），Run 按中断处理 | 事件回到 `pending`，在原会话、原工作区重跑：已推的提交和已开的 PR 沿用（交付记录按任务的 `work_key` 存），被取消的 Run 不写 Outbox |
| 等 Orca 终端里 agent 结果的 Run | 不等（见上） | 接着等同一个终端 |
| 等 Orca bot 回信的 Run | 不等，回信终端不关 | 接着读同一个回信终端，不重发任务 |
| 挂起的会话（等 CI、等审批、等节点上线） | 不占 Run，不等 | 定时器或答复照常唤醒 |

节点断线（主控重启或网络中断）期间，声明 `keeps_runs` 的节点上的 Run 继续跑；这期间它要问主控的工具授权最多等 90 秒，主控回来（重发同一请求）后就在新连接上问，等不到才按拒绝处理。只有节点自己停机时它的 Run 才中断，结果记为 `interrupted`，主控取到后告知任务失败。

自治节点在 node.toml 写 `[update] mode = "pull"`（节点自己的检出）或 `"restart"`（节点直接用主控的检出）后，会在空闲时跟到主控正在跑的提交并重启，不打断在跑的 Run，也不会跑到主控前面，见 `deploy/runner/autonomous-node.example.toml`。

节点要更新到带 `keeps_runs` 的版本才不被等。主控和节点版本混跑时：新主控 + 旧节点按上表第二行；旧主控 + 新节点要避免：旧主控照旧等节点的 Run，但它断线后查不到还在跑的 Run 的回执，会把任务报失败，节点却会跑完。所以先更新主控再更新节点，回退时先回退节点。

只取消本机 Run、仍等节点会有活锁：Hibernaut 自己合并 PR 时每合并一次就排空一次，合并频繁时节点上 30–60 分钟的 SDE Run 会被反复取消、永远跑不完。所以节点上的 Run 必须靠续接，而不是靠上限。

`run_updating.py` 把 daemon 放在独立会话里运行，终端的 Ctrl-C 只到监督进程、由它转给 daemon。监督进程收到 SIGHUP（如关闭终端、断开 SSH）也按停机处理，排空后连同 daemon 一起退出。SIGKILL 无法捕获：监督进程被 `kill -9` 时 daemon 不会收到信号，会继续运行，需另行停止（`pgrep -f agent_runtime.app.main` 查找）。监督进程等 daemon 退出不设上限（不会因排空太久而强杀；更新时到 `--drain-timeout` 只是代发第二次信号，人发的停机不受它限制），但每 `--wait-log-interval` 秒（默认 60）在 stderr 记一行监督进程 PID、daemon PID 与已等待秒数；daemon 卡住不退时据此找到它，再发一次信号或手动处理。

查看版本：`PYTHONPATH=src python3 -m agent_runtime.app.main --version`。版本规则见 [`docs/process/versioning.md`](docs/process/versioning.md)。

## 文档

| 文档 | 内容 |
| :--- | :--- |
| [`docs/architecture.md`](docs/architecture.md) | 完整设计：生命周期（§1）、分层（§2）、会话与路由及各入口（§3）、执行器、评审、SDE、PR 交付、worktree、多 inbox 项目、热加载（§4）、并发与新事件策略（§5）、Switchboard（§7）、ccpeer（§9）、Taskboard（§10）、执行账本（§11）、Runner（§12）、Dashboard（§13）、Memory Hub（§14）、个人人机协作（§15）、Linux 常驻部署（§16） |
| [`docs/inbox-conventions.md`](docs/inbox-conventions.md) | Inbox 使用规范：命名、串行复用与并发分桶、依赖、非项目 Inbox 的 `workdir`、代码硬约束 |
| [`docs/taskboard.md`](docs/taskboard.md) | Taskboard 完整设计方案：职责边界、5 态状态机、DAG 解锁与异常传播、Flow 展开、与 Switchboard 的 Schema 契约、DDL 与门禁 |
| [`docs/observability-ledger-design.md`](docs/observability-ledger-design.md) | 执行账本（Observability / Ledger）设计基线：定位与边界、双层数据契约、错误分类与分流、日志与计费、重放与 Memory 闸门；接线见架构文档 §11 |
| [`docs/runner.md`](docs/runner.md) | Runner 执行面设计（v1.0 定稿）：`RunnerPort` 协议与双模传输、多节点注册与亲和、worktree 三道保险、CLI 驱动与看门狗；交互蓝图 [`docs/runner_blueprint.html`](docs/runner_blueprint.html) |
| [自治执行节点](docs/requirements/autonomous-runner-v2.md) | 每台机器一个进程，同时接收开发、独立评审、CLI 和自定义执行器。启动时把打开文件数的软上限提到 65536（launchd 默认 256，交付检查里的 `pytest -n auto` 会因此失败）。通过 `[runner.autonomous].executors` 选择，挂起后回原节点续跑。主控上做完、PR 还开着的旧任务转到节点续时，节点接着用原分支（本机有原工作树就复用，没有就从远端检出），推到原 PR，标题不变。任务结束后主控自动回收原节点写树，离线或持租时等待重试。开发 Run 跑满时限时节点保留工作树、停掉还在跑的交付检查，主控把同一批事件派回原节点接着做，连续超时 3 次才停下报告。 |
| [`docs/glossary.md`](docs/glossary.md) | 术语表（术语以它为准） |
| [`docs/requirements/system-steward.md`](docs/requirements/system-steward.md) | 系统 Steward 的需求（R/C 编号） |
| [`AGENTS.md`](AGENTS.md) | 开发规范与提交门禁 |
| [`docs/dispatch/`](docs/dispatch) | 派单模板：SDE 任务（`/events`、Drive）、独立评审 |
| [`deploy/gdrive-proxy/`](deploy/gdrive-proxy/README.md) | Drive 队列凭据代理的安装与升级（仅部署 `src/agent_runtime`）；可选的上游请求上传（只写一个指定文件夹） |
| [`deploy/dokploy-proxy/`](deploy/dokploy-proxy/README.md) | Linux 上 Dokploy 令牌的凭据代理：独立用户持令牌，按 uid 认人；hb 只读名单内接口和字段，改动只认另设的写账号 |
| [`deploy/switchboard/`](deploy/switchboard/README.md) | Switchboard 公网 VPS 容器部署（Docker Compose + Caddy 自动 TLS，或接入 Dokploy / Traefik 等已有反向代理）、GitHub App 收事件与回写评论、`scripts/onboard_project.py` 一键接入新仓库、Hibernaut 配对、按 consumer 签令牌与迁移顺序、冒烟验收、灰度切流与回滚 |
| [`deploy/taskboard/`](deploy/taskboard/README.md) | Switchboard + Taskboard 同域子路径联合部署（`/switchboard`、`/taskboard`，Dokploy / Traefik 或 Caddy）、各服务独立 ref 与配置哈希的按需更新、路由切流与一键回滚、旧域名平滑下线 |
| [`scripts/prepare_taskboard_deploy.py`](scripts/prepare_taskboard_deploy.py) | `render`：校验两份配置、生成 `TASKBOARD_MCP_TOKEN`（0600 文件，默认打码）、算配置哈希与切流状态；`smoke --base-url https://<域名>`：两个健康检查、`/taskboard/mcp` 无令牌 401、带令牌列出 7 个 `tb_*` 工具 |
| [`deploy/ccpeer/`](deploy/ccpeer/README.md) | `ccpeer` 接收端的 launchd 常驻部署（登录自启、崩溃拉起）、运行时文件、同名接收端规则与手工排查命令；`handoff = "peer"` 的项目依赖它 |
| [`deploy/linux/`](deploy/linux/README.md) | hb 在 Linux 主机（`codex-lab-sg-1`）上常驻：systemd 用户服务、GitHub App 身份的 `gh` 与 git 凭据助手（私钥只在独立用户的令牌签发方）、经 Lisa 出口的 Claude 与 magpie、Mac 配置转 Linux 版（默认影子配置）、纳管项目的 Orca 登记检查、容器验收与第 2 阶段上机步骤 |
| [`docs/adr/`](docs/adr) | 架构决策记录 |

## 开发

代码按整洁架构分四层，依赖只能由外向内：

```text
src/agent_runtime/
├── core/       # L0 领域模型 + L1 端口，只依赖标准库
├── engine/     # L2 编排：入站、Worker、定时器、Outbox 投递；只依赖 core/
├── adapters/   # L3 实现：SQLite、记忆、权限、执行器、交付、各通道
└── app/        # 配置加载与组装根（daemon、demo）
src/switchboard/  # 独立包，不依赖 agent_runtime
src/ccpeer/       # 独立包：与本机 Claude Code 会话收发消息（发送、会话发现、常驻接收端），只依赖标准库
src/taskboard/    # 独立包：多源任务归集与 DAG 编排（core/ L0、ports.py L1、engine/ L2、adapters/ L3、app/ 配置与入口），只依赖标准库与 switchboard
src/runner/       # 独立包：代码执行宿主（worktree、进程监管、CLI 驱动、反向 WebSocket 多节点调度），只依赖标准库
src/ledger/       # 独立包：执行账本与审计（独立 ledger.db、运行日志、错误分类、MCP 只读查询），只依赖标准库
src/dashboard/    # 独立包：只读本地 Web 看板（HB / TB / SB 实时总览与详情页），只依赖标准库
src/collaboration/  # 独立包：专家池、收口卡、角色记忆、通知策略、简报与 hub 看板，只依赖标准库
src/connectors/   # 独立包：外部系统连接器（凭据隔离、原子工具、硬白名单、短时 Grant 与回执；首个样板 HostBroker + SCYS），只依赖标准库
schemas/taskboard/  # Taskboard 与 Switchboard 之间事件 metadata 的 JSON Schema（Draft 2020-12）
schemas/runner/v1/  # Runner 协议（capabilities、run_request、run_result、interrupt、reclaim）的 JSON Schema（Draft 2020-12）
schemas/connectors/v1/  # 连接器 Grant 与审计回执的 JSON Schema（Draft 2020-12，ADR-0002）
schemas/v1/         # 执行账本的 AuditRecord / RunRecord（ADR-0001）、Memory Hub 与协作（收口卡、专家、简报）的 JSON Schema（Draft 2020-12）
```

测试按是否启动外部进程分在 `tests/unit/` 和 `tests/integration/`，共用工具在 `tests/support/`。开发和提交前怎么跑测试、需要时怎么串行计时，见 [AGENTS.md](AGENTS.md#5-测试要求与四道门禁)。

Steward 路由测试在配置的工作目录启动模拟 CLI，通过 MCP 调用工具。要验证终端启动、账号检查和进程清理，见 [`test_terminal_processes.py`](tests/integration/test_terminal_processes.py)。

四道门禁（交付检查和 CI 都跑这四道，CI 并行；开发时 pytest 先跑定向测试，提交前全量最多一次，见 AGENTS.md 第 5 节）：

```bash
pip install -e ".[dev]"
python -m agent_runtime.app.main --config hibernaut.toml --check   # 只校验部署配置
lint-imports   # 分层与反向依赖检查
ruff check     # 查 bug 类问题，规则在 pyproject.toml 的 [tool.ruff.lint]，不查格式
pytest -n auto --dist worksteal -v   # 单元和集成测试全量（定向测试可用 pytest -n auto $(python scripts/select_tests.py)）
pyright        # src/ 下全部包的 strict 类型检查
```

CI 中，`lint-imports`、`ruff check`、`pyright` 在独立的 `static-gates` runner 上全量运行，不等选测；pytest 按选测结果跑。选中的测试按 `scripts/ci_test_durations.json` 记录的串行耗时合计不少于 30 秒时，两台 runner 按耗时均衡分担，否则一台执行。依赖用 `uv sync --locked --extra dev` 按 `uv.lock` 安装。同一 PR 的新推送会取消还在跑的旧检查，GitHub 的 `gates` 汇总所有结果。测试耗时变化较大后，用 `pytest -p no:xdist -q tests --junitxml=<xml>` 串行跑一遍，再执行 `python -m scripts.ci_test_matrix --record <xml>` 刷新记录；没有记录的新测试文件按记录的中位耗时计，照样会跑。

单独计时一个测试文件可用 `pytest -p no:xdist -q tests/unit/test_concurrency_limits.py`。配额等待用测试时钟推进，跨线程重放仍检查线程归属。
