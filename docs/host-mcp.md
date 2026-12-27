# 本机 SCYS 只读 MCP 试点

手动运行的 Claude Code、Codex 和 Hibernaut 启动的本地原生 CLI 都可调用 SCYS（生财有术）上游 `scys-mcp` 的全部只读工具，如 `hb_scys.activityManualToc`、`hb_scys.searchTopic`；写工具一律拒绝，清单见[可用工具](#可用工具)。试点按本机 OS 用户授权，具备该用户文件访问权限的进程可以使用已登记的 grant。环境中有互不信任的用户时，各自使用独立的 OS 用户和 profile。

实现位于独立连接器包 `src/connectors/`（[ADR-0002](adr/0002-connector-layer.md)）：通用 `HostBroker`、Unix socket 传输、SCYS 只读适配与确认终端都在那里，只依赖标准库。下文的 `python -m agent_runtime.app.main host-mcp` 是 HB 的薄桥接，命令、`[runtime] host_mcp_profile` 与已登记的入口保持不变；不装 HB 时见[不经 HB 使用](#不经-hb-使用)。

## 可用工具

硬白名单是 `connectors.scys.SERVICE.tools`，客户端的 `tools/list` 只看得到这些工具，broker 也只转发这些。按上游 `scys-mcp` 2026-12-02 的 `tools/list`（96 个工具）分类：

- **放行 75 个只读工具**。分类依据是上游描述：只读取、查询、搜索或列出，没有写库、发布、点赞、收藏、关注、消耗额度等副作用。
  - 航海：`activityList`、`activitySearch`、`activityManualToc`、`activityManualDetail`、`activityManualSearch`、`activityPilotSearch`、`activity__searchPilotLives`、`activity__getPilotTranscript`、`listMyActivities`、`getMyActivityProgress`、`searchMyActivityOutputs`、`searchVisibleActivitySubmissions`、`pageVisibleActivitySubmissionComments`、`searchVisibleActivityQa`、`pageActivityCourseComments`
  - 帖子、文档与评论：`contentSearch`、`searchTopic`、`topicDetail`、`pageTopicComment`、`getUserComments`、`listMenu`、`getDocumentDetail`、`getDailyReport`、`searchTrustedContent`、`getTrustedContentSection`、`ai__listAiFeedItems`、`koc__getMaterials`
  - 深海圈与课程：`listMyDeepseaCommunities`、`searchDeepseaPublicContent`、`getDeepseaContentDetail`、`pageDeepseaContentComments`、`searchDeepseaCourses`、`getDeepseaCourseDetail`、`searchDeepseaCourseChapters`、`getDeepseaCourseChapterContent`、`pageDeepseaCourseComments`
  - 项目库：`projectLibSearch`、`projectLibDetail`、`searchProjectCases`、`listProjectCaseFilters`、`searchProjectTools`、`getProjectToolDetail`
  - 用户与本人：`userSearch`、`getProfileInfo`、`getUserRelationList`、`getMyInsight`、`getMyBenefits`、`getMySettings`、`getMyCustomerRecords`、`listMyTopicFootprints`、`listMyHighlights`、`listMyHighlightComments`、`listMyChatGroups`、`getMyChatGroupMessages`、`searchMyChatGroupMessages`
  - AI 问答记录（只读已有会话）：`qaHistoryList`、`queryAiYiRenChat`、`liuXiaoPaiHistoryList`、`queryLiuXiaoPaiChat`
  - Navigator、聚会、反馈、SkillHub、TokenRank：`searchNavigatorContent`、`getNavigatorContentDetail`、`searchNavigatorDirectory`、`listNavigatorHackathonWorks`、`searchParties`、`getPartyDetail`、`co-creation__listFeedbacks`、`co-creation__getFeedback`、`skillhubSearch`、`skillhubGetReadme`、`skillhubListComments`、`skillhubListOfficialFeedback`、`skillhubMySkills`、`skillhubCreatorRunReport`、`tokenrank__queryMyTokenrank`、`tokenrank__queryPublicTokenrank`
- **拒绝 21 个**，理由逐条写在 `connectors.scys.WRITES`：
  - 写操作：`topicLike`（点赞）、`addFavorite`（收藏）、`addCoinToTopic`（投锚）、`tokenrank__setFollowStatus`（关注）、`updateMySetting`、`co-creation__submitFeedback`、`co-creation__supplementFeedback`、`skillhubCreateComment`、`skillhubManageMySkill`、`skillhubPublish`、`skillhubPublishUploadUrl`、`skillhubReadmeImageUploadUrl`、`skillhubReplyOfficialFeedback`、`skillhubReportInstalled`、`skillhubReportRunEvent`、`skillhubUpdateReadme`
  - 会新建提问记录、消耗模型额度：`startAiYiRenChat`、`startLiuXiaoPaiChat`、`startShengcaiAiChat`
  - 拿不准、按写处理：`skillhubCreateGuide`、`skillhubInstallGuide`（发布、安装流程的第一步，后者说明会记录 targets 供审计）

参数校验：`contentSearch` 保持原有窄契约，只收 1 到 256 字的 `keyword`，固定返回一条精简结果。其余工具按 `src/connectors/scys_tools.json` 里钉住的上游 `inputSchema` 校验（`connectors.guard.schema_arguments`）：只收声明过的参数，必填项要有，类型、`enum`、`pattern`（按 JSON Schema 语义，`\d` 只认 ASCII 数字）、`minimum`/`maximum`、长度和 `int32` 范围都要满足；上游没给上限的字符串最长 2000 字、数组最多 50 项。快照里出现校验器不认识的约束时，模块加载即失败，不会静默放过。通过的参数原样转发。

上游增删或改了工具时，先把新的写工具加进 `WRITES`，再在仓库根目录运行 `python scripts/scys_tools_snapshot.py --date <日期>` 重新钉快照（只读元数据，不调用工具），审 diff 后提交。上游列表里任一工具没被分类，或 `WRITES` 里的工具已不在上游，模块加载就会失败。

## 主机登记

使用已安装 Hibernaut 的长期保留的 Python 环境。在**已有 SCYS 授权的 Codex 用户**下运行。该用户的现有 Codex daemon 须可用，原生注册 `scys-mcp` 指向 `https://mcp.scys.com`。先确认所用账号。试点没有 OAuth 登录步骤。

```sh
P="$HOME/.hb-scys"
python -m agent_runtime.app.main host-mcp register "$P"
python -m agent_runtime.app.main host-mcp serve "$P"
```

`register` 新建 0700 目录、服务清单和 0600 本地 grant。已有目录会被保留。默认取登记当时的 `CODEX_HOME`，未设置时取 `~/.codex`。其他已授权的 Codex profile 可显式指定 `--codex-home /absolute/path`。请在可信目录下登记。若客户端已有 `hb_scys`，登记时用 `--name hb_scys_pilot` 选择空闲名称。隔离测试可将预期源指定为 `--origin http://127.0.0.1:PORT`。

`serve` 在前台持有本机 Unix socket。首次获准调用时，它连接该 Codex home 的标准控制 socket，在其 daemon 内创建一个专用、临时、只读的线程。HB 在这个线程上直接调用 MCP。上游请求和 OAuth 刷新都由现有 Codex 执行。服务端对每个请求在 stderr 写一行 `connector-receipt <JSON>` 回执（格式见 `schemas/connectors/v1/receipt.schema.json`），只记服务、工具、参数与返回内容的 SHA-256、结果和拒绝原因，不记参数和返回内容。HB 重新核对生效的注册、源站和工具策略，专用线程关闭其他已配置的 MCP 和插件。上游要求确认、拒绝访问或不可达时，本次调用失败。遇到限流，返回并保存上游的 `retryAfterSeconds` 截止时间。Codex daemon 自动更新时会重启，留下的控制连接已断：请求在发出工具调用之前就失败时，HB 重新连接一次，建新的专用线程，再走一遍核对和调用。工具调用已经发出后连接中断，HB 放弃该次调用、不重发，下次请求重新建立连接。daemon 没在运行时调用失败（`unavailable`），HB 不负责拉起 daemon。正常退出会取消对专用线程的订阅，重启后建立新线程。

## 手动客户端

在希望提供此工具的项目目录中登记 Claude 的本地项目入口；Codex 的原生命令会在**选定的客户端 profile**内登记。下例使用预先创建的隔离客户端目录。保留相同的工作目录和 profile 启动客户端。

```sh
CLAUDE_CONFIG_DIR=/absolute/isolated/claude python -m agent_runtime.app.main host-mcp install "$P" claude
CODEX_HOME=/absolute/isolated/codex python -m agent_runtime.app.main host-mcp install "$P" codex
```

入口记录 Python 解释器、HB 模块、已登记的 profile 路径和服务 ID。安装命令和托管启动前直接读取客户端自己的 MCP 配置（Claude 的 `.claude.json` 与项目 `.mcp.json`，Codex 的 `config.toml`）：已有同名项会退出，任何已识别配置中都没有这个名称时才安装，配置无法解析或结构未知时拒绝操作。客户端继续按其本身的规则展示工具、检查权限和请求批准。

## HB 托管客户端

在隔离的 `hibernaut.toml` 的现有 `[runtime]` 内添加一行。使用已有的本地 `[executors.*]` CLI 模板。下面给出一个最小配置片段。

```toml
[runtime]
host_mcp_profile = "/absolute/path/to/.hb-scys"

[executors.claude]
command = "claude"
args = ["-p", "{prompt}"]

[executors.codex]
command = "codex"
args = ["exec", "{prompt}"]
```

本机 `LocalCLIExecutor` 在启动或续接时给 Claude 合并 `--mcp-config`，给 Codex 追加单个服务器的 `-c` 配置。磁盘上的客户端配置继续由客户端管理；同名原有项优先。该试点针对本机原生 CLI 子进程。Runner、Orca 自管启动和角色专用执行器沿用各自的工具策略。

## Claude 本人逐次审批

交互式 Claude 在自己的界面显示权限提示。对于手动或 HB 模板启动的 `claude -p`，可以让同一台主机上的使用者在专用终端逐次决定 SCYS 调用。先在该客户端项目目录、同一隔离 `CLAUDE_CONFIG_DIR` 下登记独立的原生审批工具；若已有审批处理器，继续使用原处理器。

```sh
python -m agent_runtime.app.main host-mcp install "$P" claude --approval-prompt
python -m agent_runtime.app.main host-mcp serve "$P" --claude-approvals
```

Claude 每个打印模式进程只使用一个审批处理器。请将这个处理器限定在试点专用会话或执行器模板；它拒绝其他工具的询问。先在该隔离项目核对工具入口指向本次 HB profile。

在另一终端的 Claude 命令，或该项目 HB 的 `[executors.claude].args` 中显式添加 `--permission-prompt-tool mcp__hb_scys_approval__confirm`。自定义登记名时把 `hb_scys` 换成实际名称。审批工具必须登记在 Claude 启动时的项目目录和 profile。同名登记会报错。普通 `serve` 和其他执行器继续沿用自己的审批设置。

Claude 只有在原生策略要求询问时才调用处理器。审批终端显示工具名、参数和本次确认码。输入确认码并回车仅批准这一次，直接回车拒绝；40 秒未答、关闭终端、撤权或其他工具的请求均拒绝。收到明确拒绝后结束该次请求。实际调用仍须通过 HB 授权和 Codex 原生授权。关于原生交互见 [Claude 审批文档](https://code.claude.com/docs/en/agent-sdk/user-input)。

## 不经 HB 使用

只装 `connectors` 包时（标准库即可，不需要 `agent_runtime`），用 `python -m connectors` 完成同样的登记与服务，默认登记名为 `host_scys`：

```sh
P="$HOME/.scys-host"
python -m connectors register "$P"
python -m connectors serve "$P"            # 加 --claude-approvals 在前台终端逐次确认
python -m connectors entry "$P"            # 打印 stdio 入口 JSON
claude mcp add-json --scope local host_scys "$(python -m connectors entry "$P")"
python -m connectors revoke "$P"
```

要让本机所有项目都能用，把 `--scope local` 换成 `--scope user`。长期使用时把 `serve` 交给 launchd 这类守护进程常驻（崩溃后拉起），`-I` 入口要求解释器的 site-packages 里装有本仓库（如仓库的 `.venv`）；解释器需 Python 3.10 以上。

独立运行时连接器的策略只有代码里的硬白名单（`connectors.guard.Allowlist`）。嵌入方可给 `HostBroker` 传入 `grants=GrantVerifier(key)`，此后每次调用须带控制面签发的短时 Grant（`call_grant`，绑定服务、工具与参数哈希，默认 60 秒，同一 Grant 只能用一次）。

## 只读 Gmail

`gmail_search(query, max_results)` 接受 Gmail 搜索语法，默认返回最多 10 封，可指定 1 至 20 封。每条结果含 `id`、`from`、`subject`、`date` 和 `labels`。`gmail_get(message_id)` 检查唯一的 `From` 邮箱，域名精确命中 `12306.cn`、`ctrip.com`、`fliggy.com`、`airchina.com.cn` 或 `marriott.com` 才读取内联纯文本或 HTML 正文。子域名需要单独列入。拒绝取正文时回执为 `refused`。两个工具都不提供摘要、附件下载或写操作。

在装有连接器的 Python 环境里登记专用 profile。按 `private_mail_infra` 的 `docs/backup-and-recovery.md`「1Password 与 Gmail OAuth 迁移」定位已有的 `gmail.readonly` 授权。在仓库外准备 `op run` 的环境引用文件，将 `GMAIL_CLIENT_ID`、`GMAIL_CLIENT_SECRET`、`GMAIL_REFRESH_TOKEN` 分别映射到已有字段的 `op://` 引用。若三项存放在一个 Google authorized-user JSON 中，将 `GMAIL_AUTHORIZED_USER_JSON` 映射到该文档即可。只给 `serve` 注入凭据。若需重新授权、新建条目或扩大 scope，先请账户所有者决定。

```sh
P="$HOME/.gmail-host"
python -m connectors register "$P" --service gmail
op run --env-file=/absolute/path/to/gmail-refs.env -- python -I -m connectors serve "$P"
```

在另一终端、同一个 Python 环境里，为 Claude Code 和 Codex 登记同一入口。`--scope user` 让 Claude Code 在本机各项目中可用。

```sh
P="$HOME/.gmail-host"
claude mcp add-json --scope user host_gmail "$(python -m connectors entry "$P")"
codex mcp add host_gmail -- "$(python -c 'import sys; print(sys.executable)')" -I -m connectors connect "$P" gmail
```

合并后的实邮验收从仓库根目录运行 `python scripts/verify_gmail_connector.py "$P"`。程序通过本机 socket 搜索行程确认并检查正文非空，再搜索白名单外邮件并检查域名拒绝。可以用 `--travel-query` 指定本机的行程搜索条件。退出码 0 表示两项均通过，标准输出只有数量和结果，可以直接贴到 issue。撤销访问使用 `python -m connectors revoke "$P"`，然后停止 `serve`。

## 退出

1. 执行 `python -m agent_runtime.app.main host-mcp revoke "$P"`。在途请求可能完成，后续请求被拒绝。停止前台 `serve` 进程。
2. 从 HB 配置移除 `host_mcp_profile`，让后续启动退出试点。
3. 在原 profile 和 Claude 的原项目目录执行 `claude mcp get hb_scys`、`codex mcp get hb_scys`。只移除仍指向本次 HB profile 的试点入口，命令分别是 `claude mcp remove hb_scys --scope local`、`codex mcp remove hb_scys`。使用自定义名称时换为登记名。如另登记了本人审批入口，再执行 `claude mcp remove hb_scys_approval --scope local`，并从模板移除对应的 `--permission-prompt-tool`。保留原生 `scys-mcp` 及其账号授权。

## 验证

`pytest tests/unit/host_mcp tests/unit/connectors_grant tests/unit/connectors_host_sample tests/integration/host_mcp tests/integration/connectors_standalone`。`connectors_standalone` 以 `python -I -S`（不加载 site-packages）只挂 `connectors` 一个包，跑通登记、入口、MCP stdio 往返与撤销。原生往返测试使用本地无凭据 HTTP MCP、独立客户端目录、真实 Claude Code 和 Codex，以及同进程的 HB 本地执行器。两种二进制均可用时才运行此集成用例。本地验证使用 Claude Code 2.1.332、Codex 0.172.0。业务账号的真实查询须按试点授权单独验收。

控制协议及单个凭据刷新事务的实现见 [Codex 0.172.0 app-server](https://github.com/openai/codex/tree/rust-v0.172.0/codex-rs/app-server) 和 [Codex OAuth 刷新锁](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/rmcp-client/src/oauth/refresh_lock.rs)。
