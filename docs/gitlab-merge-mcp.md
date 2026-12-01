# 通过权限中心申请合并一个 GitLab MR

`hb_gitlab.request_merge` 提交一份本人审批。输入为 `project_path`、正整数 `mr_iid`、40 位小写 `expected_head_sha`、卡片短句 `summary`（单行、60 字以内）、`reason` 和 `recovery`（各 1–2000 字）。项目必须同时在主机 profile 和中心登记的 `gitlab/merge_infra_mr` 白名单中。动作、GitLab 地址、凭据、审批人、合并方式均由中心控制。

`hb_gitlab.merge_status` 只收 `{"id":"exec-…"}`。申请返回 ID 后即可结束本轮。中心独立投递飞书卡片、等待本人决定并执行；HB 的 Worker 无需持有租约等待，也无需再建一张 HB 审批卡。可在会话转录或任务回执中保留原 ID。

| 状态 | 调用方看到的事实 |
| --- | --- |
| `pending` | 已登记，等待中心处理或本人决定 |
| `approved-executing` | 本人已批准，中心正在执行 |
| `completed` | GitLab 返回 `state=merged`，且 `result.sha` 等于获批 head。使用快进合并时可无 `merge_commit_sha` |
| `denied` / `expired` | 已拒绝或申请过期 |
| `failed` | 中心报告失败，例如卡片最终投递失败、head 改变或 GitLab 预检失败 |
| `uncertain` | 最终结果尚待核实。用原 ID 续查，让中心只读核对 GitLab |

提交回执丢失时，**在原会话重发完全相同的六个字段**。同一 owner、项目、IID、head 的重试键固定，中心原子返回原申请（含终态）；改写理由或恢复说明会发生内容冲突。新提交需要新的 head 和新的业务审批。

## 启用

中心须已部署 `/v1/hibernaut/gitlab/merge-requests`，注册合并动作、GitLab 项目与审批人，并配置专用 HB bearer 的 SHA-256 摘要 `GRANT_HB_MERGE_TOKEN_SHA256`。旧中心返回 404。隔离联调使用已合入的中心提交 `10368e86`。提交前与执行前，中心都要求该源 head 对应的 GitLab 流水线有正整数 ID，状态为 `success`。首次提交时缺少该证据会返回 409，不登记申请也不发卡。已发卡后流水线转为失败，批准结果为 `failed`，中心跳过合并。409 也可能是 MR 目标或重试字段冲突，须按原申请核对。GitLab token 只在中心持有。

1. 给外置代理独立的服务身份，挂载专用中心 bearer 和另一份随机代理客户端 token（私有文件，0600）。中心与通用机器调用所用凭据应各自独立。以代理用户在受控服务目录运行：

   ```sh
   python -I -m agent_runtime.adapters.credential_proxy.gitlab_merge \
     --port 8798 --center https://grant.example.org \
     --client-token-file /run/secrets/hb-proxy-client \
     --center-token-file /run/secrets/hb-merge-upstream
   ```

   代理只听回环地址。云上可与可信启动器同 pod，或在私有网络前置 TLS。它只转发这个 v1 路由的 POST 与按 ID 的 GET，拒绝重定向。也可用现有凭据代理提供等价的 `/proxy/grant-console` 路由。

2. 可信启动器使用 0700 的绝对目录，下称 `$P`。让密钥管理器把代理客户端 token 挂载为 `$P/proxy-token`（0600）。在 `$P/merge.toml` 指定代理地址和本站允许的项目，例如：

   ```toml
   proxy_url = "http://127.0.0.1:8798"
   projects = ["example/infra"]
   ```

   此目录属于**启动器的信任边界**。客户端工具的文件系统沙箱必须隔离这个目录、服务密钥、其他会话的进程和 socket。主机上完全互信的单用户进程共享同一个 OS 安全主体。面向互不信任的 agent，请使用容器或 OS 沙箱隔离；在隔离建立前保持关闭。把 profile 放到项目的可读目录会让 shell 工具取得代理身份。客户端只需要 Python 安装、自己的原生 profile 和启动器给本次运行分配的 Unix socket。

3. 手动运行时从项目目录启动其原生客户端。记录启动器在 stderr 打印的 32 位会话句柄。每次新开均分配一个新句柄。示例：

   ```sh
   python -m agent_runtime.app.main host-mcp launch-merge "$P" codex
   python -m agent_runtime.app.main host-mcp launch-merge "$P" claude
   ```

   断开后，在同一工作目录、同一客户端上显式续接原授权会话。需要续接原生转录时，一并传入该客户端的 resume 参数，例如：

   ```sh
   python -m agent_runtime.app.main host-mcp launch-merge "$P" --resume-binding "$HANDLE" codex resume "$THREAD_ID"
   ```

4. HB 托管时，在已有配置中添加以下行，并按常规重新加载运行时。仅本地 `LocalCLIExecutor` 启动的原生 Claude/Codex 接入。已有 SCYS profile 可以并用。

   ```toml
   [runtime]
   gitlab_merge_profile = "/run/hibernaut/gitlab-merge"
   ```

   HB 从已绑定的 Inbox、客户端和持久化 `session_id` 生成中心请求头。手动入口使用客户端名与启动器签发的会话句柄。每次运行都有独立的短期 socket 和随机能力令牌，会话结束后失效。MCP 参数只含业务字段。恢复时启动器重新绑定同一 owner；其他 owner 即使知道 ID 也得到 404。

   保留原生客户端工具策略。对于无人值守的专用 Claude profile，可只预先放行 `mcp__hb_gitlab__request_merge` 和 `mcp__hb_gitlab__merge_status`。每次业务批准仍由中心飞书卡片完成。HB 的 `PermissionPort.check()` 返回 block/defer 时停在本机。

## 验证与回退

用 `pytest tests/unit/gitlab_merge_receipts tests/unit/gitlab_merge_proxy tests/integration/gitlab_merge_native` 验证输入、权限、重试和四条原生路径。集成测试使用临时客户端目录、真实双端 CLI、真实 HB 凭据代理与回环模拟中心，无模型回合。缺任一原生 CLI 时该用例会跳过。

双仓隔离联调使用真实中心 HTTP 入口、模拟飞书本人回调与模拟 GitLab。观察到同一申请从 pending 经 approved-executing 到已合并，以及拒绝、审批后换 head、过期、PUT 回执丢失后的同 ID 核对、持续待审六种场景。另以运行中的流水线提交，收到 HTTP 409；以绿色流水线提交后将其改为失败，原卡批准后得到 failed。七份已登记申请重放均返回各自原 ID，七次跨会话 GET 均为 404。

退出时关闭手动启动的客户端，移除 HB 的 `gitlab_merge_profile` 并重载。需立即停用提交与查询时停止凭据代理，必要时由中心撤销专用 bearer。已在中心登记的申请需在中心核对状态，对待审申请在原卡拒绝。已经执行的 GitLab 合并通过新的 revert MR 回退，随后核验部署与数据状态。

真实试点需由项目负责人指定 MR，先只读核对链接、source head、目标分支、变更路径、部署影响和可执行的 revert 步骤，然后提交一次。审批人在原卡核对项目、IID、head 和恢复办法。完成后交叉核对中心结果与 GitLab 的同一 MR、同一 head、merged 状态，再确认部署健康。本仓收录的是隔离验证记录。
