# Hibernaut 在 Linux 上常驻（方案 B）

让 Hibernaut（hb）脱离 Mac，在一台 Linux 主机上全天运行。目标主机是 `codex-lab-sg-1`（AWS 新加坡，t4g.xlarge，4 核 16 GB，arm64，Ubuntu 24.04）。本目录只有部署文件和验收脚本，Mac 上的 hb 不读其中任何一个：新行为都由平台或这些文件打开，macOS 的默认值不变。

## 主机上的布局

hb 用自己的系统用户 `hibernaut`：无 sudo，不在 docker 组，家目录 0700。它读不到同机其他用户（如 `ledger`）的家目录，也不需要读。路径和 Mac 保持一致，workspace 里的脚本不用改路径：

| 路径 | 内容 |
| :--- | :--- |
| `~/workspace` | `kun-g/workspace` 的克隆，只跟随 origin/main（`hibernaut-workspace-pull.timer`，每 10 分钟快进一次）。`raw/` 等不进 git 的资料不上这台机器 |
| `~/workspace/runtime/repos/hibernaut` | hb 的检出，也是 `projects.hibernaut` 的主检出；`hibernaut.toml`、`hibernaut.db` 在这里。检出里只放 git 跟踪或已忽略的文件；备份等临时文件放在检出外面，否则自动更新会跳过（日志 `Skipping update: expected a clean main checkout`） |
| `~/workspace/runtime/repos/<项目>` | 其他纳管项目的主检出 |
| `~/orca/workspaces/` | Orca 建的任务 worktree |
| `~/.config/hibernaut/` | 0700。令牌和环境文件，见下表 |
| `~/.local/lib/hibernaut-bin` | 指向本目录 `bin/` 的链接，排在所有服务的 `PATH` 最前 |
| `~/.local/share/hibernaut-dashboard/releases/` | 看板的发布目录：`<sha12>` 由 `hibernaut-dashboard-follow.timer` 按主控检出的提交导出，`current` 是在跑的，`previous` 是上一版（[看板跟主控自动发布](#看板跟主控自动发布)）；观测清单在 `~/.config/hibernaut/dashboard/fleet.toml` |

## 组件

`install.sh` 把 `systemd/` 下的单元装成用户服务（`systemctl --user`），断电或重启后不需要人：

| 单元 | 作用 |
| :--- | :--- |
| `hibernaut-lisa-proxy` | `sslocal`（shadowsocks-rust）在 127.0.0.1:7890 开 HTTP 代理，经 Shadowsocks 到 Lisa。只有 Claude 和 magpie 用它 |
| `hibernaut-orca` | `orca serve --bind 127.0.0.1 --no-pairing --supervise`。终端继承这个服务的环境，所以 `PATH` 写在这里（方案 B L8）；`orca.env` 给每个终端设内存上限 |
| `hibernaut-ccpeer` | ccpeer 接收端 `hibernaut`，`handoff = "peer"` 的项目靠它收结果 |
| `hibernaut-magpie` | `magpie serve`（127.0.0.1:3425），GPT 模型的网关；它对 ChatGPT 的请求经 Lisa（`magpie-proxy.env`） |
| `hibernaut-memory-model-proxy` | 记忆整理的模型出口（127.0.0.1:8797），`forward.py` 从 Mac 的 `~/.config/hibernaut/memory-model-proxy/` 拷来，里面没有密钥。它每次请求读 magpie 的调用方密钥文件 `~/.config/magpie/caller-keys.json`，取名为 `Magpie` 的那把去调 magpie；主机的 magpie 里没建这把密钥时文件不存在，代理对每个请求都回 502（codex-lab 上云后就是这样，记忆整理一次没成功）。所以先在主机的 magpie 建好这把密钥，再在 `hibernaut.toml` 设 `[memory_hub] tidy_model`；codex-lab 从 2026-12-06 起 `tidy_model = ""`，记忆整理是关着的 |
| `hibernaut` | `bin/run-hibernaut` → `scripts/run_updating.py`，和 Mac 一样自动快进 main |
| `hibernaut-workspace-pull.timer` | 快进 `~/workspace`；快进不了就失败并写明原因 |
| `hibernaut-gemini-gateway`、`hibernaut-gemini-tunnel` | Gemini 的 MCP 入口和它的 Cloudflare 隧道。同一条隧道只能一端在跑，切换（第 4 阶段）时才用 `--with-gemini` 打开 |

`hibernaut-ai-quota.service` 和 `.timer`（每 15 分钟跑 `~/workspace/runtime/tools/ai_quota` 的 `collect`，给 model_policy 和 idle_work 读额度）不在 `systemd/` 里，是第 4 阶段切换时手工装的，在主机的 `~/.config/systemd/user/`。主机不采的家用 `Environment=AI_QUOTA_SKIP_PROVIDERS=<逗号分隔的提供方>` 跳过：这几家不记读数也不记错误，不让单元因它们失败。codex-lab 设的是 `claude`：按「Claude 订阅只在 MBP 用」不在这台登 Claude，magpie 的 Claude 卡片一直报未登录，不跳过的话单元每次都以退出码 1 失败。改完 `systemctl --user daemon-reload`，下一次定时运行生效。

GitHub App 的令牌签发方是系统服务，用 [`install-github-app-broker.sh`](install-github-app-broker.sh) 安装（要 sudo，见下节）。Drive 队列的凭据代理也是系统服务，用 [`deploy/gdrive-proxy/install.sh`](../gdrive-proxy/README.md) 安装（要 sudo，`--hb-user hibernaut`）。

`bin/` 里的命令：

| 命令 | 作用 |
| :--- | :--- |
| `gh` | 以 GitHub App 身份运行真正的 gh（`/usr/bin/gh`，2.50.0 以上），令牌来自签发方，见下节 |
| `git-credential-hibernaut` | git 的凭据助手：访问 `https://github.com/<owner>/<repo>` 时，向签发方要 App 的安装令牌 |
| `claude` | 读 `claude-proxy.env` 再启动 `~/.local/bin/claude`，让 Claude 只从 Lisa 出去；文件不在就拒绝启动，不会改走本机 IP |
| `run-hibernaut` | systemd 的启动脚本：Switchboard 令牌来自 `hb.env`（0400，`EnvironmentFile=`，切换时才写），本机令牌读 `mcp-token`、`collaboration-hub.token`；不碰钥匙串 |
| `workspace-pull` | 干净且在 main 上时 `git merge --ff-only`；做不到就退出码 1 并说明原因。设了 `HIBERNAUT_WORKSPACE_PULL_STATUS` 时每次把结果写成一行（`ok <sha>` 或 `fail <原因>`），单元默认写到 `~/.local/state/hibernaut/workspace-pull.status`，供看板的 `/healthz` 读 |

## GitHub 身份：只有 App

这台机器上不放任何个人令牌（Kun 2026-12-01 定）。hb 的交付（推送、开 PR、合并）、Steward 和 SDE 会话里的 `gh` 和 git，都以 App 身份进行。App 私钥只在一个单独的签发方手里，`hibernaut` 用户和它起的所有进程（包括 agent）都只拿到令牌：

- **签发方**（`hibernaut-github-app.service`，系统服务，用户 `hb-github-app`，代码 `src/switchboard/github_app_broker.py`）：
  - 只有它能读私钥 `/etc/hibernaut-github-app/app.pem`（属主 `hb-github-app`，0400）。
  - 代码拷在 root 所有的 `/opt/hibernaut-github-app`，不从 hb 能改的检出里运行。
  - 在 `/run/hibernaut-github-app/broker.sock` 上收请求 `{"repo": "owner/name"}`，用 `SO_PEERCRED` 核对调用方的 uid：只答复 `ALLOWED_USERS`（`hibernaut`），同机的 `ledger` 等其他用户一律拒绝。
  - 仓库所有者不在 `OWNERS` 里时拒绝，不问 GitHub；否则签 JWT，换一枚**只含这一个仓库**的安装令牌，在内存里缓存到过期前 10 分钟。
  - 用 [`install-github-app-broker.sh`](install-github-app-broker.sh) 安装（sudo），从管理员自己的检出运行：检出里要拷进 `/opt` 的文件属于 `hibernaut`、或者组和其他人可写时，它停下。它先确认私钥文件是 0400 或 0600，否则停下（签发方启动时也只认这两种权限）；装好后用 `hibernaut` 身份验证读不到私钥。`--hb-user` 是 `ledger` 或 `root` 时直接拒绝。
- **`gh`** 是本目录的 `bin/gh`：
  - 从命令里找出目标仓库：`-R`、`repos/<owner>/<repo>` 接口路径、PR 链接、`GH_REPO`，最后是当前检出的 origin。
  - 向签发方要该仓库的令牌，以 `GH_TOKEN` 交给真正的 gh。
  - gh 另用一个空的配置目录，碰不到任何别的登录。
- **git** 经 `git-credential-hibernaut` 向签发方要令牌。`hibernaut` 的 `~/.gitconfig` 用绝对路径指向它，带 `useHttpPath`，不依赖 PATH：
  - `install-github-app-broker.sh` 同时把客户端（`gh` 和凭据助手）装进 root 所有的 `/opt/hibernaut-github-app/bin`，并先指向那里的助手。这样 hb 还没有检出时，`hibernaut` 就能以 App 身份克隆私有仓库。
  - `install.sh` 之后改指向检出里的助手（`~/.local/lib/hibernaut-bin/git-credential-hibernaut`），随 hb 更新。
- **hb 这边的配置** `~/.config/hibernaut/github-app.env`（模板 `config/github-app.env.example`）是可选的，只写签发方的 socket 和真正的 gh 路径，里面没有任何秘密。签发方的配置在 `/etc/hibernaut-github-app/broker.env`（模板 `config/github-app-broker.env.example`）。
- **提交作者**设成 App 的机器人账号：
  - `git config --global user.name '<App 名>[bot]'`
  - `git config --global user.email '<bot 用户 ID>+<App 名>[bot]@users.noreply.github.com'`
  - 两个值都是公开的，见 workspace `runtime/tools/agent_github_identity/config.json`。

PR 作者因此变成 App。`kun-g/hibernaut` 已有先例（2026-12-01 读）：
- PR #163 的作者和合并人都是 `app/lambdatheory-agent`，`pull_request` 触发的 CI 照常运行并通过。
- 仓库的 `Main` 规则集是停用状态，`main` 没有分支保护。
- Switchboard 丢弃 Bot 写的评论，所以 hb 用 App 发的评论不会回流成新事件。

App 做不到的：在个人账号下建仓库（`gh repo create kun-g/...` 需要用户令牌）。Ash 的建仓工具（`[repo_tools]`）在这台机器上会失败。要么在 Mac 上由 Kun 建，要么只在装了 App 的组织下建。

### gh 要 2.50.0 以上

hb 用 `gh pr checks --json name,state,bucket,link` 查合并前的检查。`--json` 是 gh 2.50.0 加的（cli/cli#9079），Ubuntu 24.04 自带的 gh 是 2.45.0，不能用。

gh 要从 GitHub 自己的 apt 源装（之后 `apt upgrade` 会跟着升级）：

```bash
sudo install -d -m 0755 /etc/apt/keyrings
curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg | sudo tee /etc/apt/keyrings/githubcli-archive-keyring.gpg >/dev/null
sudo chmod go+r /etc/apt/keyrings/githubcli-archive-keyring.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
  | sudo tee /etc/apt/sources.list.d/github-cli.list >/dev/null
sudo apt update && sudo apt install gh      # 已装 Ubuntu 的 2.45.0 时同样执行，会换成这个源的版本
gh --version                               # 2.50.0 以上
```

`install.sh` 会检查这个版本，低于 2.50.0 或找不到 gh 都会停下。

## 出口：Claude 和 ChatGPT 都经 Lisa

账号只从一个固定出口出去，和 Mac 上一样。
- `hibernaut-lisa-proxy` 读 `lisa-shadowsocks.json`（0600，模板 `config/lisa-shadowsocks.json.example`），在本机开 HTTP 代理。
- `claude-proxy.env` 和 `magpie-proxy.env` 指向这个代理，`NO_PROXY` 留给本机的 magpie 和 hb。
- 其他工具（git、uv、apt）直连。

本地开的是 HTTP 端口，因为 Claude Code 不接受 SOCKS 代理。

## Claude Code 的目录信任

Linux 版 Claude Code 对每个新 worktree 都先问一次「是否信任这个目录」，上级目录已信任也照样问（2026-12-01 在 codex-lab-sg-1 上实测，Claude Code 2.1.333）。SDE 会话停在这个提示上就不会登记 peer 会话，hb 等 120 秒后报失败。所以 Linux 上 hb 启动交互式 Claude Code 前，`claude_gate.py` 先把这个 worktree 记进 `~/.claude.json` 的已信任目录；Orca 自己启动 agent 时也这么做。
- 只登记当前这个任务的 worktree：按任务的工作区键查记录，记录是 `ready`、目录名 `hb-*`、分支 `hb/*`、git 列为该分支的 worktree。别的任务的 worktree、别的目录不登记，日志里写原因。
- 只登记建 worktree 时记下的规范路径。记录里的路径被换成软链接，或者给的路径解析后不是它，都拒绝。
- 写入前取和 Claude Code 相同的锁（`~/.claude.json.lock`），锁内重读再写，正在运行的会话同时保存配置也不会丢内容。持锁期间每秒续租；写入前核对锁还是自己的，不是就不写，也不删别人的锁。取锁总共最多等 15 秒，超时放弃，在终端打一条 WARNING。

## 安装只动 hb 自己的用户

同一台机器上还有 `ledger` 用户。`install.sh` 不碰别人的东西，遇到下面任何一种情况就停下、不写任何文件：
- `--user` 是 `ledger` 或 `root`。
- 运行它的用户不是 `--user`（默认 `hibernaut`）。
- `HOME` 不是这个用户在 passwd 里的家目录。
- 检出不在这个家目录里，或者属主不是这个用户。
- `~/.config/hibernaut/` 里存放密钥的文件（`hb.env`、`mcp-token`、`collaboration-hub.token`、`lisa-shadowsocks.json`）属主不是这个用户，或者权限不是 0400 或 0600。
- gh 低于 2.50.0。
- `hb.env` 里写了 `SWITCHBOARD_*`，而检出里的 `hibernaut.toml` 不是 `--live` 生成的（还没有配置也算）。

所有路径都从 passwd 取，不信 `HOME`。git 设置用 `git config --file <家目录>/.gitconfig` 写，不用 `--global`。

## Dokploy：只经凭据代理

Linux 上没有钥匙串，令牌文件放在 `hibernaut` 用户下，影子任务也读得到。所以 Dokploy 的令牌和 GitHub App 私钥一样，交给一个单独的用户：

- **凭据代理**（`hibernaut-dokploy-proxy.service`，系统服务，用户 `hb-dokploy`，代码 `src/agent_runtime/adapters/credential_proxy/dokploy.py`）：
  - 只有它能读令牌 `/etc/hibernaut-dokploy-proxy/token`（属主 `hb-dokploy`，0400；目录 0750，`hibernaut` 进不去）。
  - 代码拷在 root 所有的 `/opt/hibernaut-dokploy-proxy`，不从 hb 能改的检出里运行。
  - 在 `127.0.0.1:9200` 收请求，先认人：
    - 调用方的 uid（查内核的 `/proc/net/tcp`）只能是 `hibernaut` 或写账号，`x-api-key` 要等于这个账号自己的令牌。本机端口谁都连得上，`dokploy-api.sh` 运行时 curl 的命令行里有令牌，`ps` 看得到。所以只凭令牌不够，`ledger`、`codex` 拿到它也被拒绝。
    - 路径只能是 `/api/<服务>.<方法>`。
    - 没配 `ALLOWED_UID` 时代理不启动。两个 uid 都按整数解析和比较，`01003` 和 `1003` 算同一个；解析不了（非 ASCII 数字、带符号、超出范围）也不启动。
  - **hb 只能读，读也只读一份名单**（`READS`）：项目、环境、应用和 compose 的 `.one`、域名、部署记录、容器、健康和版本。名单外的读接口返回 403。
  - **返回的字段也按名单**（`FIELDS`）：只留 ID、名字、状态、时间、域名、镜像、分支这类字段，任何层级都一样。
    - 环境变量、build 参数、各种密码、git 地址、镜像仓库、挂载内容一律去掉。
    - 描述、部署标题、错误消息这类自由文本也去掉，人或 Dokploy 可能把令牌写在里面。
    - 字符串里 `协议://用户:密码@` 的凭据打成 `<redacted>`。
    - Dokploy 报错时，代理只回固定摘要：状态码和错误类别（如 `{"error": "not_found", "status": 404}`）；回的不是 JSON 时同样只回摘要。
    - 所以影子任务经代理也看不到应用的密码、环境变量和自由文本。
  - **改动只认写账号**：POST（部署、改环境变量、建域名）只在调用方是写账号、带写账号的令牌时转发。`hibernaut` 的所有任务同属一个 uid，就算伪造一次批准，拿着 hb 的令牌也只能读。没装写账号时，谁都改不了。
  - 转发时换上真令牌（默认 `https://flashflock.com`），不跟随重定向，日志只记方法、路径和状态码。
  - 未定（AI 建议，等 Kun 定）：hb 批准后的部署（`run_held`）在 Linux 上怎么交给写账号执行，这个 PR 没做。在那之前，Linux 上的 hb 只能读，部署由人以写账号执行。
- **hb 这边**：`make_config.py` 在 `[ops_tools]` 里写上 `dokploy_proxy_url = "http://127.0.0.1:9200"` 和 `dokploy_proxy_token_file = "~/.config/hibernaut/dokploy-proxy.token"`。
  - 运维工具（`ops_tools.py`）跑 `dokploy-api.sh` 时，把 `DOKPLOY_BASE_URL` 设成代理，`DOKPLOY_API_TOKEN` 设成客户端令牌，并去掉 `DOKPLOY_ENV_FILE`。
  - 脚本本身不用改，它照常加 `/api` 和 `x-api-key`。
  - Linux 上没配代理时，运维工具直接报错，不会退回去找钥匙串或文件。
  - macOS 不配这两项，脚本照旧读钥匙串，行为不变。
- 用 [`../dokploy-proxy/install.sh`](../dokploy-proxy/install.sh) 安装（sudo），从管理员自己的检出运行：
  - 检出里要拷进 `/opt` 的文件属于 `hibernaut`、或者组和其他人可写时，它停下。
  - 令牌文件不是 0400 或 0600、`--hb-user` 是 `ledger` 或 `root`、`--writer-user` 是 hb 自己、`ledger` 或 `root`、`--base-url` 不是 https 时，也停下。
  - 第一次安装要 `--token-file`；重跑时不给，就沿用代理已存的令牌。
  - 各账号的令牌以该账号身份写进它自己的家目录，root 不往别人的家目录里写：
    - hb：`~/.config/hibernaut/dokploy-proxy.token`（0400）。
    - 写账号：`~/.config/hibernaut-dokploy/writer.token`（0400）。
  - 装好后用 `hibernaut` 身份核对读不到真令牌和写账号的令牌。

## Linux 版配置

`make_config.py` 从 Mac 上的 `hibernaut.toml` 生成 Linux 版，注释和其余设置原样保留。改动如下：
- 家目录换成 `--home`。
- Homebrew 的 uv 换成 `~/.local/bin/uv`，其他 Homebrew 命令换成 `/usr/bin/` 下的。
- 本机槽位（`[runner.local] max_concurrent`，旧写法 `[runtime] max_concurrency`）改成 `--max-concurrency`（默认 2，按 16 GB 内存定，以后改这一行即可）。已部署的配置从旧写法换到新写法用 `deploy/linux/migrate_local_slots.py check|apply|rollback`：`apply` 留一份 `hibernaut.toml.bak-local-slots`（已被 `.gitignore` 的 `hibernaut.toml.bak-*` 覆盖，不挡自动更新）、原子替换，数字不变，运行中的 hb 自行热加载，不用重启；回退代码到没有 `[runner.local]` 的版本之前先 `rollback`。
- `[ops_tools]` 加上 Dokploy 凭据代理的地址和客户端令牌文件（见上节）；Mac 配置里没有 `[ops_tools]` 就不加。

如果还有 macOS 路径留下，它报错、不写文件。

**默认生成影子配置**：`[switchboard]` 和 `[gdrive]` 设成 `enabled = false`，每个 `[[timers]]` 也都关掉。按表名认，表头写成 `[ switchboard ]`、`[[ timers ]]` 或带引号也一样；生成后再读一遍，还有哪一项开着（例如写成 `gdrive.enabled = true` 的点号键或内联表）就报错、不写文件。影子演练时 Mac 上的 hb 还在跑，Linux 上的 hb 因此不从生产队列（GitHub、飞书、Drive）接单，也不自己按定时器派活，只跑发到它自己 `/events` 的单。切换（第 4 阶段）时，先停掉 Mac 上的 hb，再加 `--live` 重新生成，这三类开关就和 Mac 上一样。

影子演练期间主机上不放生产 Switchboard 令牌：影子任务和 hb 是同一个用户，`hb.env` 里有什么它们都读得到。所以 `hb.env` 在第 2、3 阶段是空的。影子配置（Switchboard 关着）遇到 `hb.env` 里有 `SWITCHBOARD_*` 时，`make_config.py`、`install.sh` 和 `bin/run-hibernaut` 都报错停下，只报变量名。`run-hibernaut` 启动前还会删掉空的 `SWITCHBOARD_*`，hb 关着 Switchboard 启动时也会再删一次（`start_switchboard`）。`[switchboard]` 开着（`--live`）时，两枚令牌缺一枚就不启动。

```bash
python3 deploy/linux/make_config.py ~/workspace/runtime/repos/hibernaut/hibernaut.toml /tmp/hibernaut.linux.toml \
  --home /home/hibernaut --max-concurrency 2            # 切换时再加 --live
```

在主机上把生成的文件放到 hb 检出里，跑 `PYTHONPATH=src python3 -m agent_runtime.app.main --config hibernaut.toml --check`。

配置引用的 workspace 文件必须已经提交进 workspace 仓库：
- Ash 的 `agents/ash/SKILL.md`
- `runtime/tools/` 下的 `model_policy`、`idle_work`、`cursor_reviewer`
- idle_work 调用的 `runtime/tools/autointake/autointake/presence.py`

这些文件原来只在 Mac 的工作区里，已经放进 kun-g/workspace 的一个 PR，那个 PR 合并后克隆里才有。少了哪个，`--check` 都会指出来。

空闲派活（`runtime/tools/idle_work`）在 Linux 上不判断人在不在电脑前，只看额度和负载（Kun 2026-12-01）。

### 改生产配置

上线以后 `hibernaut.toml` 在主机上手工维护，`make_config.py` 只用于第一次生成。它有 IP、飞书 open_id 和本机路径，不进这个公开仓库；历史记在 `hibernaut` 用户的本地裸仓库 `~/.hb-config.git` 里，工作树就是 hb 检出（检出的 `.gitignore` 忽略 `hibernaut.toml`，两个仓库互不干扰）：

```bash
hbcfg() { git --git-dir="$HOME/.hb-config.git" --work-tree="$HOME/workspace/runtime/repos/hibernaut" "$@"; }
cd ~/workspace/runtime/repos/hibernaut
hbcfg diff                                    # 先看有没有没记下的改动，有就先提交
cp -p hibernaut.toml .hibernaut.toml.candidate   # 编辑这份；以点开头的名字被检出忽略，不挡自动更新
PYTHONPATH=src ~/.local/bin/python3.13 -m agent_runtime.app.main --config .hibernaut.toml.candidate --check \
  && mv .hibernaut.toml.candidate hibernaut.toml && hbcfg commit -am "<改了什么、为什么>"
```

回到上一版：`(umask 077; hbcfg show HEAD~1:hibernaut.toml > .hibernaut.toml.candidate)`，同样 `--check` 后替换并提交。

改 `[runner]`（`executors` 名单与 `[runner.local] max_concurrent` 除外）、派给节点的 agent 的 `max_concurrency`、`[switchboard]`、`[memory_hub]`、`[collaboration]`、`[experts]` 或存储路径时热加载会拒绝，整份新配置都不生效，要 `systemctl --user restart hibernaut`。代码删掉某个配置键之前，先从生产配置里拿掉它再合并：自动更新换上新代码后直接重启，配置读不进就起不来。

`hibernaut-workspace-pull.timer` 快进 `~/workspace`。快进不了时（不在 main、有本地改动、和 origin/main 分叉、fetch 失败），服务以退出码 1 失败，原因写在 journal 里，在 `systemctl --user --failed` 里能看到；不会悄悄停在旧版本。

## 外部监控：看板的 `/healthz`

活性告警交给外部监控（Uptime Kuma / Prometheus），仓库里不另写 Watchdog。只看端口通不通会漏掉「进程活着、队列卡死」，所以探活打只读看板（`src/dashboard/`）的 `GET /healthz`。看板是独立进程，只用 `mode=ro` 读 `hibernaut.db` 与 `ledger.db`，hb 卡死时照样应答。

```bash
PYTHONPATH=src python3 -m dashboard --config hibernaut.toml --host 127.0.0.1 --port 8877 \
  --workspace-pull-status ~/.local/state/hibernaut/workspace-pull.status
```

返回码约定（结果缓存 4 秒，响应里 `cached` 标明；`?force=1` 重新检查）：

| 情况 | HTTP | `status` |
| :--- | :--- | :--- |
| 四项硬检查都没有 `fail`，也没有业务告警 | 200 | `ok` |
| 只有业务问题：失败事件、待处理事件、挂起等审批、24 小时内失败的 Run、发送失败的 Outbox，或某项检查为 `warn`（如 relay 刚断不到宽限期） | 200 | `degraded` |
| 任一硬检查 `fail` | 503 | `unhealthy` |

硬检查（`checks` 里逐项给 `status`：`ok` / `warn` / `fail` / `skipped`，和 `detail`）：

- `hb_db`：`hibernaut.db` 能只读打开，且有 `event_inbox`、`sessions`、`worker_leases`。
- `switchboard`：启用时探测 Hub 的 `/switchboard/healthz`。影子配置禁用时跳过预留的 URL；命令行显式指定 `--hub-url` 时仍探测该 Hub。relay 模式从 hb daemon 的 `/relay/status` 读取当前 WebSocket 会话状态。客户端从启动或最近一次断线起计时，握手成功后清零。断线达到 `--relay-grace`（默认 300 秒）记 `fail`，看板重启不影响计时。若看板拿不到有效状态（如连不上、读正文超时、旧 daemon 返回 404、JSON 无效或缺少 `down_for_s`），从首次失败起连续计时：宽限期内记 `warn`，期满记 `fail`（503），不要求 Inbox 有待办。收到有效状态即结束本次计时；看板重启后此计时从头开始。
- `worker_leases`：租约过期超过 `--lease-grace`（默认 300 秒）而它的 Inbox 还有 `pending` / `processing` 事件，即没人接手的卡死队列。hb 崩溃后留下的过期租约行在下一次取租约前一直在，Inbox 没有待办时不算故障，只计入 `stale_idle`。
- `workspace_pull`：配了 `--workspace-pull-status`（或 `$HIBERNAUT_WORKSPACE_PULL_STATUS`）才检查：文件缺失、最后一次是 `fail`、或超过 `--workspace-pull-max-age`（默认 1800 秒，即错过约 3 次定时）都是 `fail`；没配是 `skipped`。

响应体固定有 `status`、`checked_at`、`cached`、`checks`、`degraded`（各业务计数：`failed_events`、`pending_events`、`pending_approvals`、`failed_outbox`、`failed_runs_24h`）与 `warnings`，不含任何 token 或密钥。

Uptime Kuma 接入：新建监控，类型 **HTTP(s)**，URL 填 `http://127.0.0.1:8877/healthz`（Kuma 不在本机时经 SSH 隧道或内网地址，看板默认只听回环），「接受的状态码」保持 `200-299`，心跳间隔 60 秒：只有 503 告警，`degraded` 仍是绿的。想在 `degraded` 时也看到提示，另建一个 **HTTP(s) - Keyword** 监控，关键字 `"status": "ok"`，通知发到不会半夜打扰的渠道。Prometheus 用 blackbox exporter 的 `http_2xx` 模块抓同一地址即可。

## 看板跟主控自动发布

看板不直接跑检出：主控自动更新随时会挪检出，看板跑在 `~/.local/share/hibernaut-dashboard/releases/` 下按提交导出的目录里。`hibernaut-dashboard-follow.timer` 每 5 分钟跑一次 `scripts/dashboard_follow.py`：检出的 `HEAD` 和 `releases/current` 指的不是同一个提交时，导出这个提交的 `src/` 到 `releases/<sha12>`，先在回环空闲端口起一次、`/` 和 `/api/snapshot` 都答 200 才切换；`current` 改指新目录，原来的改由 `previous` 指着，重启 `hibernaut-dashboard.service`，60 秒内 `HIBERNAUT_DASHBOARD_HEALTH_URL` 不答（503 算答了，那是 hb 的问题不是看板的）就把 `current` 指回去再重启。两种失败都把提交写进 `releases/.failed`，检出不再动就不重试，服务以退出码 1 失败，在 `systemctl --user --failed` 里能看到。脚本只删自己建的 `<sha12>` 目录：`current`、`previous` 之外留最近 1 个，手工命名的发布目录不动。跟的是主控检出（主控跑哪个提交，看板就跟哪个），不会跑到主控前面。

看板单元的 drop-in 指向 `current`，观测清单放在配置目录，不随发布目录走：

```ini
# ~/.config/systemd/user/hibernaut-dashboard.service.d/release.conf
[Service]
WorkingDirectory=%h/.local/share/hibernaut-dashboard/releases/current
Environment=PYTHONPATH=%h/.local/share/hibernaut-dashboard/releases/current/src
Environment=HIBERNAUT_DASHBOARD_FLEET=%h/.config/hibernaut/dashboard/fleet.toml
```

`~/.config/hibernaut/dashboard/follow.env` 写 `HIBERNAUT_DASHBOARD_HEALTH_URL=http://<看板监听地址>:8877/healthz`（不写时用 `127.0.0.1:8877`）。启用：`install.sh` 渲染出两个单元后 `systemctl --user enable --now hibernaut-dashboard-follow.timer`。

回到上一版：`systemctl --user stop hibernaut-dashboard-follow.timer`，`cd ~/.local/share/hibernaut-dashboard/releases && ln -sfn "$(readlink previous)" current`，`systemctl --user restart hibernaut-dashboard`。定时器停着，看板就停在这一版。

## 每个纳管项目都要在 Orca 里登记

Steward 在项目检出里开 Orca 终端，SDE 让 Orca 在它下面建 worktree；Orca 只认 `orca repo list` 里登记过的路径，没登记的目录（哪怕在已登记的目录下面）回 `selector_not_found`，Steward 报「Orca could not open a terminal」后整个 Run 挂起等审批。2026-12-01 切换后就是这样：验收只走了 kun-g/hibernaut，另外两个纳管项目一个检出没登记，一个连克隆都没有。

所以克隆完各项目、每次加项目或改 `checkout` 之后，都以 hb 用户跑：

```bash
python3 deploy/linux/check_orca_repos.py --open-terminal
```

它读 `hibernaut.toml`（默认 `~/workspace/runtime/repos/hibernaut/hibernaut.toml`，`--config` 可改），逐个核对每个项目的 `checkout`，以及 Steward、SDE 绑定或 agent 的 `workdir`：目录在、项目检出在它的 `branch`（默认 main）上、Orca 里登记的正是这个路径；`--open-terminal` 再在每个目录里开一个终端并关掉。只读，缺登记时打印该跑的 `orca repo add --path <目录>`。退出码 0 全齐、1 有缺、2 Orca 没应答。

## 第 2 阶段：上机步骤

本阶段（第 1 阶段）一步也没在主机上做。按下面的顺序做，标「Kun」的只能本人做：

1. 用 `ubuntu` 用户（sudo）：
   - `adduser --disabled-password hibernaut`，`chmod 0700 /home/hibernaut`，`loginctl enable-linger hibernaut`。
   - `apt install git python3`。
   - 按上面「gh 要 2.50.0 以上」从 GitHub 的 apt 源装 gh。
   - 装 `cloudflared`（Cloudflare 的 apt 源）。
2. 用 `hibernaut` 用户：
   - 装 uv，`uv python install 3.13`（得到 `~/.local/bin/python3.13`）。
   - 装 Claude Code（官方 `install.sh`）。
   - 装 `orca-server`：核对 SHA256 后解到 `~/.local/lib/orca-server`，`~/.local/bin/orca` 链到它的 `bin/orca-ide`。
   - 装 `magpie-cli-linux-arm64`：核对 SHA256SUMS，放成 `~/.local/bin/magpie`。
   - 装 shadowsocks-rust 的 `sslocal`、grok、cursor-agent。
3. 先装签发方和凭据助手，再克隆任何私有仓库。`kun-g/workspace` 是私有的，没有助手就克隆不了：
   - `ubuntu` 把公开的 `kun-g/hibernaut` 匿名克隆到自己的目录：`git clone https://github.com/kun-g/hibernaut.git ~/hibernaut-admin`。这份检出只有 `ubuntu` 能改；sudo 只跑这份里的脚本，不跑 `hibernaut` 能改的检出（安装脚本会核对）。
   - Kun：在 App 设置页新生成一枚私钥，`scp` 到主机，`chmod 0400`。
   - `ubuntu` 跑 `sudo ~/hibernaut-admin/deploy/linux/install-github-app-broker.sh --key <文件> --app-id <ID> --hb-user hibernaut`，装好后 `shred -u` 原文件。它装签发方，把客户端装进 `/opt/hibernaut-github-app/bin`，并在 `hibernaut` 的 `~/.gitconfig` 里用绝对路径写上 `/opt/hibernaut-github-app/bin/git-credential-hibernaut`。
   - Kun：确认 App 装在 `kun-g/workspace`（定时任务要推送，需要 contents 写）、`kun-g/hibernaut`、`kun-g/sure` 和其他纳管仓库上。
4. 用 `hibernaut` 用户（`sudo -iu hibernaut`）：
   - 跑 `/opt/hibernaut-github-app/bin/gh api repos/kun-g/workspace --jq .full_name`，确认身份能用。
   - 克隆 `kun-g/workspace` 到 `~/workspace`，走的就是上一步的助手。
   - hb 检出克隆到 `~/workspace/runtime/repos/hibernaut`，再克隆各项目的检出。
   - `hibernaut-orca` 起来后，把各项目的检出和 `~/workspace` 用 `orca repo add --path <目录>` 登记进 Orca，再跑 `check_orca_repos.py --open-terminal`，见上文「每个纳管项目都要在 Orca 里登记」。
5. 用 `hibernaut` 用户跑 `~/workspace/runtime/repos/hibernaut/deploy/linux/install.sh`，先加 `--dry-run` 看一遍。它会：
   - 建 `~/.config/hibernaut/` 下的空文件和模板，不写任何密钥。
   - 生成本机令牌。
   - 把 git 凭据助手改指向检出里的那份（绝对路径）。
   - 装并启用单元。
   以后签发方的代码有改动，`ubuntu` 在 `~/hibernaut-admin` 里 `git pull` 后重跑第 3 步的安装命令。
6. Kun：
   - 把 Lisa 的 Shadowsocks 参数填进 `lisa-shadowsocks.json`。
   - `claude` → `/login`（在 Mac 浏览器里授权，把码粘回来）。
   - `magpie accounts add codex`（同样把跳转地址粘回来）。
   - grok、cursor-agent 各登录一次。
7. Kun：新签影子演练要用的凭据，不要复制 Mac 上的。这一步不签 Switchboard 令牌，`hb.env` 保持为空。
   - Drive：服务账号 key 交给 Drive 代理的安装参数（`deploy/gdrive-proxy/install.sh`）。
   - Dokploy：
     1. Kun 在 Dokploy 的 Settings → Profile → API/CLI 里新建一个 API key，在 Mac 上写进一个只有一行的文件，`chmod 0400`，再 `scp -p` 到主机。
     2. `ubuntu` 跑 `sudo ~/hibernaut-admin/deploy/dokploy-proxy/install.sh --token-file <文件> --hb-user hibernaut`（先加 `--dry-run` 看一遍），装好后 `shred -u` 原文件。
     3. 这一步不加 `--writer-user`：影子演练里 sys:infra 能查项目和部署状态，部署和改动都会被代理拒绝。
     4. 确认：以 `hibernaut` 身份 `cat /etc/hibernaut-dokploy-proxy/token` 报 Permission denied；`bash ~/workspace/skills/dokploy/scripts/dokploy-api.sh projects` 加上下面两个变量能列出项目：
        - `DOKPLOY_BASE_URL=http://127.0.0.1:9200`
        - `DOKPLOY_API_TOKEN="$(cat ~/.config/hibernaut/dokploy-proxy.token)"`
8. 用 `make_config.py` 生成影子配置，`--check` 通过后跑 `systemctl --user start hibernaut.service`，开始第 3 阶段的影子演练。
9. 第 4 阶段切换时：
   - 停掉 Mac 上的 hb，用 `--live` 重新生成配置。
   - Kun 这时才为这台主机新签 Switchboard 的 relay 和 MCP 令牌，写进 `hb.env`（0400）；不要沿用 Mac 上的那对。令牌在主机上生成，只把哈希登记到 Switchboard 的 `[auth.relay]`、`[auth.mcp]` 的 `hibernaut` 下，做法和顺序见 [`deploy/switchboard/README.md`](../switchboard/README.md)「按 consumer 签令牌」。
   - 要经代理改 Dokploy 时，`ubuntu` 先建一个不是 `hibernaut` 的写账号，再跑 `sudo ~/hibernaut-admin/deploy/dokploy-proxy/install.sh --hb-user hibernaut --writer-user <写账号>`。不用给 `--token-file`：第 7 步的原文件已经销毁，安装脚本沿用代理里存的那份；客户端令牌也不变。hb 仍然只能读，见上文「未定」。
   - 重启 `hibernaut.service`。
   - 用 `--live` 配置跑 `check_orca_repos.py --open-terminal`，全过再开始验收；验收要覆盖每个纳管项目，不只 kun-g/hibernaut。

## 验收容器

`container/` 在本机容器里重跑第 1 阶段的验收，不登录、不碰任何主机。镜像里的 gh 按上面的步骤从 GitHub 的 apt 源装，另有一个 `ledger` 用户扮演同机的其他用户。

```bash
docker build -t hb-linux deploy/linux/container            # 另加 --platform linux/amd64 跑 x86_64
git clone -q --branch <workspace 分支> <workspace 克隆> /path/ws   # 和服务器一样的真克隆
docker run --rm -u root --add-host github.com:127.0.0.1 \
  -v "$PWD":/src:ro -v <放 orca-server-linux-*.tar.gz 的目录>:/dist:ro -v /path/ws:/ws:ro \
  -v <Mac 的 hibernaut.toml>:/mac/hibernaut.toml:ro hb-linux /src/deploy/linux/container/acceptance.sh
```

`acceptance.sh` 先以 root 身份做下面这些：
- 给 `github.com` 签一张临时证书。
- 生成 App 私钥，用 `install-github-app-broker.sh` 装签发方和 `/opt` 里的客户端，并以 `hb-github-app` 身份启动它。
- 验证这些必须被拒绝：私钥权限 0644 时安装；`--hb-user ledger`；从 `hibernaut` 自己的检出安装；`ledger` 向签发方要令牌；`ledger` 读私钥。
- 验证 `ledger` 运行 `install.sh`（包括 `--user ledger`）会被拒绝，并且它的 `~/.gitconfig` 一字不变。
- 起 `git_https_server.py`，它只认签发方经假 GitHub API 换来的安装令牌。
- 起假 Dokploy（`fake_dokploy.py`，只认 root 生成的假令牌），用 `dokploy-proxy/install.sh` 装凭据代理，并以 `hb-dokploy` 身份启动它。
  - 必须被拒绝的：令牌 0644 时安装；`--hb-user ledger`；`--writer-user hibernaut`；`--base-url` 是 http；`ledger` 读令牌；`ledger` 拿着 hb 的客户端令牌调代理。
  - 销毁令牌原文件后，不带 `--token-file`、加 `--writer-user hb-ops-writer` 重跑安装，代理沿用已存的令牌。

然后以 `hibernaut` 身份跑 `run.sh`：

1. 从 `/ws` 克隆 workspace 到 `~/workspace`，hb 检出放进它的 `runtime/repos/hibernaut`。没挂 `/ws` 或 `/mac/hibernaut.toml`、或者克隆里缺 `model_policy`、`idle_work` 的测试时，直接失败退出。
   - `first_clone.py`：`install.sh` 之前，PATH 里没有 hb 的任何东西，只靠签发方安装时写的 `/opt` 助手，以 App 身份克隆一个私有仓库。
   - `install.sh` 必须拒绝三种情况：密钥文件 0644、gh 2.45.0、`HOME` 不对。之后正式安装，助手改指向检出里的那份。
2. Linux 冒烟测试：
   - `tests/integration/linux_orca_paths`：建删 worktree、一次性终端、会话门禁、MCP 交接。
   - `tests/integration/linux_orca_peer`：peer 交接；假会话像 Claude Code 一样，只信任 pidDomain 相同的接收端。
   - 另外有 ccpeer pidDomain 和 procStart（`tests/unit/ccpeer_proc_start/`：Linux 上取 `/proc/<pid>/stat` 第 22 字段，写成 `ps -o lstart` 时真实 Claude Code 报 hibernaut 不可达，影子演练实测）、签发方、App 身份、`make_config`、单元顺序、`workspace-pull`、`install.sh`、签发方安装脚本、影子模式删令牌（`run-hibernaut` 和 `start_switchboard`）的测试。
   - 冒烟测试只在 Linux 上、`HB_ORCA_SMOKE=1` 且有 `orca` 时运行，CI 和 Mac 上跳过。
3. 用 `/mac/hibernaut.toml`：
   - 生成影子配置，核对生产队列和定时器都关着。
   - 对着 workspace 真克隆跑 `--check`，没有任何替身文件，缺什么就失败。
   - 在 Linux 上跑 workspace 里 `model_policy` 和 `idle_work` 自己的测试。
   - `dokploy_check.py`：照 `main.py` 的方式，用生成的配置给带 `ops_tools` 的 Inbox（sys:infra）建运维工具，跑 workspace 里真的 `dokploy-api.sh`。
     - `hibernaut` 读不到令牌，也列不出代理的目录。
     - 经代理读到一次部署状态。
     - 读应用详情时，假 Dokploy 塞进去的密码、环境变量、git 凭据一个都没出来。
     - 部署被代理拒绝（hb 只能读）。
     - 不配代理时运维工具报错。
     - 错的客户端令牌得到 401。
4. `full_ticket.py`：
   - 真正的 hb 进程接一张单，Orca 建 worktree，假 Claude 在 Orca 终端里做 SDE 和评审，本地提交。
   - 经凭据助手推送到 `https://github.com/kun-g/demo.git`；经 `bin/gh` 开 PR、等检查、合并。
   - 逐项核对：`hibernaut` 读不到私钥；用的都是签发方给的 App 令牌；hb 日志里没有令牌；hb 带着生产 Switchboard 令牌启动、配置关着 Switchboard 时，交付检查的环境里一个 `SWITCHBOARD_*` 都没有。
5. 把 ccpeer 改回写 `sys.platform`，再跑 peer 冒烟，必须失败。这证明第 2 步确实检验了 pidDomain。

`run.sh` 结束后，`acceptance.sh` 再核对：
- 写账号 `hb-ops-writer` 用自己的令牌跑 `dokploy-api.sh app-deploy`，部署经代理到达假 Dokploy。
- 假令牌不在 `hibernaut` 家目录的任何文件里。
- 假 Dokploy 收到的请求都带真令牌，其中有部署状态的读取；POST 只有写账号那一次。
