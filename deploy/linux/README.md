# Hibernaut 在 Linux 上常驻（方案 B）

让 Hibernaut（hb）脱离 Mac，在一台 Linux 主机上全天运行。目标主机是 `codex-lab-sg-1`（AWS 新加坡，t4g.xlarge，4 核 16 GB，arm64，Ubuntu 24.04）。本目录只有部署文件和验收脚本，Mac 上的 hb 不读其中任何一个：新行为都由平台或这些文件打开，macOS 的默认值不变。

## 主机上的布局

hb 用自己的系统用户 `hibernaut`：无 sudo，不在 docker 组，家目录 0700。它读不到同机其他用户（如 `ledger`）的家目录，也不需要读。路径和 Mac 保持一致，workspace 里的脚本不用改路径：

| 路径 | 内容 |
| :--- | :--- |
| `~/workspace` | `kun-g/workspace` 的克隆，只跟随 origin/main（`hibernaut-workspace-pull.timer`，每 10 分钟快进一次）。`raw/` 等不进 git 的资料不上这台机器 |
| `~/workspace/runtime/repos/hibernaut` | hb 的检出，也是 `projects.hibernaut` 的主检出；`hibernaut.toml`、`hibernaut.db` 在这里 |
| `~/workspace/runtime/repos/<项目>` | 其他纳管项目的主检出 |
| `~/orca/workspaces/` | Orca 建的任务 worktree |
| `~/.config/hibernaut/` | 0700。令牌和环境文件，见下表 |
| `~/.local/lib/hibernaut-bin` | 指向本目录 `bin/` 的链接，排在所有服务的 `PATH` 最前 |

## 组件

`install.sh` 把 `systemd/` 下的单元装成用户服务（`systemctl --user`），断电或重启后不需要人：

| 单元 | 作用 |
| :--- | :--- |
| `hibernaut-lisa-proxy` | `sslocal`（shadowsocks-rust）在 127.0.0.1:7890 开 HTTP 代理，经 Shadowsocks 到 Lisa。只有 Claude 和 magpie 用它 |
| `hibernaut-orca` | `orca serve --bind 127.0.0.1 --no-pairing --supervise`。终端继承这个服务的环境，所以 `PATH` 写在这里（方案 B L8）；`orca.env` 给每个终端设内存上限 |
| `hibernaut-ccpeer` | ccpeer 接收端 `hibernaut`，`handoff = "peer"` 的项目靠它收结果 |
| `hibernaut-magpie` | `magpie serve`（127.0.0.1:3425），GPT 模型的网关；它对 ChatGPT 的请求经 Lisa（`magpie-proxy.env`） |
| `hibernaut-memory-model-proxy` | 记忆整理的模型出口（127.0.0.1:8797），`forward.py` 从 Mac 的 `~/.config/hibernaut/memory-model-proxy/` 拷来，里面没有密钥 |
| `hibernaut` | `bin/run-hibernaut` → `scripts/run_updating.py`，和 Mac 一样自动快进 main |
| `hibernaut-workspace-pull.timer` | 快进 `~/workspace` |
| `hibernaut-gemini-gateway`、`hibernaut-gemini-tunnel` | Gemini 的 MCP 入口和它的 Cloudflare 隧道。同一条隧道只能一端在跑，切换（第 4 阶段）时才用 `--with-gemini` 打开 |

Drive 队列的凭据代理是系统服务，用 [`deploy/gdrive-proxy/install.sh`](../gdrive-proxy/README.md) 安装（要 sudo，`--hb-user hibernaut`）。

`bin/` 里的命令：

| 命令 | 作用 |
| :--- | :--- |
| `gh` | 以 GitHub App 身份运行真正的 gh（`/usr/bin/gh`），见下节 |
| `git-credential-hibernaut` | git 的凭据助手：`https://github.com/<owner>/<repo>` 用 App 的安装令牌 |
| `claude` | 读 `claude-proxy.env` 再启动 `~/.local/bin/claude`，让 Claude 只从 Lisa 出去；文件不在就拒绝启动，不会改走本机 IP |
| `run-hibernaut` | systemd 的启动脚本：Switchboard 令牌来自 `hb.env`（0400，`EnvironmentFile=`），本机令牌读 `mcp-token`、`collaboration-hub.token`；不碰钥匙串 |
| `workspace-pull` | 干净且在 main 上时 `git merge --ff-only`，否则跳过并说明原因 |

## GitHub 身份：只有 App

这台机器上不放任何个人令牌（Kun 2026-12-01 定）。hb 的交付（推送、开 PR、合并）、Steward 和 SDE 会话里的 `gh` 和 git，都以 App 身份进行：

- `gh` 是本目录的 `bin/gh`。它从命令里找出目标仓库（`-R`、`repos/<owner>/<repo>` 接口路径、PR 链接、`GH_REPO`，最后是当前检出的 origin），用 App 私钥签 JWT，换一枚**只含这一个仓库**的安装令牌，以 `GH_TOKEN` 交给真正的 gh。gh 另用一个空的配置目录，碰不到任何别的登录。
- git 经 `git-credential-hibernaut`（`install.sh` 写进 `~/.gitconfig`，带 `useHttpPath`）。
- 实现在 `src/agent_runtime/app/github_app_identity.py`，签名复用 Switchboard 的纯标准库 RS256。每次调用是 hb 之外的一个短进程，hb 进程本身不读私钥；令牌缓存在 `~/.cache/hibernaut/github-app/`（0700 目录、0600 文件），剩余不到 15 分钟就换新的。私钥文件对组或其他人可读时拒绝使用。
- 配置在 `~/.config/hibernaut/github-app.env`（模板 `config/github-app.env.example`）：App ID、私钥文件路径、允许的仓库所有者、真正的 gh 路径，可选的权限收窄。
- 提交作者设成 App 的机器人账号：`git config --global user.name '<App 名>[bot]'`，`user.email '<bot 用户 ID>+<App 名>[bot]@users.noreply.github.com'`（两个值都是公开的，见 workspace `runtime/tools/agent_github_identity/config.json`）。

PR 作者因此变成 App。`kun-g/hibernaut` 已有先例：PR #163 的作者和合并人都是 `app/lambdatheory-agent`，`pull_request` 触发的 CI 照常运行并通过；仓库的 `Main` 规则集是停用状态，`main` 没有分支保护（2026-12-01 读）。Switchboard 丢弃 Bot 写的评论，hb 用 App 发的评论不会回流成新事件。

App 做不到的：在个人账号下建仓库（`gh repo create kun-g/...` 需要用户令牌）。Ash 的建仓工具（`[repo_tools]`）在这台机器上会失败，要在 Mac 上由 Kun 建，或者只在 App 装了的组织下建。

## 出口：Claude 和 ChatGPT 都经 Lisa

账号只从一个固定出口出去，和 Mac 上一样。`hibernaut-lisa-proxy` 读 `lisa-shadowsocks.json`（0600，模板 `config/lisa-shadowsocks.json.example`），在本机开 HTTP 代理；`claude-proxy.env` 和 `magpie-proxy.env` 指向它，`NO_PROXY` 留给本机的 magpie 和 hb。其他工具（git、uv、apt）直连。Claude Code 不接受 SOCKS 代理，所以本地开的是 HTTP 端口。

## Linux 版配置

`make_config.py` 从 Mac 上的 `hibernaut.toml` 生成 Linux 版，注释和其余设置原样保留：家目录换成 `--home`，Homebrew 的 uv 换成 `~/.local/bin/uv`、其他 Homebrew 命令换成 `/usr/bin/`，`max_concurrency` 改成 `--max-concurrency`（默认 2，按 16 GB 内存定，以后改这一行即可），`[runner_pilot]` 关掉（试点 Runner 只支持 macOS）。还有 macOS 路径留下时报错、不写文件。

```bash
python3 deploy/linux/make_config.py ~/workspace/runtime/repos/hibernaut/hibernaut.toml /tmp/hibernaut.linux.toml \
  --home /home/hibernaut --max-concurrency 2
```

在主机上放到 hb 检出里，跑 `PYTHONPATH=src python3 -m agent_runtime.app.main --config hibernaut.toml --check`。配置引用的 workspace 文件（如 Ash 的 `agents/ash/SKILL.md`、`runtime/tools/` 下的 `model_policy`、`idle_work`、`cursor_reviewer`）必须已经提交进 workspace 仓库，否则克隆里没有，`--check` 会指出缺哪个。

空闲派活（`runtime/tools/idle_work`）在 Linux 上不判断人在不在电脑前，只看额度和负载（Kun 2026-12-01）。

## 第 2 阶段：上机步骤

本阶段（第 1 阶段）一步也没在主机上做。顺序如下，标「Kun」的只能本人做：

1. 用 `ubuntu` 用户（sudo）：`adduser --disabled-password hibernaut`，`chmod 0700 /home/hibernaut`，`loginctl enable-linger hibernaut`；`apt install git python3 gh`；装 `cloudflared`（Cloudflare 的 apt 源）。
2. 用 `hibernaut` 用户：装 uv，`uv python install 3.13`（得到 `~/.local/bin/python3.13`）；装 Claude Code（官方 `install.sh`）、`orca-server`（核对 SHA256 后解到 `~/.local/lib/orca-server`，`~/.local/bin/orca` 链到它的 `bin/orca-ide`）、`magpie-cli-linux-arm64`（核对 SHA256SUMS，放成 `~/.local/bin/magpie`）、shadowsocks-rust 的 `sslocal`、grok、cursor-agent。
3. 克隆 `kun-g/workspace` 到 `~/workspace`，hb 检出到 `~/workspace/runtime/repos/hibernaut`，再克隆各项目检出（克隆要在第 5 步 App 私钥就位之后，走 App 身份）。
4. `deploy/linux/install.sh`：建 `~/.config/hibernaut/` 下的空文件和模板（不写任何密钥），生成本机令牌，写 git 凭据助手，装并启用单元。`--dry-run` 先看一遍。
5. Kun：在 App 设置页新生成一枚私钥，`scp` 到主机的 `~/.config/hibernaut/github-app.pem`，`chmod 0400`；填 `github-app.env` 的 App ID。确认 App 装在 `kun-g/workspace`（定时任务要推送，需要 contents 写）、`kun-g/hibernaut`、`kun-g/sure` 和其他纳管仓库上。验证：`~/.local/lib/hibernaut-bin/gh api repos/kun-g/hibernaut --jq .full_name`。
6. Kun：把 Lisa 的 Shadowsocks 参数填进 `lisa-shadowsocks.json`；`claude` → `/login`（Mac 浏览器授权，码粘回）；`magpie accounts add codex`（同样把跳转地址粘回）；grok、cursor-agent 各登录一次。
7. Kun：新签 Switchboard 的 relay 和 MCP 令牌、Dokploy 令牌、Drive 服务账号 key，写进 `hb.env`（0400）、`DOKPLOY_ENV_FILE`、Drive 代理安装参数；不复制 Mac 上的。
8. `make_config.py` 生成配置，`--check` 通过后 `systemctl --user start hibernaut.service`；第 3 阶段的影子演练先不连 Switchboard 和 Drive。

## 验收容器

`container/` 在本机容器里重跑第 1 阶段的验收，不登录、不碰任何主机：

```bash
docker build -t hb-linux deploy/linux/container            # 另加 --platform linux/amd64 跑 x86_64
docker run --rm -u root --add-host github.com:127.0.0.1 \
  -v "$PWD":/src:ro -v <放 orca-server-linux-*.tar.gz 的目录>:/dist:ro \
  [-v <Mac 的 hibernaut.toml>:/mac/hibernaut.toml:ro] hb-linux /src/deploy/linux/container/acceptance.sh
```

`acceptance.sh` 在容器里给 `github.com` 签一张临时证书，起 `git_https_server.py`（只认假 GitHub API 发出的安装令牌），再以 `hibernaut` 身份跑 `run.sh`：

1. Linux 冒烟测试：`tests/integration/linux_orca_paths`（建删 worktree、一次性终端、会话门禁、MCP 交接）和 `tests/integration/linux_orca_peer`（peer 交接；假会话像 Claude Code 一样只信任 pidDomain 相同的接收端），加上 ccpeer pidDomain 和 App 身份的测试。冒烟测试只在 Linux、`HB_ORCA_SMOKE=1` 且有 `orca` 时运行，CI 和 Mac 上跳过。
2. 挂了 `/mac/hibernaut.toml` 时：生成 Linux 配置并 `--check`；缺的 workspace 文件用空文件顶上并逐个列出。
3. `full_ticket.py`：真正的 hb 进程接一张单，Orca 建 worktree，假 Claude 在 Orca 终端里做 SDE 和评审，本地提交，经凭据助手推送到 `https://github.com/kun-g/demo.git`，经 `bin/gh` 开 PR、等检查、合并，逐项核对用的都是 App 的令牌、hb 日志里没有令牌。
4. 把 ccpeer 改回写 `sys.platform` 再跑 peer 冒烟，必须失败，证明第 1 项确实检验了 pidDomain。
