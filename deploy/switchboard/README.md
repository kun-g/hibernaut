# Switchboard 容器部署（公网 VPS）

把 Switchboard 作为两个容器部署到公网 VPS：

- `switchboard`：只含 `src/switchboard/`（纯标准库，`python:3.12-slim`，UID 10001 的非 root 用户），监听容器网络内的 8790，不映射到宿主机。SQLite（含 WAL 文件）存在命名卷 `switchboard_data`（容器内 `/data`）。
- `caddy`：唯一对外的容器，占用 80/443，自动申请和续期 TLS 证书，把 HTTPS 与 `wss://<域名>/ws/relay` 的 WebSocket 升级转发到 `switchboard:8790`。

对外入口（下文以占位域名 `sb.example.com` 为例）：

| 路径 | 用途 |
| :--- | :--- |
| `/webhooks/github` | GitHub Webhook |
| `/webhooks/feishu` | 飞书事件订阅 |
| `/mcp` | MCP（`Authorization: Bearer <令牌>`，按 consumer 签令牌时再带 `X-Switchboard-Consumer: <consumer_id>`），Hibernaut 经它上报运行结果 |
| `/ws/relay` | Relay 长连接，本机 Hibernaut 主动外连，Switchboard 经它推送事件 |
| `/healthz` | 健康检查 |

仓库只保存模板。`.env`、`switchboard.toml`、`Caddyfile` 是每台机器的实例文件，已在 `.gitignore` 中忽略。

与 Taskboard 一起部署、同一域名下按 `/switchboard`、`/taskboard` 子路径分流（Dokploy / Traefik 或 Caddy）、路由切到经 Taskboard 与回滚、旧域名下线，见 [`deploy/taskboard/README.md`](../taskboard/README.md)。

## 前提

- VPS 已安装 Docker Engine 与 Compose 插件（`docker compose version` 可用）。
- 域名的 A/AAAA 记录指向 VPS，防火墙放行 80 与 443（Caddy 用 80 完成 ACME 校验）。不要放行 8790。

## 部署

在 VPS 上的 Hibernaut 检出里执行（只构建 `src/switchboard/`，不需要安装 Hibernaut）：

```bash
cd deploy/switchboard
cp switchboard.docker.toml switchboard.toml
cp Caddyfile.example Caddyfile
cp .env.example .env
chmod 600 .env
```

1. `Caddyfile`：把 `sb.example.com` 换成你的域名。
2. `switchboard.toml`：按需改 `[routing]`（仓库、飞书群到 `inbox_id` 的映射）、`[github]`、`[feishu]`、`[outbound]`。`[github] require_label`（默认 `hibernaut`）决定哪些 Issue/PR 及其评论会入站，公开仓库不要清空；`[routing.event_consumers]` 在没有 Taskboard 时把 Issue/PR 事件直接投给 Hibernaut，部署了 Taskboard 再删掉（切流与回滚见 [`deploy/taskboard/README.md`](../taskboard/README.md) 第 4 节）。不要改 `[http] host/port`、`[sqlite] path` 和 `[relay] path`，它们与 Dockerfile、Compose、Caddyfile 对应；不要设置 `[relay] listen_port`，Caddy 只转发 8790。
3. `.env`：填下表中的变量，令牌可用 `openssl rand -hex 32` 生成。

   | 变量 | 内容 |
   | :--- | :--- |
   | `SWITCHBOARD_RELAY_WEBHOOK_SECRET` | 共享 Relay 令牌；还没有自己令牌的 consumer（本机 Hibernaut、Taskboard）的 `SWITCHBOARD_RELAY_TOKEN` 填同一个值。所有 consumer 都在 `[auth.relay]` 里时留空，见下文「按 consumer 签令牌」 |
   | `SWITCHBOARD_MCP_WEBHOOK_SECRET` | 共享 `/mcp` Bearer 令牌；同上，对应 `SWITCHBOARD_MCP_TOKEN` 与 `[auth.mcp]` |
   | `SWITCHBOARD_GITHUB_WEBHOOK_SECRET` | GitHub Webhook 的 Secret |
   | `SWITCHBOARD_GITHUB_TOKEN` | 发 GitHub 评论用的 Token |
   | `SWITCHBOARD_FEISHU_WEBHOOK_SECRET` | 飞书事件订阅的 Verification Token |
   | `SWITCHBOARD_FEISHU_APP_ID`、`SWITCHBOARD_FEISHU_APP_SECRET` | 飞书应用凭证，Switchboard 自己换取并刷新 tenant access token；不接飞书可留空 |

4. 校验配置，再构建并启动：

   ```bash
   docker compose build switchboard
   docker compose run --rm --no-deps switchboard --check   # 退出码 0 才继续
   docker compose up -d --build
   docker compose ps          # switchboard 显示 healthy 后 caddy 才启动
   docker compose logs -f     # 出现 "[switchboard] relay endpoint ... (transport=hybrid)"
   ```

改 `switchboard.toml` 或 `.env` 后先跑一次上面的 `--check`，再执行 `docker compose up -d --force-recreate switchboard`（Switchboard 不热加载）。改 `Caddyfile` 后执行 `docker compose restart caddy`。

### 配置校验 `--check`

`python -m switchboard.app --config switchboard.toml --check` 解析并校验整个配置文件，以及当前环境变量里的 GitHub App、飞书应用凭据能否解析、是否成对。它不建目录和数据库、不监听端口、不访问网络，所以可以在旧实例还在运行时执行。

- 通过：stdout 输出监听地址、路由规则数、已启用渠道，退出码 0。渠道按环境变量里有没有凭据判断，只显示名字。
- 失败：stderr 每行一个问题，含配置路径和字段名，退出码 1。
- 启动时会静默忽略的半截配置只有 `--check` 会报：死信告警只填了渠道或目标、`notify_channel` 没有 `notify_target`、`[relay] listen_host` 没有 `listen_port`、App ID 与私钥（Secret）只填了一个。
- 同样只有 `--check` 会报：启用了 Relay 但环境变量里没有 `SWITCHBOARD_RELAY_WEBHOOK_SECRET`、`[auth.relay]` 里也没有可用的哈希；`[auth.*]` 里某个 consumer 的哈希就是共享密钥的哈希；Relay 与 HTTP 同端口且地址重叠（`0.0.0.0` 与任何地址重叠；主机名不解析）；监听地址是 IPv6、写错的 IPv4 或不合法的主机名。因此要带着服务的环境变量执行。

### 停机

收到 SIGTERM 或 SIGINT（`docker stop`、`systemd`、`launchd`、Ctrl+C）后：立即关闭监听，已收到的请求处理完并返回；投递、出站和 Relay 不再领取新任务，等在途的写库、投递和发送完成；给 Relay 连接发 Close 1001 并等对端回 Close，关闭 SQLite，退出码 0。没领取的事件和消息留在库里，重启后继续。

等待上限是 `switchboard.toml` 顶层的 `shutdown_timeout_seconds`（默认 10 秒，正数，必须写在第一个 `[表]` 之前）。超时会记一条 `WARNING`，列出没结束的部分（包括不回 Close 的 Relay 连接）并强制收尾（最多再约 2 秒），仍以 0 退出：没处理完的 HTTP 连接被切断；没收到 ACK 的 Relay 推送记回 `pending`、不计次数；平台已收到但没来得及记录的出站消息，重启后会重发一次。停机中再发一次信号立即退出，退出码 130（SIGINT）或 143（SIGTERM）。

监督方的强杀时限要比它长。Compose 模板已设 `stop_grace_period: 20s`（Docker 默认 10 秒）；`docker stop` 手动停时加 `-t 20`。调大 `shutdown_timeout_seconds` 时同步调大它。

## 已有反向代理（如 Dokploy / Traefik）

主机的 80/443 已被现有反向代理占用（如 Dokploy 的 Traefik）时，Caddy 起不来，改为：

- 只部署 `switchboard` 服务，不要 `caddy` 服务，也不映射宿主机端口。
- 由反向代理把域名转发到容器的 8790，并负责 TLS。Traefik 能直接透传 WebSocket，`/ws/relay` 不需要额外规则。

`switchboard.toml` 的内容和约束与上文「部署」第 2 步相同，变量与第 3 步相同。

### Dokploy

1. 新建 Compose 服务，类型选 raw compose，填入下面的模板：

   ```yaml
   services:
     switchboard:
       build:
         # 固定到一个 commit，升级时只改这里
         context: https://github.com/kun-g/hibernaut.git#<commit>
         dockerfile: deploy/switchboard/Dockerfile
       restart: unless-stopped
       stop_grace_period: 20s
       environment:
         SWITCHBOARD_RELAY_WEBHOOK_SECRET: ${SWITCHBOARD_RELAY_WEBHOOK_SECRET}
         SWITCHBOARD_MCP_WEBHOOK_SECRET: ${SWITCHBOARD_MCP_WEBHOOK_SECRET}
         SWITCHBOARD_GITHUB_WEBHOOK_SECRET: ${SWITCHBOARD_GITHUB_WEBHOOK_SECRET}
         SWITCHBOARD_GITHUB_TOKEN: ${SWITCHBOARD_GITHUB_TOKEN}
         SWITCHBOARD_FEISHU_WEBHOOK_SECRET: ${SWITCHBOARD_FEISHU_WEBHOOK_SECRET}
         SWITCHBOARD_FEISHU_APP_ID: ${SWITCHBOARD_FEISHU_APP_ID:-}
         SWITCHBOARD_FEISHU_APP_SECRET: ${SWITCHBOARD_FEISHU_APP_SECRET:-}
       configs:
         - source: switchboard_toml
           target: /etc/switchboard/switchboard.toml
       volumes:
         - switchboard_data:/data

   configs:
     switchboard_toml:
       content: |
         # 粘贴 switchboard.docker.toml 改好后的全文，整体缩进到这一层

   volumes:
     switchboard_data:
   ```

   - `build.context` 是本仓库带固定 commit 的 git URL，`<commit>` 换成要部署的 commit；`dockerfile` 是相对仓库根的路径。
   - `switchboard.toml` 用 `configs.<name>.content` 内联，挂到 `/etc/switchboard/switchboard.toml`，不需要在主机上放文件。内容里的 `$` 会被 compose 当作变量插值，要写成 `$$`。
   - 不写 `ports:`。

2. 在 Dokploy 该服务的 Environment 里填下表中的变量（`NAME=value` 每行一个），compose 里的 `${...}` 从这里取值。
3. 在 Domains 里给 compose 的 `switchboard` 服务绑域名：Service Name 选 `switchboard`，Container Port 填 `8790`，打开 HTTPS，证书选 Let's Encrypt。
4. Deploy。服务日志出现 `[switchboard] relay endpoint ... (transport=hybrid)` 后，按下文「冒烟验收」检查；其中第 5 步的端口检查同样适用，第 6 步的 `docker compose exec` 改在 Dokploy 的容器终端里执行。

**改配置不重建的坑**：compose 察觉不到 `configs.content` 的变化，只改 `switchboard.toml` 再部署时容器不会重建，新配置不生效。给服务加一个随配置变化的 label，例如 `labels: ["switchboard.config-sha=<toml 的哈希>"]`，每次改 toml 同步改它。`labels` 必须写成列表：写成映射时 Dokploy 不再注入它的 Traefik label，域名会返回 404。

**证书坑**：Traefik 只在路由首次加载时申请证书。DNS 记录如果晚于部署才建好，证书申请会失败并一直用默认自签证书；DNS 生效后要改一下域名配置（比如把 HTTPS 关掉再打开）并重新部署，才会重新申请。

**升级**：改 `build.context` 里的 commit 后重新部署。回滚同理，改回上一个可用的 commit；新版本改过表结构时，要连同数据卷一起恢复到升级前的备份（见下文「回滚」）。

## 用 GitHub App 收事件和回写评论

- **收事件**：在 GitHub App 的设置里打开 Webhook，URL 填 `https://<域名>/webhooks/github`，Secret 用 `SWITCHBOARD_GITHUB_WEBHOOK_SECRET`，订阅 Issues、Issue comment、Pull request、Pull request review、Pull request review comment。交付等待还需订阅 Check run、Check suite 或 Workflow run（对应 Checks 或 Actions 读权限）。Hub 和本机 Hibernaut 都需支持 `pr.updated`，路由到本机消费者（默认 `hibernaut`）。CI 通知需含 PR 编号和当前 head，缺少关联 PR 时由截止计时器重查。未打触发标签的人工评审只唤醒已登记的交付。App 装到哪些账号，哪些仓库的事件就会发来，所以 `[routing] unmatched_policy` 要设为 `"reject"`；`[routing.github_owners]` 让某个账号下的新仓库自动路由到 `proj:<仓库名>`，不用再逐个改 `github_repos`。
- **回写哪里**：运行结果默认不回帖到发起任务的 GitHub Issue，只留在 Hibernaut 本机 Outbox；任务显式带 `reply_channel = "github"`、`reply_target = "<owner>/<repo>#<n>"` 时才评论到那个 Issue。`[outbound] reply_to_origin` 列出允许自动回到来源的渠道（默认只有飞书）。
- **回写评论**：`.env` 填 `SWITCHBOARD_GITHUB_APP_ID` 和 `SWITCHBOARD_GITHUB_APP_PRIVATE_KEY`（PEM 整体 base64 成一行），`[outbound] github_app_owners` 列出允许签令牌的账号。Switchboard 每次按仓库签一个只含 Issues、Pull requests 写权限、只覆盖该仓库的安装令牌（缓存到过期前 10 分钟），评论作者是 App 的 bot；名单外的仓库直接拒绝，不调 GitHub。启动日志出现 `[switchboard] GitHub comments as App <id> for <owners>`。私钥能给 App 的所有安装签令牌，只放在 Switchboard 的环境变量里。
- **接入新仓库**：本机在 Hibernaut 检出里执行 `python3 scripts/onboard_project.py <owner>/<repo>`，它克隆仓库到 Hibernaut 检出旁边、在 Orca 登记、建 `hibernaut` 标签、在 `hibernaut.toml` 追加 `[projects.<repo>]`（主 Inbox 归 Steward，加进全局 Steward 的 `forward_to`，`--description` 写说明；原文件留备份；默认开 PR 供人合并，`--auto-merge` 改为自动合并），守护进程热加载后生效。重复执行不改动已有内容，`--dry-run` 只打印将做的事。也可以跟全局 Steward 说，由系统 Steward（`sys:ops`）做同样的事，见 [`docs/inbox-conventions.md`](../../docs/inbox-conventions.md)。

## 本机 Hibernaut 配对

本机（如 Mac）的 `hibernaut.toml`：

```toml
[switchboard]
enabled = true
mode = "relay"
relay_url = "wss://sb.example.com/ws/relay"
mcp_url = "https://sb.example.com/mcp"
consumer_id = "hibernaut"
```

Hibernaut 的运行环境里设置两个变量（缺任一个启动失败）。用共享令牌时填 VPS `.env` 里的值；按 consumer 签令牌时填本机自己生成的令牌，VPS 只登记它的哈希（见下节）：

```bash
export SWITCHBOARD_RELAY_TOKEN=<本机的 Relay 令牌，或 VPS .env 里的 SWITCHBOARD_RELAY_WEBHOOK_SECRET>
export SWITCHBOARD_MCP_TOKEN=<本机的 MCP 令牌，或 VPS .env 里的 SWITCHBOARD_MCP_WEBHOOK_SECRET>
```

`[switchboard]` 段改动需要重启 Hibernaut。`consumer_id` 必须与 VPS 上 `[routing]` 投递的消费方一致（默认 `hibernaut`），同一个 `consumer_id` 同时只能有一个连接，后连上的会顶掉前一个（Close 4009）。

## 按 consumer 签令牌

共享的 `SWITCHBOARD_RELAY_WEBHOOK_SECRET` / `SWITCHBOARD_MCP_WEBHOOK_SECRET` 由所有 consumer 共用，撤掉就全部断开。改为每个 `consumer_id` 一枚令牌后，可以单独撤某一台机器。

- **签发**：在 consumer 所在的机器上生成令牌并算哈希，令牌只留在这台机器，哈希交给 Switchboard：

  ```bash
  token=$(openssl rand -hex 32); printf '%s' "$token" | sha256sum   # Relay、MCP 各做一次
  ```

  `switchboard.toml` 里登记（Relay 与 MCP 分开）：

  ```toml
  [auth.relay]
  hibernaut = "sha256:<64 位十六进制>"
  [auth.mcp]
  hibernaut = "sha256:<64 位十六进制>"
  ```

  这台机器的 `SWITCHBOARD_RELAY_TOKEN`、`SWITCHBOARD_MCP_TOKEN` 填明文令牌，其余配置不变。Relay 用 `hello` 里的 `consumer_id` 认人；`/mcp` 用请求头 `X-Switchboard-Consumer`，Hibernaut 与 Taskboard 会用各自的 `consumer_id` 自动带上（需要升级到带这项改动的版本）。
- **共存期间共享令牌的适用范围**：已在 `[auth.*]` 里列出的 consumer 只认自己的哈希，共享令牌对它失效；没列出的 consumer、以及不带 `X-Switchboard-Consumer` 的 `/mcp` 调用仍认共享令牌。所以列出某个 consumer 后，持有共享令牌的旧机器就不能再以它的身份连 Relay；但在共享变量删除前，它仍能不带请求头调用 `/mcp`。
- **撤销**：把该 consumer 的值改成 `[]`（不要删掉这一行，删掉会让它退回共享令牌），重建 `switchboard` 容器。其他 consumer 不受影响。
- **轮换不断连**：值写成列表 `["sha256:<旧>", "sha256:<新>"]`，consumer 换上新令牌并确认连上后，再删掉旧哈希。
- 改完先跑 `--check`：摘要里有 `consumer tokens: relay …; mcp …; revoked: …`（只显示名字）。同一渠道里两个 consumer 的哈希相同会被拒绝。

### 迁移顺序（以 Hibernaut 从 Mac 换到 Linux 主机为例）

前提：VPS 上的 Switchboard、主机上的 Hibernaut、Taskboard 都已升级到带这项改动的版本，并且只配共享令牌时一切正常（行为与升级前相同）。

1. 在 Linux 主机上为 `hibernaut` 生成 Relay、MCP 两枚令牌，写进主机的 `hb.env`，暂不重启。
2. 把两枚令牌的哈希写进 VPS `switchboard.toml` 的 `[auth.relay]`、`[auth.mcp]`，`--check` 通过后重建 `switchboard`。此刻起共享令牌不能再当 `hibernaut` 连 Relay，Mac 上那枚对 Relay 已经失效。
   从重建到第 3 步重启之间，还在用共享令牌的 Hibernaut 连不上 Relay（按退避重试，日志 `relay rejected authentication`），`/mcp` 上报也会 401。所以挑 Hibernaut 没有 Run 在跑的时候做，重建完立刻做第 3 步。
   Hibernaut 一直有活、等不到空闲时，可以先让它新旧都认：值写成 `["sha256:<新令牌的哈希>", "sha256:<共享令牌的哈希>"]`，重建后 Hibernaut 用旧令牌照常连着，第 3 步就能等它排空（见下）再重启，最后从列表里删掉共享令牌的哈希、再重建一次。这段时间 `--check` 会报 `auth.<渠道>.'hibernaut' is the hash of SWITCHBOARD_*_WEBHOOK_SECRET`，属预期，启动不受影响；不要停在这一步。
3. 重启主机上的 Hibernaut（重新读 `hb.env`；只是自动更新换进程不会）。Linux 主机上要等在跑的 Run 做完再换进程时，用 `systemctl --user kill -s TERM --kill-whom=main hibernaut`：`run_updating.py` 收到后不再派新 Run、等在跑的做完再退出，systemd（`Restart=always`）随即带着新的 `hb.env` 拉起；`systemctl restart` 超过 `TimeoutStopSec`（15 分钟）会强杀在跑的 Run。`delivery_log` 里 `hibernaut` 的事件在断开期间保持 `pending`，连上后补投。确认日志出现 `relay consumer hibernaut connected`，并有一次运行结果经 `/mcp` 上报成功：`inbound_events` 里出现重启后 `source = 'hibernaut'`、`event_type = 'execution.reported'` 的行（Taskboard 对应的是 `source = 'taskboard'` 的 `work.ready`）。
4. 对 Taskboard 做同样的 1–3 步（`consumer_id` 默认 `taskboard`，令牌写进 `deploy/taskboard/.env`）。Dokploy 部署时把两枚令牌另存为 Environment 里的新变量（如 `TASKBOARD_SWITCHBOARD_RELAY_TOKEN`、`TASKBOARD_SWITCHBOARD_MCP_TOKEN`），compose 里 `taskboard` 的 `SWITCHBOARD_RELAY_TOKEN`、`SWITCHBOARD_MCP_TOKEN` 改为引用它们；否则第 5 步删掉共享变量后 Taskboard 拿到空令牌，启动失败。Taskboard 的 Environment 一变容器就会重建，不用再重启。
5. 所有 consumer 都在 `[auth.relay]`、`[auth.mcp]` 里之后，清空 `.env` 的 `SWITCHBOARD_RELAY_WEBHOOK_SECRET` 与 `SWITCHBOARD_MCP_WEBHOOK_SECRET`，重建 `switchboard`。Dokploy 部署时从 Environment 删掉这两个变量，同时删掉 compose 里 `switchboard` 引用它们的两行（留着的话 compose 会警告变量未设置、按空值处理）。这一步之后 Mac 上那对共享令牌彻底作废（包括不带请求头的 `/mcp` 调用）。

回滚：第 2–4 步任一步出问题，从 `[auth.*]` 删掉该 consumer 的行并重建 `switchboard`，它就回到共享令牌。第 5 步之后要回滚，需先把共享变量放回 `.env`。

## 冒烟验收

在本机执行，`sb.example.com` 换成你的域名。

1. TLS 与健康检查：

   ```bash
   curl -fsS https://sb.example.com/healthz
   # {"status": "ok"}
   ```

2. WebSocket 透传（Caddy → `/ws/relay`）：

   ```bash
   curl -sS -o /dev/null -w '%{http_code}\n' --http1.1 --max-time 5 \
     -H 'Connection: Upgrade' -H 'Upgrade: websocket' \
     -H 'Sec-WebSocket-Version: 13' -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==' \
     https://sb.example.com/ws/relay
   # 101（握手成功后连接被 --max-time 截断，curl 退出码 28 属正常）
   ```

3. Relay 鉴权：用一个不会收到事件的 `consumer_id` 外连，约 10 秒内没有任何输出即通过，Ctrl+C 退出；故意填错令牌应打印 `relay rejected authentication`。删掉共享变量（「按 consumer 签令牌」迁移第 5 步）后，没列在 `[auth.relay]` 里的 `consumer_id` 用什么令牌都连不上，这一步只剩错令牌被拒这一半；连通看各 consumer 自己的 `relay consumer <id> connected` 日志。

   ```bash
   SWITCHBOARD_RELAY_TOKEN=<relay 令牌> PYTHONPATH=src \
     python3 -m switchboard.relay_agent --url wss://sb.example.com/ws/relay --consumer-id smoke-test
   ```

   不要拿 `hibernaut` 的真令牌用 `--consumer-id hibernaut`，否则会顶掉正在运行的 Hibernaut。错令牌在鉴权时就被拒，不会顶掉它，所以「用别的 consumer 的令牌冒充 `hibernaut` 应被拒」可以这样测。

4. MCP 鉴权：

   ```bash
   curl -sS https://sb.example.com/mcp \
     -H "Authorization: Bearer <mcp 令牌>" -H 'Content-Type: application/json' \
     -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
   # 返回 submit_work、post_message、decide_approval、report_execution、replay_delivery
   ```

   不带或带错令牌应返回 401。按 consumer 签令牌后，用 consumer 自己的令牌要再带 `-H 'X-Switchboard-Consumer: <consumer_id>'`；删掉共享变量后，不带这个请求头的调用一律 401。

5. 端口检查：从外网 `curl -m 5 http://<VPS IP>:8790/healthz` 应连接失败。

6. 与 Hibernaut 联调（灰度切流第 2 步后）：有事件进来后查看投递状态，`hibernaut` 行应为 `acked`：

   ```bash
   docker compose exec switchboard python3 -c "import sqlite3; print(sqlite3.connect('/data/switchboard.db').execute('SELECT consumer_id, status, count(*) FROM delivery_log GROUP BY 1, 2').fetchall())"
   ```

## 灰度切流

GitHub 和飞书 Webhook 均投到 Switchboard。Hibernaut 通过 Relay 接收公网 Hub 的事件，MCP 可继续走本地入口。

1. 部署 VPS 并完成冒烟验收 1–5。此时还没有外部事件发到 VPS。
2. 本机 Hibernaut 改为 `mode = "relay"`（见上文）并重启。确认启动日志无报错、没有明文告警；用冒烟第 6 步确认 `delivery_log` 中 `hibernaut` 的投递为 `acked`、没有积压的 `pending` / `retry`。
3. 切一个入口：先在一个仓库的 GitHub Webhook 里把 Payload URL 改为 `https://sb.example.com/webhooks/github`（Content type `application/json`，Secret 用 `SWITCHBOARD_GITHUB_WEBHOOK_SECRET`），在 Recent Deliveries 确认 2xx。给一个测试 Issue 加上 `[github] require_label` 指定的标签，确认 Switchboard 的 `delivery_log` 显示 `hibernaut` 已 ACK，并在 Hibernaut 中查到对应的 `sb:github` 事件。
4. 观察一段时间（建议至少一天）没有 `dead_letter` 后，再切飞书事件订阅地址到 `https://sb.example.com/webhooks/feishu`，以及其余仓库。

## 回滚

- **单个入口**：GitHub Webhook 可切回此前可用的 Switchboard 监听地址。飞书事件订阅和卡片回调也需切到可用的 Switchboard。
- **Hibernaut 侧**：`hibernaut.toml` 的 `[switchboard]` 改回原来的 `mode = "in_process"` 并设置原有 `config_path`，重启 Hibernaut，同时把 GitHub 与飞书 Webhook 切到该 Switchboard。`enabled = false` 会暂停这两个渠道。切换前先确认 VPS 上没有发给 `hibernaut` 的 `pending` 投递，否则这些事件要等重新连上才会推送。
- **VPS 版本**：升级前在 Compose 项目目录给运行中的 Switchboard 做 SQLite 在线快照。容器临时目录需容得下一个数据库。Dokploy 可将 `docker compose exec -T switchboard` 换成 `docker exec -i <运行中的容器名>`，并指定本机脚本路径。

  ```bash
  script="$(git rev-parse --show-toplevel)/scripts/backup_sqlite.py"
  tmp=$(mktemp ./switchboard-data-XXXXXXXX) &&
    docker compose exec -T switchboard python - /data/switchboard.db < "$script" > "$tmp" &&
    mv "$tmp" "$tmp.tgz"
  ```

  若需回滚数据库，先停服务并保留原卷，把升级前的 `.tgz` 解到新的空数据卷，确认 `switchboard.db` 归 UID 10001 所有，再用该卷和上一个可用的 commit 重新部署。
- **整体停用**：`docker compose down`（保留数据卷）；`docker compose down -v` 会删除数据库与 Caddy 证书，谨慎使用。
