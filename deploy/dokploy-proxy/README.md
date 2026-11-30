# Dokploy 凭据代理

Linux 上 hb 的运维工具（sys:infra）经它访问 Dokploy。Dokploy 的 API 令牌只有系统用户 `hb-dokploy` 能读，hb 用户和它起的影子任务只拿到一枚本机客户端令牌。设计、三道检查和上机步骤见 [`../linux/README.md`](../linux/README.md) 的「Dokploy：只经凭据代理」和第 2 阶段第 7 步。

```bash
sudo deploy/dokploy-proxy/install.sh --token-file <0400 的令牌文件> --hb-user hibernaut --dry-run
sudo deploy/dokploy-proxy/install.sh --token-file <0400 的令牌文件> --hb-user hibernaut   # 只读
sudo deploy/dokploy-proxy/install.sh --token-file <同一个文件> --hb-user hibernaut --allow-changes   # 切换时
```

| 文件 | 属主与权限 | 内容 |
| :--- | :--- | :--- |
| `/etc/hibernaut-dokploy-proxy/token` | `hb-dokploy` 0400 | Dokploy API 令牌 |
| `/etc/hibernaut-dokploy-proxy/client.token` | `hb-dokploy` 0400 | 本机客户端令牌，重装时保留 |
| `/etc/hibernaut-dokploy-proxy/proxy.env` | `root:hb-dokploy` 0640 | `BASE_URL`、`PORT`、`ALLOW_CHANGES`、`ALLOWED_UID`，没有密钥 |
| `~hibernaut/.config/hibernaut/dokploy-proxy.token` | `hibernaut` 0400 | 客户端令牌的副本 |
| `/opt/hibernaut-dokploy-proxy/` | root | 代码和启动脚本 |

查状态：`systemctl status hibernaut-dokploy-proxy`、`journalctl -u hibernaut-dokploy-proxy`（只有方法、路径和状态码）。
