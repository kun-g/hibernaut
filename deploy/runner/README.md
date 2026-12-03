# Runner 节点部署（macOS launchd）

- 每台机器单进程的自治执行节点（推荐）：[`autonomous-node.example.toml`](autonomous-node.example.toml)，需求与配置见 [`docs/requirements/autonomous-runner-v2.md`](../../docs/requirements/autonomous-runner-v2.md)。
- 远端只读查询节点（`runner.agent_service`）：[`REMOTE.md`](REMOTE.md)。
- 受限可写开发节点（`runner.worker_service`）：[`WRITABLE.md`](WRITABLE.md)。

设计与安全边界见 [`docs/runner.md`](../../docs/runner.md)。每一步都由人在部署机上做，代码合入不会改线上配置，也不会启动服务。
