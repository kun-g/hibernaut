# 声明式 Agent（Directory-as-Agent）与可组合 Toolsets 需求

这份文档定义 Hibernaut 上层 Agent 的简化配置与统一执行模型，目标是在不削弱底座安全门禁与并发隔离的前提下，让新增一个通用 Agent 达到接近 Orca 的简洁度。用词以 [glossary.md](../glossary.md) 为准。

## 要的结果

1. **目录即 Agent（Directory-as-Agent）**：把一个 Agent 的身份、指令、默认模型、工作区模式与工具包收口到一个自包含目录（`SOUL.md` / `SKILL.md` + 可选 `agent.toml`），在 `hibernaut.toml` 里用 2–3 行即可挂载运行，无需手写 `[launchers.*]`、`[executors.*]`、`[roles.*]` 或样板权限表。
2. **统一通用执行器 + 可组合 `toolsets`**：把当前分散在 `role_executor`、`steward` 变体与 `inbox_bindings` 特例开关（`system_tools` / `ops_tools` / `repo_tools`）里的能力，统一收口为声明式 `toolsets` 注册表；`report` JSON Schema 改为可选（不写即自由对话/回复模式，写了才做强校验）。
3. **约定优于配置（Zero-Boilerplate Defaults）**：内置默认 `claude-code` 驱动与合理默认值，允许在 `[agents.<id>]` 上直接声明 `inbox`、`model`、`effort`、`workspace`、`toolsets`，自动生成单条隐式 Inbox 绑定。
4. **`sde` 收口为独立 `workflow`**：把多阶段研发流水线（开发 → 多轮评审 → PR/CI 交付）明确表示为 `workflow = "sde"`，同时 100% 保留原有 `role = "sde"` 及全部存量配置写法。

不归这里：改变 L0–L3 分层边界、弱化 `PermissionPort` 或零真实密钥约束、重写 `runner` / `switchboard` / `memory_hub` 协议。

---

## 不可逆外部契约（External Contracts）

### 1. Agent 目录格式（`from = "<dir>"`）

当 `[agents.<id>]` 指定 `from` 时（支持 `~` 与相对 `hibernaut.toml` 所在目录的路径）：

- 目录必须存在，且包含 **`SOUL.md` 或 `SKILL.md`**（若两者都存在，按 `SOUL.md` → `SKILL.md` 顺序加载；两者都缺失则配置加载报错）。
- 目录内可选包含 **`agent.toml`**，支持字段：
  - `description` (`str`，可选)
  - `model` (`str`，可选，默认继承驱动默认值)
  - `effort` (`"low" | "medium" | "high" | "xhigh" | "max"`，可选)
  - `workspace` (`"none" | "readonly" | "worktree"`，可选，默认 `"readonly"`)
  - `workdir` (`str`，可选，相对路径以该 Agent 目录为基准解析)
  - `toolsets` (`list[str]`，可选，默认 `[]`)
  - `report` (`str | table`，可选；省略则以自由文本回复模式运行，不强制 JSON Schema)
  - `interactive` (`bool`，可选，默认 `false`)
  - `skills` (`list[str]`，可选，追加的额外 `SKILL.md` 路径)
- `hibernaut.toml` 中 `[agents.<id>]` 显式写出的字段覆盖 `agent.toml` 同名字段；未知字段一律 fail-fast 报错。

### 2. `[agents.<id>]` 极简配置契约

除存量写法外，`[agents.<id>]` 新增支持以下极简字段（可与 `from` 组合，也可纯内联使用）：

- `from` (`str`，可选)：Agent 目录路径。
- `inbox` (`str`，可选)：精确 `inbox_id`（如 `"user:researcher"` 或 `"sys:audit"`）。填写后自动生成一条等价的隐式 Inbox 绑定，路由到该 Agent；若与显式 `[[runtime.inbox_bindings]]` 或 `[projects.<p>]` 冲突，必须在配置校验阶段报错。
- `workdir` (`str`，可选)：无项目归属的 Inbox 启动目录（若未在 `agent.toml` 或 `[agents.<id>]` 指定且 `workspace != "none"` 且不属于任何项目，配置校验报错）。
- `workspace` (`"none" | "readonly" | "worktree"`，可选，默认 `"readonly"`)。
- `toolsets` (`list[str]`，可选)。
- `instructions` (`str | list[str]`，可选)：纯内联 Agent 可直接写指令文本或 `SKILL.md` 路径，无需建 `[roles.*]`。
- `report` (`str | table`，可选)：可选 JSON Schema；省略则不传 `--json-schema`，直接以模型文本回复作为 `Emit` 输出。
- `executor` (`str`，可选)：**省略时自动使用内置默认 `claude-code` 驱动**（无需在 `hibernaut.toml` 中显式声明 `[executors.claude-code]` 或 `[launchers.claude]`）。若配置了 `[launchers.claude]`，内置默认驱动自动采用该 launcher（便于测试与本地包装脚本接入）。
- `workflow` (`"sde"`，可选)：显式声明该 Agent 运行重型多阶段流水线（等价于 `role = "sde"` 的全部能力与选项）。

### 3. 可组合 `toolsets` 契约

内置 Toolset 注册表须至少支持以下标准名称（支持通过注册机制扩展，禁止在核心派发里写死新特例分支）：

| Toolset 名称 | 能力范围 | 默认权限档位（可被权限表收紧，不可抬升 `block`） |
| :--- | :--- | :--- |
| `read_files` | `Read`, `Grep`, `Glob`（受限于只读/工作区边界） | `allow` |
| `memory` | Memory Hub 读写工具（受现有分区与审批约束） | 遵循 Memory Hub 默认门禁 |
| `forward` | `forward_to_inbox`（受 `forward_to` 白名单约束） | `allow` / `steward`（遵循现有规则） |
| `system_ops` | 原 `system_tools` 能力（只读状态/项目接入与补配） | 同现有 `system_tools` 安全限制 |
| `dokploy` | 原 `ops_tools` 能力（预发布直通，生产部署/删除 `person` 审批） | 遵循现有 `ops_tools` 门禁 |
| `github_repo` | 原 `repo_tools` 能力（建私有仓与首个版本导入） | 遵循现有 `repo_tools` 门禁 |

- 未知的 toolset 名称必须在 `load_config` / `--check` 阶段 fail-fast 报错，列出支持的 toolsets。
- 当 `workspace = "readonly"` 时，任何写文件内置工具（`Edit`, `Write`, `MultiEdit`, `NotebookEdit`）与 `Bash` 仍须强制置于 `--disallowedTools`，且运行前后须校验检出目录指纹未被篡改。
- 启动门禁：通用 Agent 的启动与受限工具仍须经过 `PermissionPort.check()`；未显式放行的受控能力走 `Suspend` 等审批，显式 `block` 的工具直接拒绝且旧批准不可覆盖 `block`。

---

## 需求清单

**R1 目录即 Agent，零样板即可运行。**
仅配置 `[agents.<id>]` 的 `from` 和 `inbox`（不写 `[launchers]`、`[executors]`、`[roles]`、`[[runtime.inbox_bindings]]`），通过 `--check` 并接收事件后，Agent 加载 `SOUL.md` 作为系统指令运行，自由文本回复直接写入 Outbox。

**R2 纯内联极简 Agent 与可选结构化输出。**
无需创建 `[roles.*]`，在 `[agents.<id>]` 中内联 `instructions` + `inbox` 即可运行；不写 `report` 时按自由对话文本交付，写了 `report` JSON Schema 时严格校验结构（合法通过、不合规失败）。

**R3 Toolsets 可自由组合且受默认权限门禁约束。**
通用 Agent 可组合 `toolsets = ["read_files", ...]`；每个 toolset 的工具通过 `--allowedTools` / MCP 正确暴露，且所有启动与受控工具调用均经过 `PermissionPort.check()`（`allow` 直接跑、`defer` 挂起等批准、`block` 拒绝且不可被历史批准绕过）。

**R4 原 Steward 变体能力统一收口到 Toolsets。**
`system_ops`、`dokploy`、`github_repo` 等能力可直接通过 Agent 的 `toolsets` 声明生效（不再强制依赖在 `[[runtime.inbox_bindings]]` 上写特例布尔开关），并保留原有安全前置校验（例如 `dokploy` 需要 `[ops_tools] dokploy_script`、`github_repo` 需要 `[repo_tools] owner` 与 `[gdrive]` 代理配置）。

**R5 只读防篡改与零真实密钥红线不降级。**
`workspace = "readonly"` 的 Agent 在执行过程中若修改或暂存了工作目录文件，结果必须作废并回报 `failed`；`agent.toml` 或内联配置中出现真实密钥前缀（如 `sk-`）或路径穿越（`../` 越出允许边界），配置加载必须 fail-fast 拒绝。

**R6 热更新生效。**
修改目录内的 `SOUL.md` 或 `agent.toml`（如模型或指令），下次 Run 自动使用新内容，无需重启进程。

**R7 `workflow = "sde"` 独立声明与全量向后兼容。**
`[agents.<id>]` 支持 `workflow = "sde"`；现有 `hibernaut.example.toml` 以及所有旧写法（`[executors.*]`、`[roles.*]`、`role = "sde" | "steward" | "code-reviewer"`、`[[runtime.inbox_bindings]]`、`system_tools` / `ops_tools` / `repo_tools`）全部保持 100% 兼容。

**R8 非法配置 fail-fast。**
`from` 目录不存在、目录缺少 `SOUL.md`/`SKILL.md`、未知 `toolsets`、未知字段、`inbox` 与显式绑定冲突、`workspace = "none"` 搭配 `read_files` 等非法组合，均在 `load_config` / `--check` 阶段抛出清晰 `ValueError`。

---

## 硬约束

**C1 严格遵守 L0–L3 单向依赖铁律**：`lint-imports` 0 broken，不引入任何第三方运行依赖（`pyproject.toml` `dependencies = []`）。
**C2 禁止削弱或删除现有测试断言**：现有全量 `pytest`、四道门禁（`lint-imports`、`ruff check`、`pytest -n auto --dist worksteal -v`、`pyright`）必须全部通过。
**C3 可执行黑盒验收门禁**：`python3 scripts/acceptance/verify_declarative_agents.py` 必须全部通过（0 failed / 0 skipped）。
