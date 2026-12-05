function pill(text, color) {
  return `<span class="pill ${color}">${esc(text)}</span>`;
}

let fleetClock;

function syncFleetClock(stamp, monotonic, wall) {
  const server = Date.parse(stamp);
  if (Number.isFinite(server)) fleetClock = {server, monotonic, wall};
}

function observed(source) {
  if (!source?.observed_at || !fleetClock) return false;
  const elapsed = Math.max(performance.now() - fleetClock.monotonic, Date.now() - fleetClock.wall);
  const age = fleetClock.server + elapsed - Date.parse(source.observed_at);
  return age >= -5000 && age < 90000;
}

function linkState(value) {
  return value === true ? "已连接" : value === false ? "未连接" : "未知";
}

function uplink(snap) {
  if (!snap.fleet) return linkState(snap.hb.daemon ? snap.sb.hb_relay_connected : null);
  return linkState(observed(snap.fleet.hub) ? snap.fleet.hub.sb_relay : null);
}

function healthBadge(hub) {
  if (!observed(hub)) return pill(hub?.observed_at ? "数据过期" : "数据源不可达", "amber");
  const label = {ok: "正常", degraded: "降级", unhealthy: "异常"}[hub.health] || "未知";
  return pill("全局" + label, {ok: "green", degraded: "amber", unhealthy: "red"}[hub.health] || "gray");
}

function fleetNodeState(node, hub) {
  if (node.error) return node.error;
  if (!observed(node)) return node.observed_at ? "观测未知（数据过期）" : "观测未知（数据源不可达）";
  if (!observed(hub)) return "连接未知";
  return node.online === true ? "在线" : node.online === false ? "离线" : "连接未知";
}

function fleetTotals(nodes, hub) {
  const online = nodes.filter(n => fleetNodeState(n, hub) === "在线");
  const unknown = nodes.some(n => !["在线", "离线"].includes(fleetNodeState(n, hub)));
  const sum = key => nodes.length > 0 && !unknown && online.every(n => Number.isInteger(n[key]))
    ? online.reduce((a, n) => a + n[key], 0) : "—";
  return {online: online.length, unknown, used: sum("used"), capacity: sum("capacity")};
}

function reclaimText(hub) {
  if (!observed(hub) || !hub.reclaim) return "回收账本未知";
  const r = hub.reclaim;
  return `待回收 ${r.pending} · 租约阻塞 ${r.blocked} · 已保全 ${r.preserved}`;
}

function hubCard(fleet) {
  const h = fleet.hub, fresh = observed(h);
  const pid = n => !fresh || n == null ? "未知" : n === 0 ? "未运行" : "PID " + n;
  const business = k => fresh && h.checks?.hb_db === "ok" ? esc(h.business?.[k] ?? "—") : "—";
  const ready = !fresh || h.reachable == null ? "未知" : h.reachable ? "TCP 可达" : "不可达";
  return `<div class="svc-card"><div class="svc-head"><div class="svc-title">Hibernaut <span class="svc-tag">${esc(h.name || "主控")}</span></div>${healthBadge(h)}</div>
    <div class="svc-kv">
      <div class="kv-item"><span class="kv-label">主控 HTTP</span><span class="kv-val">${ready} · ${pid(h.pid)}</span></div>
      <div class="kv-item"><span class="kv-label">监督进程 / ccpeer</span><span class="kv-val">${pid(h.supervisor)} / ${pid(h.ccpeer)}</span></div>
      <div class="kv-item"><span class="kv-label">待处理事件 / 待审批</span><span class="kv-val">${business("pending_events")} / ${business("pending_approvals")}</span></div>
      <div class="kv-item"><span class="kv-label">失败事件 / 发送失败</span><span class="kv-val">${business("failed_events")} / ${business("failed_outbox")}</span></div>
    </div><div class="svc-foot"><small>主控观测 · ${esc(fmtTime(h.observed_at))}</small><a href="/details#fleet" onclick="goDetails('fleet');return false">详情 →</a></div></div>`;
}

function renderFleet(fleet) {
  const overview = document.getElementById("fleetOverview");
  document.querySelector('[data-tab="fleet"]').hidden = !fleet;
  overview.hidden = !fleet;
  if (!fleet) return;
  const h = fleet.hub, nodes = fleet.nodes, total = fleetTotals(nodes, h);
  const title = fleet.error || `自治节点 · ${total.online}/${nodes.length} ${total.unknown ? "已确认在线（含未知）" : "在线"}`;
  const panel = `<div class="panel-box"><div class="panel-head"><h3>${title}</h3><span class="mono">在线槽位占用 ${total.used} / ${total.capacity}</span></div>
    <div class="fleet-nodes">${nodes.map(n => {
      const status = fleetNodeState(n, h);
      const color = status === "在线" ? "green" : status === "离线" ? "red" : "amber";
      return `<div class="fleet-node"><div class="svc-head"><b>${esc(n.id || n.name)}</b>${pill(status, color)}</div>
        <div class="svc-foot"><span>${status === "在线" ? esc(n.used ?? "—") : "—"} / ${observed(n) ? esc(n.capacity ?? "—") : "—"} 槽</span><small>${esc(fmtTime(n.observed_at))}</small></div></div>`;
    }).join("") || '<div class="empty">未配置节点观测源</div>'}</div></div>`;
  overview.innerHTML = panel + `<div class="fleet-note"><span>${reclaimText(h)}</span>
    <a href="/details#fleet" onclick="goDetails('fleet');return false">查看工作区 →</a></div>`;
  const r = observed(h) ? h.reclaim : null;
  const labels = {failed_events: "失败事件", pending_events: "待处理事件", pending_approvals: "待审批", failed_outbox: "发送失败", failed_runs_24h: "24 小时失败 Run"};
  const metrics = observed(h) ? Object.entries(h.business || {}).map(([k,v]) => `${esc(labels[k] || k)} ${esc(v)}`).join(" · ") : "";
  document.getElementById("tab-fleet").innerHTML = panel + `
    <div class="panel-box"><div class="panel-head"><h3>${esc(h.name || "主控")} · 全局健康</h3>${healthBadge(h)}</div>
      <div class="fleet-note">${metrics || "业务计数未知"}<small>主控 HealthMonitor · ${esc(fmtTime(h.observed_at))}</small></div></div>
    <div class="panel-box"><div class="panel-head"><h3>自治工作区回收</h3><span>${reclaimText(h)}</span></div>
      <div class="tbl-scroll"><table><thead><tr><th>工作区</th><th>原节点</th><th>回收状态</th><th>主控保全引用</th><th>更新时间</th></tr></thead>
      <tbody>${r?.rows.length ? r.rows.map(row => {
        const stage = row.lease_blocked ? "读写租约阻塞" : row.status === "reclaimed" ? "已回收" :
          row.status === "active" ? "任务持有" : ({offline:"待节点上线", blocked:"回收受阻", retry:"等待重试", hub_save_failed:"主控保全待重试", node_save_failed:"节点保全受阻"}[row.retry] || "待回收");
        return `<tr><td class="cell-wrap">${esc(row.work_key)}</td><td>${esc(row.runner_id)}</td><td>${pill(stage, row.status === "pending" ? "amber" : "gray")}</td>
          <td class="cell-wrap mono">${esc(row.kept_ref || (row.already_pushed ? "提交已在远端" : "—"))}</td><td>${esc(fmtTime(row.updated_at))}</td></tr>`;
      }).join("") : `<tr><td colspan="5" class="empty">${r ? "暂无自治工作区记录" : "回收账本不可用"}</td></tr>`}</tbody></table></div>
      <div class="fleet-note"><small>主控 node_workspaces · ${r ? `已回收 ${r.reclaimed} · 显示 ${r.rows.length} / ${r.total} 条` : "未知"}</small></div></div>
    <div class="fleet-note"><small>观测时间以主控时钟为准，样本满 90 秒显示未知。自治 Relay 由主控登记和两端进程的 TCP 连接核对。槽位来自节点配置，占用来自当前进程尚未结算的 Run 回执。</small></div>`;
}
