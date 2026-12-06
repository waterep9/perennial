"use strict";

const state = {
  token: localStorage.getItem("perennial.token") || "",
  view: "overview",
  instances: [],
  selected: null,
  defs: [],
  timer: null,
};

const $ = (id) => document.getElementById(id);

function esc(value) {
  return String(value === null || value === undefined ? "" : value)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function toast(message, isError) {
  const el = $("toast");
  el.textContent = message;
  el.className = "toast show" + (isError ? " err" : "");
  clearTimeout(el._t);
  el._t = setTimeout(() => { el.className = "toast"; }, 3200);
}

function fmtTime(ts) {
  if (!ts) return "—";
  const d = new Date(ts * 1000);
  const p = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function fmtAgo(ts) {
  if (!ts) return "—";
  const sec = Math.max(0, Date.now() / 1000 - ts);
  if (sec < 60) return `${Math.round(sec)} 秒前`;
  if (sec < 3600) return `${Math.round(sec / 60)} 分钟前`;
  if (sec < 86400) return `${Math.round(sec / 3600)} 小时前`;
  return `${Math.round(sec / 86400)} 天前`;
}

function fmtDur(ms) {
  if (ms === null || ms === undefined) return "—";
  return ms >= 1000 ? `${(ms / 1000).toFixed(2)}s` : `${ms}ms`;
}

async function api(path, options) {
  const opts = Object.assign({ headers: {} }, options || {});
  opts.headers = Object.assign({ "Content-Type": "application/json" }, opts.headers);
  if (state.token) opts.headers["Authorization"] = "Bearer " + state.token;
  const resp = await fetch(path, opts);
  const text = await resp.text();
  let body = null;
  try { body = text ? JSON.parse(text) : null; } catch (e) { body = { raw: text }; }
  if (!resp.ok) {
    const err = (body && body.error) || {};
    const message = err.message || ("HTTP " + resp.status);
    const e = new Error(message);
    e.status = resp.status;
    e.code = err.code;
    throw e;
  }
  return body;
}

const STATUS_PILL = {
  running: "info", completed: "ok", failed: "bad", canceled: "warn",
  pending: "", leased: "info", timedout: "bad",
};

function pill(text, kind) {
  return `<span class="pill ${kind || STATUS_PILL[text] || ""}">${esc(text)}</span>`;
}

const FAIL_EVENTS = new Set(["ActivityFailed", "ActivityTimedOut", "StepFailed",
  "StepTimedOut", "WorkflowFailed", "CompensationFailed", "WorkflowCanceled"]);
const DONE_EVENTS = new Set(["WorkflowCompleted", "ActivityCompleted",
  "CompensationCompleted", "SignalConsumed"]);

// ---------------------------------------------------------------- 视图切换

function setView(name, arg) {
  state.view = name;
  document.querySelectorAll("nav.tabs button").forEach((b) => {
    b.classList.toggle("active", b.dataset.view === name);
  });
  document.querySelectorAll("section.view").forEach((s) => {
    s.classList.toggle("active", s.id === "view-" + name);
  });
  const hash = "#" + name + (arg ? "/" + arg : "");
  if (location.hash !== hash) history.replaceState(null, "", hash);
  refresh().then(() => {
    if (name === "instances" && arg) selectInstance(arg);
  });
}

async function refresh() {
  if (!state.token) return;
  try {
    if (state.view === "overview") await loadOverview();
    else if (state.view === "instances") await loadInstances();
    else if (state.view === "defs") await loadDefs();
    else if (state.view === "tasks") await loadTasks();
    else if (state.view === "audit") await loadAudit();
  } catch (e) {
    if (e.status === 401) toast("API Key 无效，请重新输入", true);
    else toast(e.message, true);
  }
}

// ---------------------------------------------------------------- 总览

async function loadOverview() {
  const data = await api("/api/overview");
  const cards = [
    ["运行中实例", data.instances.running, "含等待人工信号"],
    ["已完成", data.instances.completed, "走到终态并产出输出"],
    ["失败", data.instances.failed, "补偿后仍失败"],
    ["已取消", data.instances.canceled, "人工中止"],
    ["待领取任务", data.tasks.pending, "worker 可见"],
    ["租约中", data.tasks.leased, "已分配给 worker"],
    ["累计事件", data.events, "只追加，即事实"],
    ["工作流定义", data.definitions, "含草稿版本"],
  ];
  $("overview-cards").innerHTML = cards.map((c) =>
    `<div class="card"><div class="label">${esc(c[0])}</div>
     <div class="value">${esc(c[1])}</div><div class="hint">${esc(c[2])}</div></div>`
  ).join("");
}

// ---------------------------------------------------------------- 实例

async function loadInstances() {
  const status = $("filter-status").value;
  const wf = $("filter-workflow").value.trim();
  const qs = new URLSearchParams();
  if (status) qs.set("status", status);
  if (wf) qs.set("workflow", wf);
  qs.set("limit", "60");
  const data = await api("/api/instances?" + qs.toString());
  state.instances = data.items;
  $("instances-count").textContent = `${data.items.length} 条`;
  const body = $("instances-body");
  body.innerHTML = data.items.map((i) => `
    <tr class="clickable ${i.id === state.selected ? "selected" : ""}" data-id="${esc(i.id)}">
      <td class="mono">${esc(i.id.replace("wf_", ""))}</td>
      <td>${esc(i.workflow)}<span class="muted"> v${esc(i.version)}</span></td>
      <td>${pill(i.status)}</td>
      <td class="nowrap muted">${esc(fmtAgo(i.created_at))}</td>
    </tr>`).join("");
  $("instances-empty").hidden = data.items.length > 0;
  body.querySelectorAll("tr").forEach((tr) => {
    tr.addEventListener("click", () => selectInstance(tr.dataset.id));
  });
  if (state.selected) await loadInstanceDetail(state.selected);
}

async function selectInstance(id) {
  state.selected = id;
  document.querySelectorAll("#instances-body tr").forEach((tr) => {
    tr.classList.toggle("selected", tr.dataset.id === id);
  });
  await loadInstanceDetail(id);
}

const PHASE_TEXT = {
  pending: "待开始", activity_scheduled: "活动执行中", activity_done: "已完成",
  activity_failed: "失败（可重试）", timer_scheduled: "定时等待", timer_fired: "定时到达",
  waiting_signal: "等待信号", signal_done: "信号已收", skipped: "已跳过",
  failed: "失败", compensating: "补偿中", compensated: "已补偿",
  compensation_failed: "补偿失败",
};

async function loadInstanceDetail(id) {
  const [detail, hist] = await Promise.all([
    api("/api/instances/" + id),
    api("/api/instances/" + id + "/history"),
  ]);
  const inst = detail.instance;
  const st = inst.state;
  const actions = $("detail-actions");
  const canCancel = inst.status === "running";
  actions.innerHTML = `
    <span class="muted mono">${esc(inst.id)}</span>
    <button class="btn danger" id="btn-cancel" ${canCancel ? "" : "disabled"}>取消</button>`;

  const stepsHtml = st.steps.map((s) => `
    <div class="step" data-phase="${esc(s.phase)}">
      <span class="dot"></span>
      <div>
        <div class="name">${esc(s.step_id)}</div>
        <div class="meta">${esc(PHASE_TEXT[s.phase] || s.phase)}
          ${s.attempts ? ` · 尝试 ${s.attempts}` : ""}
          ${s.comp_attempts ? ` · 补偿尝试 ${s.comp_attempts}` : ""}
          ${s.fire_at ? ` · 到期 ${esc(fmtTime(s.fire_at))}` : ""}
          ${s.deadline_at ? ` · 截止 ${esc(fmtTime(s.deadline_at))}` : ""}
        </div>
        ${s.error ? `<div class="err">${esc(s.error)}</div>` : ""}
      </div>
      <span class="pill ${s.phase === "activity_done" ? "ok" : (s.phase.includes("fail") ? "bad" : "")}">${esc(s.phase)}</span>
    </div>`).join("");

  const signals = (inst.signals || []).map((s) =>
    `<div class="ev"><span class="seq">#${esc(s.seq)}</span>
      <span class="type">${esc(s.name)}</span>
      <span class="pay">${esc(JSON.stringify(s.payload))} ${s.consumed ? "<span class='muted'>（已消费）</span>" : "<span class='muted'>（待消费）</span>"}</span></div>`
  ).join("") || `<div class="ev"><span class="seq"></span><span class="type muted">暂无信号</span><span class="pay"></span></div>`;

  const timeline = hist.events.map((e) => {
    const cls = FAIL_EVENTS.has(e.type) ? "fail" : (DONE_EVENTS.has(e.type) ? "done" : "");
    return `<div class="ev ${cls}"><span class="seq">#${e.seq}</span>
      <span class="type">${esc(e.type)}</span>
      <span class="pay">${esc(compact(e.payload))}</span></div>`;
  }).join("");

  $("detail-body").innerHTML = `
    <div class="body">
      <div class="kv">
        <dt>状态</dt><dd>${pill(inst.status)}
          ${st.compensating ? '<span class="pill warn">补偿模式</span>' : ""}
          ${inst.error ? `<span class="pill bad">${esc(inst.error)}</span>` : ""}</dd>
        <dt>工作流</dt><dd>${esc(inst.workflow)} <span class="muted">v${esc(inst.version)}</span></dd>
        <dt>创建 / 更新</dt><dd>${esc(fmtTime(inst.created_at))} / ${esc(fmtTime(inst.updated_at))}</dd>
        <dt>事件数</dt><dd>${esc(hist.events.length)} 条（seq ${esc(inst.seq)}）</dd>
        <dt>输入</dt><dd><code class="mono">${esc(JSON.stringify(inst.input))}</code></dd>
        <dt>输出</dt><dd>${inst.output ? `<code class="mono">${esc(JSON.stringify(inst.output))}</code>` : '<span class="muted">—</span>'}</dd>
      </div>
    </div>
    <div class="body" style="border-top:1px solid var(--line)">
      <div style="font-size:12px;color:var(--ink-faint);margin-bottom:6px">步骤相位（由事件重放得出）</div>
      <div class="steps">${stepsHtml || '<div class="empty">无步骤</div>'}</div>
    </div>
    <div class="body" style="border-top:1px solid var(--line)">
      <div style="font-size:12px;color:var(--ink-faint);margin-bottom:6px">投递信号</div>
      <div class="toolbar">
        <input id="signal-name" type="text" placeholder="risk_approval" />
        <input id="signal-payload" type="text" placeholder='{"approved":true}' value='{"approved":true}' style="min-width:220px" />
        <button class="btn primary" id="btn-signal" ${inst.status === "running" ? "" : "disabled"}>发送</button>
      </div>
    </div>
    <div class="body" style="border-top:1px solid var(--line)">
      <div style="font-size:12px;color:var(--ink-faint);margin-bottom:6px">事件时间线</div>
      <div class="timeline scroll" style="max-height:300px;border:1px solid var(--line);border-radius:8px">${timeline}</div>
    </div>`;

  const cancelBtn = $("btn-cancel");
  if (cancelBtn) {
    cancelBtn.addEventListener("click", async () => {
      if (!confirm("确认取消该实例？未完成的活动任务会作废。")) return;
      try {
        await api("/api/instances/" + id + "/cancel?reason=" + encodeURIComponent("控制台取消"), { method: "POST" });
        toast("已取消");
        await loadInstanceDetail(id);
        await loadInstances();
      } catch (e) { toast(e.message, true); }
    });
  }

  const signalBtn = $("btn-signal");
  if (signalBtn) {
    signalBtn.addEventListener("click", async () => {
      const name = $("signal-name").value.trim();
      if (!name) { toast("请填写信号名", true); return; }
      let payload = null;
      const raw = $("signal-payload").value.trim();
      if (raw) {
        try { payload = JSON.parse(raw); } catch (e) { toast("payload 不是合法 JSON", true); return; }
      }
      try {
        await api("/api/instances/" + id + "/signals", {
          method: "POST", body: JSON.stringify({ name, payload }),
        });
        toast("信号已投递");
        await loadInstanceDetail(id);
      } catch (e) { toast(e.message, true); }
    });
  }
}

function compact(payload) {
  if (payload === null || payload === undefined) return "";
  if (typeof payload === "object") {
    const clone = JSON.parse(JSON.stringify(payload));
    for (const k of Object.keys(clone)) {
      const v = clone[k];
      if (typeof v === "string" && v.length > 60) clone[k] = v.slice(0, 60) + "…";
    }
    const s = JSON.stringify(clone);
    return s.length > 210 ? s.slice(0, 210) + "…" : s;
  }
  return String(payload);
}

// ---------------------------------------------------------------- 定义

async function loadDefs() {
  const data = await api("/api/definitions");
  state.defs = data.items;
  $("defs-body").innerHTML = data.items.map((d) => `
    <tr class="clickable" data-name="${esc(d.name)}">
      <td><b>${esc(d.name)}</b><div class="muted" style="font-size:11.5px">${esc(d.description || "")}</div></td>
      <td>${d.head_version ? "v" + esc(d.head_version) : '<span class="muted">未发布</span>'}</td>
      <td class="muted">${esc(d.version_count)}</td>
    </tr>`).join("") || '<tr><td colspan="3" class="empty">暂无定义</td></tr>';
  document.querySelectorAll("#defs-body tr[data-name]").forEach((tr) => {
    tr.addEventListener("click", () => loadDefDetail(tr.dataset.name));
  });
}

async function loadDefDetail(name) {
  const data = await api("/api/definitions/" + encodeURIComponent(name));
  const d = data.definition;
  $("def-detail").innerHTML = `
    <div class="kv" style="margin-bottom:10px">
      <dt>名称</dt><dd>${esc(d.name)}</dd>
      <dt>版本</dt><dd>v${esc(d.version)} <span class="pill ${d.status === "published" ? "ok" : "warn"}">${esc(d.status)}</span></dd>
      <dt>校验和</dt><dd class="mono">${esc(d.checksum)}</dd>
    </div>
    <pre class="json">${esc(JSON.stringify(d.spec, null, 2))}</pre>`;
}

// ---------------------------------------------------------------- 任务

async function loadTasks() {
  const status = $("filter-task-status").value;
  const qs = status ? "?status=" + encodeURIComponent(status) : "";
  const data = await api("/api/tasks" + qs);
  $("tasks-body").innerHTML = data.items.map((t) => `
    <tr>
      <td class="mono">${esc(t.id.replace("task_", ""))}</td>
      <td>${esc(t.activity)}${t.kind === "compensation" ? ' <span class="pill warn">补偿</span>' : ""}</td>
      <td>${esc(t.attempt)}</td>
      <td>${pill(t.status)}</td>
      <td class="nowrap muted">${esc(fmtTime(t.visible_at))}</td>
      <td class="muted">${t.lease_owner ? esc(t.lease_owner) + " · " + esc(fmtAgo(t.lease_expires_at)) : "—"}</td>
    </tr>`).join("") || '<tr><td colspan="6" class="empty">队列为空</td></tr>';
}

// ---------------------------------------------------------------- 审计

async function loadAudit() {
  const data = await api("/api/audit?limit=80");
  $("audit-body").innerHTML = data.items.map((a) => `
    <tr>
      <td class="muted">${esc(a.id)}</td>
      <td class="nowrap mono">${esc(fmtTime(a.ts))}</td>
      <td>${esc(a.actor)}</td>
      <td class="mono">${esc(a.action)}</td>
      <td class="mono">${esc(a.resource)}</td>
      <td class="mono muted">${esc(a.hash.slice(0, 12))}…</td>
    </tr>`).join("") || '<tr><td colspan="6" class="empty">暂无审计记录</td></tr>';
}

// ---------------------------------------------------------------- 启动

function connect() {
  state.token = $("token").value.trim();
  localStorage.setItem("perennial.token", state.token);
  refresh();
}

function boot() {
  const hash = (location.hash || "#overview").slice(1);
  const parts = hash.split("/");
  const view = parts[0];
  const arg = parts[1] || null;
  if (["overview", "instances", "defs", "tasks", "audit"].includes(view)) state.view = view;
  if (view === "instances" && arg) state.selected = arg;
  document.querySelectorAll("nav.tabs button").forEach((b) => {
    b.classList.toggle("active", b.dataset.view === state.view);
  });
  document.querySelectorAll("section.view").forEach((s) => {
    s.classList.toggle("active", s.id === "view-" + state.view);
  });

  const params = new URLSearchParams(location.search);
  const queryToken = params.get("token");
  if (queryToken) {
    state.token = queryToken;
    localStorage.setItem("perennial.token", queryToken);
  }
  $("token").value = state.token;

  document.querySelectorAll("nav.tabs button").forEach((b) => {
    b.addEventListener("click", () => setView(b.dataset.view));
  });
  $("btn-connect").addEventListener("click", connect);
  $("token").addEventListener("keydown", (e) => { if (e.key === "Enter") connect(); });
  $("btn-refresh-instances").addEventListener("click", loadInstances);
  $("filter-status").addEventListener("change", loadInstances);
  $("filter-workflow").addEventListener("change", loadInstances);
  $("btn-refresh-defs").addEventListener("click", loadDefs);
  $("btn-refresh-tasks").addEventListener("click", loadTasks);
  $("filter-task-status").addEventListener("change", loadTasks);
  $("btn-refresh-audit").addEventListener("click", loadAudit);
  $("btn-verify-audit").addEventListener("click", async () => {
    try {
      const r = await api("/api/audit/verify");
      $("audit-verdict").textContent = r.valid
        ? `✓ 哈希链完整（${r.checked} 条）` : `✗ 第 ${r.broken_at} 条被篡改`;
    } catch (e) { toast(e.message, true); }
  });

  refresh().then(() => {
    if (state.view === "instances" && arg) selectInstance(arg);
  });
  state.timer = setInterval(() => { if (state.token) refresh(); }, 3000);
}

boot();
