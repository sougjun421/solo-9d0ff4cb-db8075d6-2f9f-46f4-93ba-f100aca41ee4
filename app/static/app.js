"use strict";

const POLL_MS = 900;

const PHASE_LABEL = {
  producing: "主容器运行中",
  awaiting_main: "已上传 · 等主容器退出",
  produced: "主容器成功 · 待上传",
  uploading: "上传中",
  retrying: "上传失败 · 可重传",
  published: "成功 · 可下载",
  main_failed: "主容器失败 · 可重跑",
};

const EVENT_KIND_LABEL = {
  submitted: "提交",
  "producer-dispatched": "主容器启动",
  produced: "生成文件",
  "main-exit": "主容器退出",
  "upload-start": "上传开始",
  "upload-done": "上传完成",
  "upload-failed": "上传失败",
  "upload-ignored": "忽略迟到结果",
  "upload-retry-requested": "请求重传",
  "upload-lease-expired": "上传租约过期",
  quarantine: "隔离失败文件",
  "staging-discarded": "丢弃暂存",
  state: "状态",
  publish: "发布",
  published: "已发布",
  "publish-failed": "发布失败",
  rerun: "重跑",
};

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

const state = {
  runs: [],
  toastTimer: null,
  pending: new Set(),
  preflightId: null,
  preflight: null,
  activePoll: 0,
};

const PREFLIGHT_STATUS_LABEL = {
  pending: "等待回报",
  ok: "通过",
  failed: "未通过",
};

const PREFLIGHT_VERDICT_LABEL = {
  checking: "探测中…",
  passed: "通过 · 已创建 Job",
  failed: "未通过 · 未创建 Job",
};

const PREFLIGHT_EVENT_LABEL = {
  submitted: "提交",
  "main_write-ok": "主容器写源目录",
  "main_write-failed": "主容器写源目录失败",
  "main_write-missing": "主容器写源目录缺回报",
  "sidecar_read-ok": "边车读回源目录",
  "sidecar_read-failed": "边车读回源目录失败",
  "sidecar_read-missing": "边车读回源目录缺回报",
  "sidecar_write-ok": "边车写暂存目录",
  "sidecar_write-failed": "边车写暂存目录失败",
  "sidecar_write-missing": "边车写暂存目录缺回报",
  "control_read-ok": "控制端读回暂存目录",
  "control_read-failed": "控制端读回暂存目录失败",
  "control_read-missing": "控制端读回暂存目录缺回报",
  "job-created": "创建 Job",
  "job-create-failed": "创建 Job 失败",
  "report-ignored": "忽略迟到回报",
  verdict: "判定",
};

function fmtBytes(n) {
  if (!n && n !== 0) return "—";
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / 1024 / 1024).toFixed(2)} MiB`;
}

function fmtSha(s) {
  return s ? s.slice(0, 12) + "…" : "—";
}

function toast(message, kind = "info") {
  let el = $(".toast");
  if (!el) {
    el = document.createElement("div");
    el.className = "toast";
    document.body.appendChild(el);
  }
  el.textContent = message;
  el.className = `toast show ${kind}`;
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => el.classList.remove("show"), 3600);
}

async function api(method, path, body) {
  const opts = { method, headers: { Accept: "application/json" } };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const resp = await fetch(path, opts);
  let data = null;
  try {
    data = await resp.json();
  } catch (_) {
    /* non-JSON error page */
  }
  if (!resp.ok) {
    const msg = (data && (data.error || data.reason)) || `HTTP ${resp.status}`;
    throw new Error(msg);
  }
  return data;
}

function setConnection(ok) {
  const el = $("#conn");
  el.textContent = ok ? "控制面在线" : "控制面离线";
  el.className = `status-pill ${ok ? "online" : "offline"}`;
}

function mainExitAction(run) {
  // Only offer the manual exit once the file is already delivered and the run
  // is just waiting on the main container. Clicking earlier would mean "exited
  // without a complete file", which is correctly treated as a failure.
  if (run.phase === "awaiting_main") {
    return { action: "exit", label: "让主容器现在退出" };
  }
  return null;
}

function renderActions(run, box) {
  box.innerHTML = "";
  const add = (label, handler, extra = "") => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `small ${extra}`;
    btn.textContent = label;
    btn.addEventListener("click", async () => {
      btn.disabled = true;
      try {
        await handler(btn);
      } catch (err) {
        toast(err.message || String(err), "error");
      } finally {
        btn.disabled = false;
      }
    });
    box.appendChild(btn);
  };

  if (run.downloadable && run.download_url) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "small primary";
    btn.textContent = `下载 ${run.download_name || "文件"}`;
    btn.addEventListener("click", () => window.location.assign(run.download_url));
    box.appendChild(btn);
  }

  if (run.can_retry_upload) {
    add("重传原文件", async () => {
      await api("POST", `/api/runs/${run.run_id}/retry-upload`);
      toast("已安排重传原始文件", "ok");
      await refresh();
    });
  }

  if (run.can_rerun) {
    add("重跑", async () => {
      await api("POST", `/api/runs/${run.run_id}/rerun`);
      toast("已启动新一轮尝试", "ok");
      await refresh();
    }, "primary");
  }

  const manual = mainExitAction(run);
  if (manual) {
    add(manual.label, async () => {
      const code = Number(run.plan && run.plan.main_exit_code) || 0;
      await api("POST", `/api/runs/${run.run_id}/main-exit`, { exit_code: code });
      toast("已安排主容器退出", "ok");
      await refresh();
    });
  }
}

function renderRun(run) {
  const tpl = $("#run-template").content.firstElementChild.cloneNode(true);
  tpl.dataset.phase = run.phase;
  $(".run-id", tpl).textContent = run.run_id;
  $(".run-file", tpl).textContent = run.filename;

  const badge = $(".badge", tpl);
  badge.textContent = PHASE_LABEL[run.phase] || run.phase;
  badge.classList.add(run.phase);

  const meta = $(".run-meta", tpl);
  const bits = [];
  bits.push(`<span>第 <b>${run.attempt}</b> 轮</span>`);
  bits.push(`<span>主容器退出码 <b>${run.main_exit_code ?? "—"}</b></span>`);
  bits.push(`<span>上传次数 <b>${run.upload_attempts}</b></span>`);
  if (run.produced_bytes) {
    bits.push(`<span>文件 <b>${fmtBytes(run.produced_bytes)}</b></span>`);
    bits.push(`<span>sha256 <b>${fmtSha(run.produced_sha256)}</b></span>`);
  }
  if (run.published_at) bits.push(`<span>发布于 <b>${run.published_at}</b></span>`);
  meta.innerHTML = bits.join("");
  if (run.last_upload_error) {
    const err = document.createElement("div");
    err.className = "error-line";
    err.textContent = `最近错误：${run.last_upload_error}`;
    meta.appendChild(err);
  }

  const actions = $(".run-actions", tpl);
  renderActions(run, actions);

  const log = $(".run-log ol", tpl);
  for (const ev of run.events.slice().reverse()) {
    const li = document.createElement("li");
    li.dataset.kind = ev.kind;
    const at = document.createElement("span");
    at.className = "at";
    at.textContent = ev.at.slice(11, 19);
    const kind = document.createElement("span");
    kind.className = "kind";
    kind.textContent = `[${EVENT_KIND_LABEL[ev.kind] || ev.kind}]`;
    li.append(at, kind, document.createTextNode(" " + ev.detail));
    log.appendChild(li);
  }

  return tpl;
}

function renderRuns() {
  const box = $("#runs");
  if (!state.runs.length) {
    box.innerHTML = '<p class="empty">还没有运行记录。</p>';
    return;
  }
  const frag = document.createDocumentFragment();
  for (const run of state.runs) frag.appendChild(renderRun(run));
  box.replaceChildren(frag);
}

async function refresh() {
  try {
    const data = await api("GET", "/api/runs");
    state.runs = data.runs || [];
    setConnection(true);
    renderRuns();
  } catch (err) {
    setConnection(false);
    console.error(err);
  }
}

function renderPreflight(pf) {
  const panel = $("#preflight-panel");
  panel.hidden = false;

  const verdict = $("#preflight-verdict");
  verdict.textContent = PREFLIGHT_VERDICT_LABEL[pf.verdict] || pf.verdict;
  verdict.className = `preflight-verdict ${pf.verdict}`;

  const bits = [];
  bits.push(`<span>探测 <b>${pf.probe_id}</b></span>`);
  bits.push(`<span>参数 <b>${pf.filename}</b> · ${pf.lines} 行</span>`);
  if (!pf.decided) {
    bits.push(
      `<span>剩余 <b>${pf.remaining_s.toFixed(1)}s</b> / ${pf.timeout_s}s</span>`
    );
  } else {
    bits.push(`<span>判定于 <b>${(pf.decided_at || "").slice(11, 19)}</b></span>`);
    bits.push(`<span>用时 <b>${pf.elapsed_s.toFixed(2)}s</b></span>`);
  }
  $("#preflight-meta").innerHTML = bits.join("");

  const legs = $("#preflight-legs");
  legs.innerHTML = "";
  for (const leg of pf.legs) {
    const card = document.createElement("div");
    card.className = `leg ${leg.status}`;
    const head = document.createElement("div");
    head.className = "leg-head";
    const title = document.createElement("span");
    title.textContent = leg.label;
    const badge = document.createElement("span");
    badge.className = `leg-badge ${leg.status}`;
    badge.textContent =
      leg.status === "ok"
        ? "通过"
        : leg.status === "failed"
        ? "未通过"
        : "检查中";
    head.append(title, badge);
    const list = document.createElement("ul");
    for (const check of leg.checks) {
      const li = document.createElement("li");
      li.className = check.status;
      const mark = document.createElement("span");
      mark.className = "check-mark";
      mark.textContent =
        check.status === "ok" ? "✓" : check.status === "failed" ? "✗" : "…";
      const who = document.createElement("span");
      who.className = "check-who";
      who.textContent = `${check.actor} ${check.action}`;
      const detail = document.createElement("span");
      detail.className = "check-detail";
      detail.textContent = check.detail || PREFLIGHT_STATUS_LABEL[check.status];
      li.append(mark, who, detail);
      list.appendChild(li);
    }
    card.append(head, list);
    legs.appendChild(card);
  }

  const created = $("#preflight-created");
  if (pf.created) {
    created.hidden = false;
    created.textContent = `已按提交时的参数创建 Job ${pf.run_id}（计划：${pf.plan.order === "sidecar_first" ? "边车先传" : "主容器先退"}，退出码 ${pf.plan.main_exit_code}），下方运行记录会继续显示它的进展。`;
  } else if (pf.decided) {
    created.hidden = false;
    created.textContent = `本次未创建 Job。${(pf.failures || []).join("；")}`;
  } else {
    created.hidden = true;
  }

  const log = $("#preflight-events");
  log.innerHTML = "";
  for (const ev of (pf.events || []).slice().reverse()) {
    const li = document.createElement("li");
    li.dataset.kind = ev.kind;
    const at = document.createElement("span");
    at.className = "at";
    at.textContent = ev.at.slice(11, 19);
    const kind = document.createElement("span");
    kind.className = "kind";
    kind.textContent = `[${PREFLIGHT_EVENT_LABEL[ev.kind] || ev.kind}]`;
    li.append(at, kind, document.createTextNode(" " + ev.detail));
    log.appendChild(li);
  }
}

function stopPreflightPoll() {
  if (state.activePoll) {
    clearInterval(state.activePoll);
    state.activePoll = 0;
  }
}

async function pollPreflight() {
  if (!state.preflightId) return;
  try {
    const pf = await api("GET", `/api/preflights/${state.preflightId}`);
    state.preflight = pf;
    renderPreflight(pf);
    if (pf.decided) {
      stopPreflightPoll();
      if (pf.created) {
        toast("验卷通过，Job 已创建", "ok");
        await refresh();
      } else {
        toast("验卷未通过，本次未创建 Job", "error");
      }
    }
  } catch (err) {
    if (String(err.message).includes("unknown preflight")) stopPreflightPoll();
    console.error(err);
  }
}

function startPreflight(probeId) {
  state.preflightId = probeId;
  state.preflight = null;
  stopPreflightPoll();
  $("#preflight-panel").hidden = false;
  $("#preflight-meta").textContent = "已提交，等待探测回报…";
  $("#preflight-legs").innerHTML = "";
  $("#preflight-events").innerHTML = "";
  $("#preflight-created").hidden = true;
  $("#preflight-verdict").textContent = PREFLIGHT_VERDICT_LABEL.checking;
  $("#preflight-verdict").className = "preflight-verdict checking";
  pollPreflight();
  state.activePoll = setInterval(pollPreflight, 250);
}

function formBody(form) {
  const fd = new FormData(form);
  return {
    filename: fd.get("filename") || "reconciliation.csv",
    lines: Number(fd.get("lines") || 400),
    order: fd.get("order"),
    main_delay: Number(fd.get("main_delay") || 0),
    upload_delay: Number(fd.get("upload_delay") || 0),
    main_exit_code: Number(fd.get("main_exit_code") || 0),
    upload_fail_once: fd.get("upload_fail_once") === "on",
  };
}

async function submitPreflight(form) {
  const pf = await api("POST", "/api/preflights", formBody(form));
  toast("已提交验卷；10 秒内两段都通过才创建 Job", "info");
  startPreflight(pf.probe_id);
}

async function submitDirect(form) {
  await api("POST", "/api/runs", formBody(form));
  toast("Job 已启动（未验卷）", "ok");
  await refresh();
}

$("#create-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const form = ev.currentTarget;
  const btn = $("#preflight-submit");
  btn.disabled = true;
  try {
    await submitPreflight(form);
  } catch (err) {
    toast(err.message || String(err), "error");
  } finally {
    btn.disabled = false;
  }
});

$("#direct-submit").addEventListener("click", async () => {
  const form = $("#create-form");
  const btn = $("#direct-submit");
  btn.disabled = true;
  try {
    await submitDirect(form);
  } catch (err) {
    toast(err.message || String(err), "error");
  } finally {
    btn.disabled = false;
  }
});

$("#refresh").addEventListener("click", refresh);

refresh();
setInterval(refresh, POLL_MS);
