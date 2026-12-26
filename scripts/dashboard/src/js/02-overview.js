/* 02-overview.js — Three-track parallel control center + dedicated Engine / Client / Site homepages */

(function () {
  const TRACK_ORDER = ["engine", "client", "site"];
  const VALID_SUBS = ["all", "engine", "client", "site"];

  function statusTone(status) {
    const s = String(status || "");
    if (s === "已完成" || s === "已关联" || s === "已接通") return "ok";
    if (s === "进行中" || s === "筹备中") return "info";
    if (s === "受阻" || s === "失败") return "bad";
    if (s === "待验证" || s === "待补录" || s === "已暂停" || s === "已回滚" || s === "待推进" || s === "待真实实测") return "warn";
    return "neutral";
  }

  function priorityTone(prio) {
    const p = String(prio || "").toUpperCase();
    if (p.includes("P0") || p.includes("高") || p.includes("URGENT")) return "bad";
    if (p.includes("P1") || p.includes("中")) return "warn";
    return "info";
  }

  function getTrack(key) {
    const live = (state.live.tracks && state.live.tracks[key]) || null;
    const base = (APP.tracks && APP.tracks.items && APP.tracks.items[key]) || {};
    if (!live) return { ...base, id: key, metrics: base.metrics || {} };
    return { ...base, ...live, id: key, metrics: { ...(base.metrics || {}), ...(live.metrics || {}) } };
  }

  function calcMilestonePct(track) {
    const list = Array.isArray(track.milestones) ? track.milestones : [];
    if (!list.length) return 0;
    const sum = list.reduce((a, m) => a + Math.max(0, Math.min(100, Number(m.progress) || 0)), 0);
    return Math.round(sum / list.length);
  }

  function trackTabBadge(t) {
    if (!t.online && t.online !== undefined) return { text: "离线", cls: "warn" };
    const parts = [];
    let warn = false;
    if (t.ahead > 0) { parts.push(`+${t.ahead}未推`); warn = true; }
    if (t.dirty > 0) { parts.push(`${t.dirty}改`); warn = true; }
    if (!parts.length) return { text: t.head ? t.head.slice(0, 7) : "clean", cls: "ok" };
    return { text: parts.join("·"), cls: warn ? "warn" : "ok" };
  }

  function classifyIterationTrack(ev) {
    const blob = `${ev.area || ""} ${ev.title || ""} ${ev.ref || ""}`.toLowerCase();
    if (/axon-soma-site|axonsoma\.com|官网|leaderboard\.v1|releases\.json|i18n\.js|og-card|nginx-soma/.test(blob)) return "site";
    if (/axon-soma|soma-core|soma-tui|soma-desktop|soma harness|eval_suite|harnesstax|head_to_head/.test(blob)) return "client";
    return "engine";
  }

  function computeAbilitySummary() {
    const ab = APP.abilities || {};
    const rubric = Array.isArray(ab.rubric) ? ab.rubric : [];
    const scoreMap = new Map(rubric.map(r => [r.name, Number(r.score) || 0]));
    const initial = rubric.reduce((acc, r) => acc + (Number(r.score) || 0), 0) || 101;
    const superseded = new Set((ab.supersededReviews || []).map(x => typeof x === "string" ? x : x?.runId).filter(Boolean));
    for (const rev of (ab.embeddedReviews || [])) {
      if (!rev || (rev.runId && superseded.has(rev.runId))) continue;
      for (const [k, v] of Object.entries(rev.changes || {})) {
        if (scoreMap.has(k) && v && v.score !== undefined && v.score !== null) scoreMap.set(k, Number(v.score) || 0);
      }
    }
    const current = scoreMap.size ? [...scoreMap.values()].reduce((a, b) => a + b, 0) : 136;
    const count = scoreMap.size || 17;
    return { current, max: count * 10, initial, delta: current - initial, count };
  }

  function renderScoreRing(score, grade, label = "总分") {
    const clamped = Math.max(0, Math.min(100, Number(score) || 0));
    const r = 46;
    const c = 2 * Math.PI * r;
    const offset = c * (1 - clamped / 100);
    return `
      <div class="score-ring" aria-label="${esc(label)} ${esc(clamped)}，等级 ${esc(grade)}">
        <svg viewBox="0 0 112 112" width="112" height="112" role="img">
          <circle class="ring-track" cx="56" cy="56" r="${r}" fill="none" stroke-width="9"></circle>
          <circle class="ring-fill" cx="56" cy="56" r="${r}" fill="none" stroke-width="9"
            stroke-dasharray="${c.toFixed(2)}" stroke-dashoffset="${offset.toFixed(2)}" transform="rotate(-90 56 56)"></circle>
        </svg>
        <div class="score-ring-center">
          <div class="score-ring-num">${esc(clamped)}</div>
          <div class="score-ring-grade">${esc(grade)}</div>
        </div>
      </div>
    `;
  }

  function renderTrackHubBar(activeSub) {
    const svc = state.live.services || {};
    const eng = getTrack("engine"), cli = getTrack("client"), sit = getTrack("site");
    const tabs = [
      { id: "all", cls: "", label: "三线并行总控", dot: "", badge: { text: "3 线", cls: "" } },
      { id: "engine", cls: "t-engine", label: "① 引擎线 · axon-rs", dot: "engine", badge: trackTabBadge(eng) },
      { id: "client", cls: "t-client", label: "② 客户端线 · axon-soma", dot: "client", badge: trackTabBadge(cli) },
      { id: "site", cls: "t-site", label: "③ 官网线 · axonsoma.com", dot: "site", badge: trackTabBadge(sit) }
    ];
    const hasSvc = typeof svc.pool4771 === "boolean" || typeof svc.soma4780 === "boolean";
    const syncTime = state.lastSyncAt ? new Date(state.lastSyncAt).toLocaleTimeString("zh-CN", { hour12: false }) : "";

    return `
      <div class="track-hub-bar">
        <div class="track-tablist" role="tablist" aria-label="三线并行主页切换">
          ${tabs.map(tb => {
            const sel = tb.id === activeSub;
            return `<button type="button" role="tab" class="track-tab ${tb.cls}" data-track-tab="${tb.id}" aria-selected="${sel}" tabindex="${sel ? "0" : "-1"}">` +
              `${tb.dot ? `<span class="track-dot ${tb.dot}" aria-hidden="true"></span>` : ""}` +
              `<span>${esc(tb.label)}</span>` +
              `<span class="track-tab-meta ${tb.badge.cls}">${esc(tb.badge.text)}</span>` +
            `</button>`;
          }).join("")}
        </div>
        <div class="track-hub-status">
          ${hasSvc ? `<span class="svc-pill ${svc.pool4771 ? "up" : ""}" title="axon-rs 算力池回环服务"><span class="sdot"></span>:4771 ${svc.pool4771 ? "UP" : "OFF"}</span>` : ""}
          ${hasSvc ? `<span class="svc-pill ${svc.soma4780 ? "up" : ""}" title="soma-core 会话桥服务"><span class="sdot"></span>:4780 ${svc.soma4780 ? "UP" : "OFF"}</span>` : ""}
          <span class="muted mono">${state.syncMode === "live" ? `同步 ${esc(syncTime)}` : "快照模式"}</span>
        </div>
      </div>
    `;
  }

  function renderGitCommit(entry, trackKey) {
    let sha = "", when = 0, msg = "";
    if (Array.isArray(entry)) { sha = entry[0] || ""; when = entry[1] || 0; msg = entry[2] || ""; }
    else if (typeof entry === "string") {
      const m = entry.match(/^([0-9a-f]{6,12})\s+(.*)$/i);
      if (m) { sha = m[1]; msg = m[2]; } else msg = entry;
    } else if (entry && typeof entry === "object") {
      sha = entry.hash || entry.sha || ""; when = entry.date || entry.time || entry.timestamp || 0; msg = entry.subject || entry.message || "";
    }
    const badge = trackKey ? `<span class="track-badge ${trackKey}">${trackKey === "engine" ? "引擎" : trackKey === "client" ? "客户" : "官网"}</span>` : "";
    return `<li>${badge}${sha ? `<code class="commit-sha">${esc(String(sha).slice(0, 7))}</code>` : ""}<span class="commit-msg">${esc(msg)}</span>${when ? `<span class="commit-time muted mono">${esc(fmtRelTime(when))}</span>` : ""}</li>`;
  }

  function renderRecentFile(entry) {
    if (Array.isArray(entry)) return `<li><code class="file-path">${esc(entry[0] || "")}</code>${entry[1] ? `<span class="file-meta muted mono">${esc(fmtRelTime(entry[1]))}</span>` : ""}</li>`;
    if (typeof entry === "string") return `<li><code class="file-path">${esc(entry)}</code></li>`;
    const meta = entry.lines != null ? `${fmtNum(entry.lines)} 行` : entry.modified ? fmtRelTime(entry.modified) : "";
    return `<li><code class="file-path">${esc(entry.path || entry.file || entry.name || "")}</code>${meta ? `<span class="file-meta muted mono">${esc(meta)}</span>` : ""}</li>`;
  }

  function renderDirtyList(dirtyFiles, totalDirty, limit = 5) {
    const arr = Array.isArray(dirtyFiles) ? dirtyFiles.slice(0, limit) : [];
    if (!arr.length) return totalDirty === 0 ? `<p class="small up">工作区干净，无未提交改动。</p>` : `<p class="small muted">暂无实时工作区状态（启动 Axon-Live.cmd 可实时查看）。</p>`;
    return `<ul class="compact-list">${arr.map(d => `<li><span class="dirty-xy">${esc(d[0] || "?")}</span><code class="file-path">${esc(d[1] || "")}</code></li>`).join("")}</ul>` +
      (totalDirty > arr.length ? `<p class="small muted mt-12">其余 ${esc(totalDirty - arr.length)} 项改动已省略…</p>` : "");
  }

  function renderGitStrip(t) {
    const upTag = t.hasUpstream
      ? (t.ahead ? `<span class="badge warn">+${esc(t.ahead)} 未推</span>` : `<span class="badge done">已同步</span>`)
      : `<span class="badge warn">未绑远端</span>`;
    const dirtyTag = t.dirty == null
      ? `<span class="badge">改动 —</span>`
      : t.dirty === 0
        ? `<span class="badge done">工作区净</span>`
        : `<span class="badge warn">${esc(t.dirty)} 项未提交</span>`;
    return `<div class="track-git-strip"><span>${esc(t.repoName || t.path || t.id)}</span><span>·</span><span>${esc(t.branch || "main")}@${esc((t.head || "—").slice(0, 7))}</span>${upTag}${dirtyTag}</div>`;
  }

  function renderMilestonesCard(t, title = "里程碑实时进度") {
    const list = Array.isArray(t.milestones) ? t.milestones : [];
    const avg = calcMilestonePct(t);
    const fillCls = t.id === "client" ? "client" : t.id === "site" ? "site" : "";
    return `
      <section class="card">
        <div class="card-head">
          <div>
            <h2>${esc(title)}</h2>
            <p class="muted">整体加权完成度 ${esc(avg)}% · ${esc(t.focus || "")}</p>
          </div>
          <span class="badge ${avg >= 80 ? "done" : "doing"} num">${esc(avg)}%</span>
        </div>
        <div class="prog-wrap mb-16">
          <div class="prog-bar"><div class="prog-fill ${fillCls}" style="width:${avg}%"></div></div>
        </div>
        <div class="ms-list">
          ${list.map(m => `
            <div class="ms-item">
              <div class="ms-head">
                <div class="row wrap" style="gap:6px"><span class="pill ${statusTone(m.status)}">${esc(m.status || "—")}</span><strong style="font-size:13.2px">${esc(m.title)}</strong></div>
                <span class="small mono muted">${esc(m.progress ?? 0)}%</span>
              </div>
              <div class="prog-bar" style="height:5px"><div class="prog-fill ${fillCls}" style="width:${Math.max(0, Math.min(100, Number(m.progress) || 0))}%"></div></div>
              ${m.detail ? `<p class="small muted">${fmtCode(m.detail)}</p>` : ""}
            </div>
          `).join("")}
        </div>
      </section>
    `;
  }

  function renderActionsCard(actions, title = "当前优先行动项", sub = "可直接复制命令执行") {
    const list = Array.isArray(actions) ? actions : [];
    return `
      <section class="card">
        <div class="card-head">
          <div><h2>${esc(title)}</h2><p class="muted">${esc(sub)}</p></div>
        </div>
        <div class="roadmap-list">
          ${list.length ? list.map(a => {
            const prio = a.prio || a.priority || "P1";
            return `<div class="roadmap-item">
              <div class="roadmap-head"><span class="pill ${priorityTone(prio)}">${esc(prio)}</span><strong>${esc(a.title || a.detail || "")}</strong></div>
              ${a.title && a.detail ? `<p class="small muted" style="margin-bottom:6px">${fmtCode(a.detail)}</p>` : ""}
              ${a.cmd ? `<div class="cmd-box"><code>${esc(a.cmd)}</code><button type="button" class="btn xs" data-copy="${esc(a.cmd)}">复制</button></div>` : ""}
            </div>`;
          }).join("") : `<p class="muted">当前无待处理行动项。</p>`}
        </div>
      </section>
    `;
  }

  function renderTrackRepoCard(t, heading) {
    const commits = Array.isArray(t.git) ? t.git.slice(0, 7) : [];
    const files = Array.isArray(t.files) ? t.files.slice(0, 6) : [];
    return `
      <section class="card repo-card">
        <div class="card-head">
          <div>
            <h2>${esc(heading || `${t.repoName} 实时动态`)}</h2>
            <p class="muted">${state.syncMode === "live" ? "15s 自动同步中" : "构建快照数据"} · 最近提交 ${esc(fmtRelTime(t.latestCommitTime))}</p>
          </div>
          <button type="button" class="btn xs ghost" data-action="refresh">刷新</button>
        </div>
        ${renderGitStrip(t)}
        <div class="repo-subblock">
          <h3>工作区未提交改动 (${t.dirty == null ? "—" : esc(t.dirty)})</h3>
          ${renderDirtyList(t.dirtyFiles, t.dirty || 0, 6)}
        </div>
        <div class="repo-subblock">
          <h3>最近提交 (${commits.length})</h3>
          ${commits.length ? `<ul class="compact-list commits-list">${commits.map(c => renderGitCommit(c, "")).join("")}</ul>` : `<p class="muted">暂无提交记录。</p>`}
        </div>
        <div class="repo-subblock">
          <h3>近期活跃文件</h3>
          ${files.length ? `<ul class="compact-list files-list">${files.map(renderRecentFile).join("")}</ul>` : `<p class="muted">连接本地目录或启动 Axon-Live.cmd 后显示。</p>`}
        </div>
      </section>
    `;
  }

  function renderRecentIterations(uniqueIters, title = "近期迭代动态", sub = "") {
    const recent = uniqueIters.slice(0, 6);
    return `
      <section class="card">
        <div class="card-head">
          <div><h2>${esc(title)}</h2><p class="muted">${esc(sub || `按迭代 ID 去重取最新状态，共 ${uniqueIters.length} 项`)}</p></div>
          <button type="button" class="btn sm ghost" data-go-sub="journal:iterations">全部流水 →</button>
        </div>
        <div class="iter-list">
          ${recent.length ? recent.map(ev => `
            <button type="button" class="iter-row" data-go-sub="journal:iterations">
              <div class="iter-row-top"><span class="pill ${statusTone(ev.status)}">${esc(ev.status || "未知")}</span><span class="iter-row-title">${esc(ev.title || ev.id)}</span></div>
              <div class="iter-row-meta muted"><span>${esc(ev.actor || "未知")} · ${esc(ev.area || "Axon")}</span><span class="mono">${esc(fmtStamp(ev.time))}</span></div>
            </button>
          `).join("") : `<p class="muted">该研发线暂无匹配迭代记录。</p>`}
        </div>
      </section>
    `;
  }

  function renderPurposeCard() {
    return `
      <section class="card purpose-card">
        <div class="card-head"><div><h2>开发初衷</h2><p class="muted">产品取舍与成本原则</p></div></div>
        <blockquote class="purpose-quote">少花套餐费，也能享受顶尖模型的开发效果。</blockquote>
        <div class="priority-chain" aria-label="优先级顺序"><span>安全</span><span class="sep">›</span><span>质量</span><span class="sep">›</span><span>成本</span><span class="sep">›</span><span>速度</span></div>
        <div class="purpose-actions">
          <button type="button" class="btn sm" data-go-sub="journal:ideas">读原话演进</button>
          <button type="button" class="btn sm ghost" data-go-sub="journal:calc">省钱试算器</button>
        </div>
      </section>
    `;
  }

  function renderRetrospective() {
    const retro = APP.health && APP.health.retrospective;
    if (!retro || typeof retro !== "object") return "";
    const wins = Array.isArray(retro.wins) ? retro.wins : [];
    const gaps = Array.isArray(retro.gaps) ? retro.gaps : [];
    const benches = Array.isArray(retro.benchmarks) ? retro.benchmarks : [];
    if (!wins.length && !gaps.length && !benches.length) return "";
    return `
      <section class="card mb-16" aria-label="阶段复盘诊断">
        <div class="card-head">
          <div><h2>阶段复盘诊断：核心突破 vs 待解短板</h2><p class="muted">复盘快照：${esc(retro.updatedAt || "")} · 严守实测回执与反例护栏，零虚高评分</p></div>
          <button type="button" class="btn sm ghost" data-go-sub="quality:abilities">17 维逐项依据 →</button>
        </div>
        <div class="grid-2">
          <div class="stack">
            <div class="row between"><h3 style="font-size:14px;color:var(--teal)">已验证突破 (${wins.length})</h3><span class="badge done">实测落盘</span></div>
            ${wins.map(w => `<div class="list-item" style="flex-direction:column;gap:4px"><div class="row wrap" style="gap:6px">${w.tag ? `<span class="badge done">${esc(w.tag)}</span>` : ""}<strong style="font-size:13.2px">${esc(w.title || "")}</strong></div>${w.detail ? `<p class="small" style="color:var(--ink-2)">${fmtCode(w.detail)}</p>` : ""}</div>`).join("")}
          </div>
          <div class="stack">
            <div class="row between"><h3 style="font-size:14px;color:var(--amber)">真实短板与待收敛项 (${gaps.length})</h3><span class="badge warn">诚实边界</span></div>
            ${gaps.map(g => `<div class="list-item" style="flex-direction:column;gap:4px;background:var(--surface)"><div class="row wrap" style="gap:6px"><span class="pill tone-${priorityTone(g.prio)}">${esc(g.prio || "P1")}</span><strong style="font-size:13.2px">${esc(g.title || "")}</strong></div>${g.detail ? `<p class="small" style="color:var(--ink-2)">${fmtCode(g.detail)}</p>` : ""}</div>`).join("")}
          </div>
        </div>
        ${benches.length ? `<div class="mt-16">
          <div class="row between wrap" style="margin-bottom:8px"><h3 style="font-size:14px">核心基准与真实账单复盘对照</h3><span class="small muted">严格区分个人免费积分池、商业付费 API 与未核账估算</span></div>
          <div class="table-wrap" tabindex="0"><table class="tbl"><thead><tr><th>基准批次</th><th>合格交付</th><th>核心实测指标</th><th>诚实口径与边界</th></tr></thead>
            <tbody>${benches.map(b => `<tr><th scope="row" style="font-weight:650">${esc(b.name || "")}</th><td><span class="badge tone-${esc(b.tone || "info")}">${esc(b.delivery || "—")}</span></td><td class="num" style="font-size:12.6px">${fmtCode(b.result || "")}</td><td class="small muted">${fmtCode(b.note || "")}</td></tr>`).join("")}</tbody>
          </table></div></div>` : ""}
      </section>
    `;
  }

  /* --- View 0: Three-Track Overview Hub --- */
  function buildTrackKpis(t, ability) {
    const m = t.metrics || {};
    if (t.id === "engine") {
      return [
        ["健康总评", `${m.score ?? 91.5} / ${m.grade || "A"}`],
        ["17 维能力", `${ability.current} / ${ability.max}`],
        ["规模", `${m.crates ?? 12} Crates · ${fmtNum(m.prodLines ?? 0)} 行`],
        ["棘轮 / 长函", `prod=${m.prodLineCeilings ?? 0} · fn=${m.longFnBudgets ?? 18}`]
      ];
    }
    if (t.id === "client") {
      return [
        ["Harness 评分", `${m.score ?? 84.2} / ${m.grade || "A-"}`],
        ["14 维评测", `${m.dimTotal ?? 108} / ${m.dimMax ?? 140}`],
        ["规模 / 测试", `${m.crates ?? 13} Crates · ${m.tests ?? 599} 测`],
        ["安全 / 协议", `${m.unsafeCount ?? 0} unsafe · v${m.version || "0.1.0"}`]
      ];
    }
    const lb = m.leaderboard || {};
    const rel = m.releases || {};
    const plats = Array.isArray(rel.platforms) ? rel.platforms : [];
    const avail = plats.filter(p => p[2]).length;
    return [
      ["榜单等级", lb.isRealVerified ? "REAL_VERIFIED" : (lb.tier || "OFFLINE_MOCK")],
      ["轨迹 / 单测", `${lb.trajectories ?? 30} 轨迹 · ${m.pyTests ?? 20} 测`],
      ["分发状态", `${rel.status || "source_only"} (${avail}/${plats.length || 4})`],
      ["静态文件", `${m.publicFiles ?? 0} 文件 · v${m.version || "0.2.0"}`]
    ];
  }

  function renderAllHub(uniqueIters, ability) {
    const tracks = TRACK_ORDER.map(getTrack);
    const totalAhead = tracks.reduce((a, t) => a + (Number(t.ahead) || 0), 0);
    const totalDirty = tracks.reduce((a, t) => a + (Number(t.dirty) || 0), 0);
    const noRemote = tracks.filter(t => t.online && !t.hasUpstream).map(t => t.shortName);
    const alerts = [];
    if (totalAhead > 0) alerts.push(`${totalAhead} 个提交未推送`);
    if (totalDirty > 0) alerts.push(`${totalDirty} 项工作区未提交`);
    if (noRemote.length) alerts.push(`${noRemote.join("、")} 未绑定远端`);

    const alertBar = `
      <div class="track-alert-bar ${state.syncMode === "live" ? "live" : "snapshot"}">
        <div class="row wrap" style="gap:8px">
          <span class="badge ${state.syncMode === "live" ? "done" : "doing"}">${state.syncMode === "live" ? "三仓实时监控中" : "静态快照（可连实时）"}</span>
          <span>${alerts.length ? `当前待同步：<strong>${esc(alerts.join(" · "))}</strong>` : "三仓状态清晰可控，无未处理告警。"}</span>
        </div>
        <div class="row wrap" style="gap:8px">
          ${state.syncMode !== "live" ? `<button type="button" class="btn xs ghost" data-action="connect">连接本地父目录</button><button type="button" class="btn xs primary" data-copy="c:\\Users\\Administrator\\Desktop\\AXON\\Axon-rs\\Axon-Live.cmd">复制实时启动命令</button>` : `<button type="button" class="btn xs ghost" data-action="refresh">立即刷新三仓</button>`}
          <button type="button" class="btn xs ghost" data-action="handoff">复制三线交接</button>
        </div>
      </div>
    `;

    const cards = tracks.map(t => {
      const pct = calcMilestonePct(t);
      const kpis = buildTrackKpis(t, ability);
      const fillCls = t.id === "client" ? "client" : t.id === "site" ? "site" : "";
      const nextAct = (t.actions && t.actions[0]) || null;
      const commits = (t.git || []).slice(0, 3);
      return `
        <article class="track-card t-${t.id}">
          <div class="track-card-head">
            <div>
              <div class="track-card-title">${esc(t.name)}</div>
              <div class="track-card-sub">${esc(t.subtitle)}</div>
            </div>
            <span class="track-badge ${t.id}">${esc(t.license || "")}</span>
          </div>
          ${renderGitStrip(t)}
          <div class="prog-wrap">
            <div class="row between small"><span class="muted">当前阶段进度</span><strong class="num">${esc(pct)}%</strong></div>
            <div class="prog-bar"><div class="prog-fill ${fillCls}" style="width:${pct}%"></div></div>
          </div>
          <div class="track-kpis">
            ${kpis.map(([k, v]) => `<div class="track-kpi"><span>${esc(k)}</span><strong title="${esc(v)}">${esc(v)}</strong></div>`).join("")}
          </div>
          ${nextAct ? `<div class="list-item" style="padding:8px 10px;flex-direction:column;gap:3px"><div class="row" style="gap:6px"><span class="pill ${priorityTone(nextAct.prio)}">${esc(nextAct.prio)}</span><strong class="small">${esc(nextAct.title)}</strong></div></div>` : ""}
          <div>
            <div class="row between small muted" style="margin-bottom:4px"><span>最新提交</span><span>${esc(fmtRelTime(t.latestCommitTime))}</span></div>
            <ul class="track-mini-list">${commits.length ? commits.map(c => renderGitCommit(c, "")).join("") : `<li class="muted">暂无提交</li>`}</ul>
          </div>
          ${t.dirty > 0 ? `<div><div class="small muted" style="margin-bottom:4px">未提交预览 (${esc(t.dirty)})</div>${renderDirtyList(t.dirtyFiles, t.dirty, 3)}</div>` : ""}
          <div class="track-card-foot">
            <button type="button" class="btn sm primary" data-go-sub="overview:${t.id}">进入${esc(t.shortName)}主页 →</button>
            <div class="row" style="gap:6px">
              ${(t.deepLinks || []).slice(0, 1).map(dl => `<button type="button" class="btn xs ghost" data-go-sub="${esc(dl.goSub)}">${esc(dl.label)}</button>`).join("")}
            </div>
          </div>
        </article>
      `;
    }).join("");

    // Merged cross-track git timeline
    const mergedCommits = [];
    for (const t of tracks) {
      for (const c of (t.git || []).slice(0, 6)) {
        mergedCommits.push({ track: t.id, entry: c, ts: Array.isArray(c) ? (Number(c[1]) || 0) : 0 });
      }
    }
    mergedCommits.sort((a, b) => b.ts - a.ts);

    const crossLinks = Array.isArray(APP.tracks && APP.tracks.crossLinks) ? APP.tracks.crossLinks : [];

    return `
      ${alertBar}
      <section class="track-grid" aria-label="三条并行研发线概览">${cards}</section>
      <div class="grid-main">
        <div class="stack-col">
          <section class="card">
            <div class="card-head">
              <div><h2>三线合并实时提交时间线</h2><p class="muted">按时间倒序汇总三仓最近 12 次提交，一眼掌控推进节奏</p></div>
              <button type="button" class="btn xs ghost" data-action="refresh">刷新</button>
            </div>
            <ul class="compact-list commits-list">
              ${mergedCommits.slice(0, 12).map(x => renderGitCommit(x.entry, x.track)).join("")}
            </ul>
          </section>
          ${renderRecentIterations(uniqueIters, "近期跨线迭代流水")}
        </div>
        <div class="stack-col">
          <section class="card">
            <div class="card-head"><div><h2>跨线依赖与联动门禁</h2><p class="muted">三线协作边界与发布顺序</p></div></div>
            <div class="stack">
              ${crossLinks.map(lk => `<div class="list-item" style="flex-direction:column;gap:4px">
                <div class="row between wrap" style="gap:6px"><strong style="font-size:13.2px">${esc(lk.label)}</strong><span class="badge ${esc(lk.tone || "info")}">${esc(lk.status)}</span></div>
                <p class="small muted">${fmtCode(lk.detail || "")}</p>
              </div>`).join("")}
            </div>
          </section>
          ${renderPurposeCard()}
        </div>
      </div>
    `;
  }

  /* --- View 1: Engine Homepage --- */
  function renderEnginePage(uniqueIters, ability) {
    const t = getTrack("engine");
    const m = t.metrics || {};
    const health = APP.health || {};
    const arch = APP.architecture || {};
    const totals = arch.totals || {};
    const head = t.head || APP.meta?.commit || "HEAD";
    const engineIters = uniqueIters.filter(ev => classifyIterationTrack(ev) === "engine");

    return `
      <section class="hero card mb-16">
        <div class="hero-left">
          <div class="badge-row">
            <span class="badge mono">${esc(t.branch || "main")} @ ${esc(head)}</span>
            ${t.ahead ? `<span class="badge warn">+${esc(t.ahead)} 未推送</span>` : `<span class="badge ok">已同步远端</span>`}
            <span class="badge">${esc(arch.edition || "Rust 2024")}</span>
            <span class="badge ${(health.violations ?? 0) === 0 ? "ok" : "warn"}">${esc(health.violations ?? 0)} 违规健康棘轮</span>
          </div>
          <h1 class="hero-title">${esc(health.headline || "Axon Rust 引擎线")}</h1>
          <p class="hero-summary muted">${fmtCode(health.verdict || t.goal || "")}</p>
          <div class="hero-actions">
            <button type="button" class="btn primary" data-go-sub="architecture:layers">查看架构全景</button>
            <button type="button" class="btn" data-go-sub="quality:overview">健康评估详情</button>
            <button type="button" class="btn ghost" data-go-sub="overview:all">← 返回三线总控</button>
          </div>
        </div>
        <div class="hero-right">
          ${renderScoreRing(health.overallScore ?? 91.5, health.grade || "A")}
          <div class="hero-stats">
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.crates ?? 12)} Crates</span><span class="hero-stat-lbl muted">纯引擎底座</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(fmtNum(m.prodLines ?? totals.prodLines ?? 0))} 行</span><span class="hero-stat-lbl muted">Rust 生产源码</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(fmtNum(m.rustTests ?? totals.rustTests ?? 0))} 测</span><span class="hero-stat-lbl muted">Rust 单元测试</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(ability.current)}/${esc(ability.max)}</span><span class="hero-stat-lbl muted">${esc(ability.count)} 维能力总分</span></div>
          </div>
        </div>
      </section>
      <section class="grid-4 kpi-strip">
        <button type="button" class="card kpi-card" data-go-sub="quality:overview"><div class="kpi-label">健康总评</div><div class="kpi-value">${esc(health.overallScore ?? 91.5)} <span class="kpi-unit">/ ${esc(health.grade || "A")}</span></div><div class="kpi-sub muted">prod=${esc(m.prodLineCeilings ?? 0)} · fn=${esc(m.longFnBudgets ?? 18)}</div></button>
        <button type="button" class="card kpi-card" data-go-sub="quality:abilities"><div class="kpi-label">17 维能力</div><div class="kpi-value">${esc(ability.current)} <span class="kpi-unit">/ ${esc(ability.max)}</span></div><div class="kpi-sub muted">较初版 ${esc(ability.initial)} (+${esc(ability.delta)})</div></button>
        <button type="button" class="card kpi-card" data-go-sub="architecture:layers"><div class="kpi-label">接口规模</div><div class="kpi-value">${esc(totals.cliCount ?? 20)} / ${esc(totals.mcpCount ?? 10)} <span class="kpi-unit">CLI/MCP</span></div><div class="kpi-sub muted">${esc(totals.httpCount ?? 17)} HTTP · :4771 回环</div></button>
        <button type="button" class="card kpi-card" data-go-sub="journal:iterations"><div class="kpi-label">引擎线迭代</div><div class="kpi-value">${esc(engineIters.length)} <span class="kpi-unit">次迭代</span></div><div class="kpi-sub muted">${esc(t.dirty ?? 0)} 项改动 · v${esc(m.version || "0.2.0")}</div></button>
      </section>
      ${renderMilestonesCard(t, "引擎线里程碑实时进度")}
      <div class="mt-16">${renderRetrospective()}</div>
      <div class="grid-main">
        <div class="stack-col">
          ${renderActionsCard(t.actions || health.actions, "引擎线优先收敛路线")}
          ${renderRecentIterations(engineIters, "引擎线近期迭代流水")}
        </div>
        <div class="stack-col">
          ${renderTrackRepoCard(t, "axon-rs 实时仓库动态")}
          ${renderPurposeCard()}
        </div>
      </div>
    `;
  }

  /* --- View 2: Client Homepage --- */
  function renderClientPage(uniqueIters) {
    const t = getTrack("client");
    const m = t.metrics || {};
    const somaMeta = (APP.somaHarness && APP.somaHarness.meta) || {};
    const clientIters = uniqueIters.filter(ev => classifyIterationTrack(ev) === "client");
    const svc = state.live.services || {};

    return `
      <section class="hero hero-client card mb-16">
        <div class="hero-left">
          <div class="badge-row">
            <span class="badge mono">${esc(t.branch || "main")} @ ${esc(t.head || "—")}</span>
            ${t.ahead ? `<span class="badge warn">+${esc(t.ahead)} 未推送远端</span>` : `<span class="badge ok">已同步</span>`}
            <span class="badge">${esc(t.license || "MITNC-1.1")}</span>
            <span class="badge ok">OS 沙箱 9/10 · ${esc(m.unsafeCount ?? 0)} unsafe</span>
          </div>
          <h1 class="hero-title">${esc(t.name)} · v${esc(m.version || "0.1.0")}</h1>
          <p class="hero-summary muted">${fmtCode(somaMeta.headline || t.focus || t.goal || "")}</p>
          <div class="hero-actions">
            <button type="button" class="btn primary" data-go-sub="soma:peers">Soma 14 维评测</button>
            <button type="button" class="btn" data-go-sub="soma:overview">Harness 概览</button>
            <button type="button" class="btn ghost" data-go-sub="overview:all">← 返回三线总控</button>
          </div>
        </div>
        <div class="hero-right">
          ${renderScoreRing(m.score ?? 84.2, m.grade || "A-")}
          <div class="hero-stats">
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.crates ?? 13)} Crates</span><span class="hero-stat-lbl muted">纯 Rust 同核双端</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(fmtNum(m.prodLines ?? 0))} 行</span><span class="hero-stat-lbl muted">${esc(m.rsFiles ?? 0)} .rs · ${esc(m.uiFiles ?? 0)} UI</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.tests ?? 599)} 测</span><span class="hero-stat-lbl muted">#[test] 属性计数</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.dimTotal ?? 108)}/${esc(m.dimMax ?? 140)}</span><span class="hero-stat-lbl muted">14 维 Harness 总分</span></div>
          </div>
        </div>
      </section>
      <section class="grid-4 kpi-strip">
        <button type="button" class="card kpi-card" data-go-sub="soma:peers"><div class="kpi-label">Harness 14 维</div><div class="kpi-value">${esc(m.dimTotal ?? 108)} <span class="kpi-unit">/ ${esc(m.dimMax ?? 140)}</span></div><div class="kpi-sub muted">6 领先 · 4 同分 · 4 落后</div></button>
        <div class="card kpi-card"><div class="kpi-label">安全纯净度</div><div class="kpi-value">${esc(m.unsafeCount ?? 0)} <span class="kpi-unit">unsafe</span></div><div class="kpi-sub muted">LPAC+Job 零降级 · 三平台 CI 绿</div></div>
        <div class="card kpi-card"><div class="kpi-label">Git 同步状态</div><div class="kpi-value">${t.ahead ? `+${esc(t.ahead)}` : "0"} <span class="kpi-unit">未推</span></div><div class="kpi-sub muted">${esc(t.dirty ?? 0)} 项未提交改动</div></div>
        <div class="card kpi-card"><div class="kpi-label">双端会话桥</div><div class="kpi-value">:4780 <span class="kpi-unit">${svc.soma4780 ? "UP" : "OFF"}</span></div><div class="kpi-sub muted">:4771 算力池 ${svc.pool4771 ? "已在线" : "未探测/离线"}</div></div>
      </section>
      ${renderMilestonesCard(t, "客户端线 7 阶段里程碑进度")}
      <div class="grid-main mt-16">
        <div class="stack-col">
          ${renderActionsCard(t.actions, "客户端线 P0/P1 推进项")}
          ${renderRecentIterations(clientIters, "客户端线相关迭代流水", "自动筛选包含 axon-soma / soma-core / tui / desktop 的记录")}
        </div>
        <div class="stack-col">
          ${renderTrackRepoCard(t, "axon-soma 实时仓库动态")}
          <section class="card">
            <div class="card-head"><div><h2>双端与引擎协作边界</h2></div></div>
            <p class="small muted">统一 <code>soma</code> CLI、<code>soma-tui</code> 与 <code>soma-desktop</code> 共享同一 <code>soma-core</code>（:4780），通过 Stage-2 回环协议直连 <code>axon-rs</code>（:4771）获取原生 Windows LPAC+Job 隔离与免费池子代理。</p>
            <div class="row wrap mt-12" style="gap:8px">
              <button type="button" class="btn xs ghost" data-go-sub="overview:engine">查看引擎线主页 →</button>
              <button type="button" class="btn xs ghost" data-go-sub="overview:site">查看官网线主页 →</button>
            </div>
          </section>
        </div>
      </div>
    `;
  }

  /* --- View 3: Site Homepage --- */
  function renderSitePage(uniqueIters) {
    const t = getTrack("site");
    const m = t.metrics || {};
    const lb = m.leaderboard || {};
    const rel = m.releases || {};
    const entries = Array.isArray(lb.entries) ? lb.entries : [];
    const platforms = Array.isArray(rel.platforms) ? rel.platforms : [];
    const availPlats = platforms.filter(p => p[2]).length;
    const pct = calcMilestonePct(t);
    const siteIters = uniqueIters.filter(ev => classifyIterationTrack(ev) === "site");
    const splits = lb.splits || {};

    return `
      <section class="hero hero-site card mb-16">
        <div class="hero-left">
          <div class="badge-row">
            <span class="badge mono">${esc(t.branch || "main")} @ ${esc(t.head || "—")}</span>
            ${t.dirty > 0 ? `<span class="badge warn">${esc(t.dirty)} 项待提交</span>` : `<span class="badge ok">工作区干净</span>`}
            <span class="badge">${esc(t.license || "MITNC-1.1")}</span>
            <span class="badge ${lb.isRealVerified ? "ok" : "warn"}">${esc(lb.tier || "OFFLINE_MOCK_SMOKE")}</span>
          </div>
          <h1 class="hero-title">${esc(t.name)} · ${esc(t.domain || "https://axonsoma.com")}</h1>
          <p class="hero-summary muted">${fmtCode(t.subtitle || "")} · 严格 CSP（0 <code>innerHTML</code> / 0 CDN）· 韩国源站 + Cloudflare Full(strict)。</p>
          <div class="hero-actions">
            <button type="button" class="btn primary" data-copy="python -I -B -X utf8 -m http.server --directory &quot;D:\\DSH program\\axon-soma-site\\public&quot; 8080">复制预览命令</button>
            <button type="button" class="btn" data-copy="python -I -B -X utf8 -m unittest discover -s &quot;D:\\DSH program\\axon-soma-site\\tests&quot; -p &quot;test_*.py&quot; -v">复制测试命令</button>
            <button type="button" class="btn ghost" data-go-sub="overview:all">← 返回三线总控</button>
          </div>
        </div>
        <div class="hero-right">
          ${renderScoreRing(pct, `v${m.version || "0.2.0"}`, "就绪度")}
          <div class="hero-stats">
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.pyTests ?? 20)} 测</span><span class="hero-stat-lbl muted">Python 单测通过</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.publicFiles ?? 0)} 文件</span><span class="hero-stat-lbl muted">public/ 静态产物</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(lb.trajectories ?? 30)} 条</span><span class="hero-stat-lbl muted">H2H 脱敏轨迹</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${availPlats}/${platforms.length || 4}</span><span class="hero-stat-lbl muted">平台二进制就绪</span></div>
          </div>
        </div>
      </section>
      <section class="grid-4 kpi-strip">
        <div class="card kpi-card"><div class="kpi-label">Leaderboard 口径</div><div class="kpi-value" style="font-size:15px">${esc(lb.isRealVerified ? "REAL_VERIFIED" : "OFFLINE_MOCK")}</div><div class="kpi-sub muted">${esc(lb.somaSha ? `soma @ ${lb.somaSha}` : "诚实标示非真实API")}</div></div>
        <div class="card kpi-card"><div class="kpi-label">评测题集 / 轨迹</div><div class="kpi-value">${esc(lb.totalTasks ?? 15)} <span class="kpi-unit">题 · ${esc(lb.trajectories ?? 30)} 轨迹</span></div><div class="kpi-sub muted">dev ${esc(splits.dev ?? 8)} / holdout ${esc(splits.holdout_blind ?? 7)}</div></div>
        <div class="card kpi-card"><div class="kpi-label">分发状态</div><div class="kpi-value" style="font-size:16px">${esc(rel.status || "source_only")}</div><div class="kpi-sub muted">${availPlats}/${platforms.length || 4} 平台 · tag ${esc(rel.latestTag || "无")}</div></div>
        <div class="card kpi-card"><div class="kpi-label">工作区改动</div><div class="kpi-value">${esc(t.dirty ?? "—")} <span class="kpi-unit">项</span></div><div class="kpi-sub muted">${t.hasUpstream ? "已绑远端" : "尚未绑定 remote origin"}</div></div>
      </section>
      ${renderMilestonesCard(t, "官网线里程碑进度")}
      <div class="grid-2 mt-16">
        <section class="card">
          <div class="card-head">
            <div><h2>Leaderboard 实时快照</h2><p class="muted">Commit-Reveal SHA-256: <code>${esc(lb.suiteSha || "—")}</code> · 过拟合告警：${lb.overfitAlert ? "有" : "无"}</p></div>
            <span class="badge ${lb.isRealVerified ? "done" : "warn"}">${lb.isRealVerified ? "真实 API" : "离线烟雾"}</span>
          </div>
          <div class="table-wrap"><table class="tbl"><thead><tr><th>Runner</th><th>通过率</th><th>缓存命中</th><th>P50 耗时</th></tr></thead>
            <tbody>${entries.length ? entries.map(en => `<tr><td><strong>${esc(en.name)}</strong><div class="small muted mono">${esc(en.model)}</div></td><td class="num">${esc(en.passed)}/${esc(en.total)} (${en.passAt1 != null ? Math.round(en.passAt1 * 100) + "%" : "—"})</td><td class="num">${en.cacheHitPct != null ? esc(en.cacheHitPct) + "%" : "—"}</td><td class="num">${en.p50Ms != null ? esc(en.p50Ms) + " ms" : "—"}</td></tr>`).join("") : `<tr><td colspan="4" class="muted">未读取到 leaderboard.v1.json</td></tr>`}</tbody>
          </table></div>
        </section>
        <section class="card">
          <div class="card-head">
            <div><h2>四平台分发矩阵（releases.json）</h2><p class="muted">镜像：${esc(rel.mirror || "Korea Origin + Cloudflare CDN")}</p></div>
            <span class="badge ${availPlats > 0 ? "done" : "warn"}">${esc(rel.status || "source_only")}</span>
          </div>
          <div class="table-wrap"><table class="tbl"><thead><tr><th>平台</th><th>产物名</th><th>状态</th></tr></thead>
            <tbody>${platforms.length ? platforms.map(p => `<tr><td><strong>${esc(p[1])}</strong></td><td><code class="small">${esc(p[3])}</code></td><td><span class="badge ${p[2] ? "done" : "warn"}">${p[2] ? "已就绪" : "源码构建"}</span></td></tr>`).join("") : `<tr><td colspan="3" class="muted">未读取到 releases.json</td></tr>`}</tbody>
          </table></div>
        </section>
      </div>
      <section class="card mt-16">
        <div class="card-head"><div><h2>官网核心目录与模块职责</h2><p class="muted">零构建纯静态架构（Python stdlib 发布与测试）</p></div></div>
        <div class="grid-3">${(t.modules || []).map(mod => `<div class="purpose-card"><h4 class="mono">${esc(mod.path)}</h4><p>${esc(mod.role)}</p></div>`).join("")}</div>
      </section>
      <div class="grid-main mt-16">
        <div class="stack-col">
          ${renderActionsCard(t.actions, "官网线 P0/P1 推进项")}
          ${renderRecentIterations(siteIters, "官网线相关迭代流水", "自动筛选包含 axon-soma-site / 官网 / leaderboard / releases 的记录")}
        </div>
        <div class="stack-col">
          ${renderTrackRepoCard(t, "axon-soma-site 实时仓库动态")}
        </div>
      </div>
    `;
  }

  let _eventsBound = false;
  function bindTrackEvents(container) {
    if (_eventsBound || !container) return;
    _eventsBound = true;
    container.addEventListener("click", ev => {
      const btn = ev.target instanceof Element ? ev.target.closest("[data-track-tab]") : null;
      if (!btn) return;
      ev.preventDefault();
      navigate("overview", btn.dataset.trackTab);
    });
    container.addEventListener("keydown", ev => {
      const btn = ev.target instanceof Element ? ev.target.closest("[data-track-tab]") : null;
      if (!btn) return;
      const list = Array.from(container.querySelectorAll("[data-track-tab]"));
      const idx = list.indexOf(btn);
      if (idx < 0) return;
      let next = -1;
      if (ev.key === "ArrowRight") next = (idx + 1) % list.length;
      else if (ev.key === "ArrowLeft") next = (idx - 1 + list.length) % list.length;
      else if (ev.key === "Home") next = 0;
      else if (ev.key === "End") next = list.length - 1;
      if (next >= 0) {
        ev.preventDefault();
        const target = list[next];
        navigate("overview", target.dataset.trackTab);
        const refreshed = container.querySelector(`[data-track-tab="${target.dataset.trackTab}"]`);
        if (refreshed) {
          refreshed.focus();
          if (refreshed.scrollIntoView) refreshed.scrollIntoView({ block: "nearest", inline: "nearest" });
        }
      }
    });
  }

  function render(requestedSub) {
    const container = $("tab-overview");
    if (!container) return;
    bindTrackEvents(container);

    const activeSub = VALID_SUBS.includes(requestedSub) ? requestedSub : "all";
    state.route.sub = activeSub;

    const ability = computeAbilitySummary();
    const uniqueIters = uniqueLatestIterations(state.iterations);
    let body = "";
    if (activeSub === "engine") body = renderEnginePage(uniqueIters, ability);
    else if (activeSub === "client") body = renderClientPage(uniqueIters);
    else if (activeSub === "site") body = renderSitePage(uniqueIters);
    else body = renderAllHub(uniqueIters, ability);

    container.innerHTML = `${renderTrackHubBar(activeSub)}<div role="tabpanel" aria-label="${esc(activeSub)} 主页">${body}</div>`;
  }

  registerTab("overview", {
    render,
    onLive() {
      if (state.route && state.route.tab === "overview") render(state.route.sub);
    }
  });
})();
