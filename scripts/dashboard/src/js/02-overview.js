/* 02-overview.js — Panoramic Hub + Dedicated Engine / Client / Site Homepages + Site Leaderboard/Releases Data Page */

(function () {
  const TRACK_ORDER = ["engine", "client", "site"];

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

  function calcMilestonePct(track) {
    const list = Array.isArray(track.milestones) ? track.milestones : [];
    if (!list.length) return 0;
    const sum = list.reduce((a, m) => a + Math.max(0, Math.min(100, Number(m.progress) || 0)), 0);
    return Math.round(sum / list.length);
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
    const r = 45;
    const c = 2 * Math.PI * r;
    const offset = c * (1 - clamped / 100);
    return `
      <div class="score-ring" aria-label="${esc(label)} ${esc(clamped)}，等级 ${esc(grade)}">
        <svg viewBox="0 0 110 110" width="110" height="110" role="img">
          <circle class="ring-track" cx="55" cy="55" r="${r}" fill="none" stroke-width="8.5"></circle>
          <circle class="ring-fill" cx="55" cy="55" r="${r}" fill="none" stroke-width="8.5"
            stroke-dasharray="${c.toFixed(2)}" stroke-dashoffset="${offset.toFixed(2)}"></circle>
        </svg>
        <div class="score-ring-center">
          <div class="score-ring-num">${esc(clamped)}</div>
          <div class="score-ring-grade">${esc(grade)}</div>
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
    const labelMap = { engine: "引擎核", client: "客户端", site: "官网" };
    const badge = trackKey ? `<span class="track-badge ${trackKey}">${labelMap[trackKey] || trackKey}</span>` : "";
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

  function renderMilestonesCard(t, title = "里程碑进度") {
    const list = Array.isArray(t.milestones) ? t.milestones : [];
    const avg = calcMilestonePct(t);
    const fillCls = t.id === "client" ? "client" : t.id === "site" ? "site" : "";
    return `
      <section class="card mb-16">
        <div class="card-head">
          <div>
            <h2>${esc(title)}</h2>
            <p>${esc(t.focus || "")}</p>
          </div>
          <span class="badge ${avg >= 80 ? "done" : "doing"} num">加权完成度 ${esc(avg)}%</span>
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
          <div><h2>${esc(title)}</h2><p>${esc(sub)}</p></div>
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
            <h2>${esc(heading || `${t.repoName} 仓库动态`)}</h2>
            <p>${state.syncMode === "live" ? "15s 实时同步中" : "快照数据"} · 最近提交 ${esc(fmtRelTime(t.latestCommitTime))}</p>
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
          ${commits.length ? `<ul class="compact-list">${commits.map(c => renderGitCommit(c, "")).join("")}</ul>` : `<p class="muted">暂无提交记录。</p>`}
        </div>
        <div class="repo-subblock">
          <h3>近期活跃文件</h3>
          ${files.length ? `<ul class="compact-list">${files.map(renderRecentFile).join("")}</ul>` : `<p class="muted">连接本地目录或启动 Axon-Live.cmd 后显示。</p>`}
        </div>
      </section>
    `;
  }

  function renderRecentIterations(uniqueIters, targetRoute, title = "近期迭代流水", sub = "") {
    const recent = uniqueIters.slice(0, 6);
    return `
      <section class="card">
        <div class="card-head">
          <div><h2>${esc(title)}</h2><p>${esc(sub || `按迭代 ID 去重取最新状态，共 ${uniqueIters.length} 项`)}</p></div>
          <button type="button" class="btn sm ghost" data-route="${esc(targetRoute)}">全部流水 →</button>
        </div>
        <div class="iter-list">
          ${recent.length ? recent.map(ev => `
            <button type="button" class="iter-row" data-route="${esc(targetRoute)}">
              <div class="iter-row-top"><span class="pill ${statusTone(ev.status)}">${esc(ev.status || "未知")}</span><span class="iter-row-title">${esc(ev.title || ev.id)}</span></div>
              <div class="iter-row-meta muted"><span>${esc(ev.actor || "未知")} · ${esc(ev.area || "Axon")}</span><span class="mono">${esc(fmtStamp(ev.time))}</span></div>
            </button>
          `).join("") : `<p class="muted">该域暂无匹配迭代记录。</p>`}
        </div>
      </section>
    `;
  }

  function renderPurposeCard() {
    return `
      <section class="card">
        <div class="card-head"><div><h2>产品初心与取舍准则</h2><p>统领三域的工程与成本边界</p></div></div>
        <blockquote class="purpose-quote">少花套餐费，也能享受顶尖模型的开发效果。</blockquote>
        <div class="priority-chain" aria-label="优先级顺序"><span>安全</span><span class="sep">›</span><span>质量</span><span class="sep">›</span><span>成本</span><span class="sep">›</span><span>速度</span></div>
        <div class="purpose-actions">
          <button type="button" class="btn sm" data-route="hub/ideas">想法脉络地图</button>
          <button type="button" class="btn sm ghost" data-route="hub/ideas:calc">省钱试算器</button>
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
      <section class="card mb-16" aria-label="引擎阶段复盘诊断">
        <div class="card-head">
          <div><h2>引擎阶段复盘：核心突破 vs 诚实短板</h2><p>复盘快照：${esc(retro.updatedAt || "")} · 严守实测回执与反例护栏</p></div>
          <button type="button" class="btn sm ghost" data-route="engine/quality:abilities">17 维逐项依据 →</button>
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

  function buildTrackKpis(t, ability) {
    const m = t.metrics || {};
    if (t.id === "engine") {
      return [
        ["健康总评", `${m.score ?? 91.5} / ${m.grade || "A"}`],
        ["17 维能力", `${ability.current} / ${ability.max}`],
        ["纯引擎规模", `${m.crates ?? 12} Crates · ${fmtNum(m.prodLines ?? 0)} 行`],
        ["回环与棘轮", `:4771 · prod=${m.prodLineCeilings ?? 0}`]
      ];
    }
    if (t.id === "client") {
      return [
        ["Harness 评分", `${m.score ?? 89.2} / ${m.grade || "A-"}`],
        ["14 维评测", `${m.dimTotal ?? 118} / ${m.dimMax ?? 140}`],
        ["双端规模", `${m.crates ?? 13} Crates · ${m.tests ?? 724} 测`],
        ["安全与桥接", `:4780 · ${m.unsafeCount ?? 0} unsafe`]
      ];
    }
    const lb = m.leaderboard || {};
    const rel = m.releases || {};
    const plats = Array.isArray(rel.platforms) ? rel.platforms : [];
    const avail = plats.filter(p => p[2]).length;
    return [
      ["榜单验证等级", lb.isRealVerified ? "REAL_VERIFIED" : (lb.tier || "OFFLINE_MOCK")],
      ["轨迹与单测", `${lb.trajectories ?? 30} 轨迹 · ${m.pyTests ?? 20} 测`],
      ["四端分发", `${rel.status || "source_only"} (${avail}/${plats.length || 4})`],
      ["静态门户", `${m.publicFiles ?? 0} 文件 · 0 CDN`]
    ];
  }

  /* --- View 0: AXON Panoramic Three-Domain Portal (#hub/overview) --- */
  function renderHubPortal(uniqueIters, ability) {
    const tracks = TRACK_ORDER.map(getTrackData);
    const totalAhead = tracks.reduce((a, t) => a + (Number(t.ahead) || 0), 0);
    const totalDirty = tracks.reduce((a, t) => a + (Number(t.dirty) || 0), 0);
    const noRemote = tracks.filter(t => t.online && !t.hasUpstream).map(t => t.shortName);
    const alerts = [];
    if (totalAhead > 0) alerts.push(`${totalAhead} 个提交未推送`);
    if (totalDirty > 0) alerts.push(`${totalDirty} 项工作区未提交`);
    if (noRemote.length) alerts.push(`${noRemote.join("、")} 未绑远端`);

    const subpageDefs = {
      engine: [
        ["引擎架构", "engine/arch"],
        ["健康与 17 维", "engine/quality"],
        ["引擎迭代", "engine/iterations"],
        ["验收档案", "engine/archive"]
      ],
      client: [
        ["客户端架构", "client/arch"],
        ["Harness 14 维", "client/harness"],
        ["客户端迭代", "client/iterations"]
      ],
      site: [
        ["官网架构", "site/arch"],
        ["榜单与分发", "site/data"],
        ["官网迭代", "site/iterations"]
      ]
    };

    const titleMap = {
      engine: "① 引擎核 · Axon Rust",
      client: "② 客户端 · Axon Soma",
      site: "③ 官网 · axonsoma.com"
    };
    const ctaMap = {
      engine: "进入引擎核主页 →",
      client: "进入客户端主页 →",
      site: "进入官网主页 →"
    };

    const cards = tracks.map(t => {
      const pct = calcMilestonePct(t);
      const kpis = buildTrackKpis(t, ability);
      const fillCls = t.id === "client" ? "client" : t.id === "site" ? "site" : "";
      const subs = subpageDefs[t.id] || [];
      return `
        <article class="track-card t-${t.id}">
          <div class="track-card-head">
            <div>
              <div class="track-card-title">${esc(titleMap[t.id] || t.name)}</div>
              <div class="track-card-sub">${esc(t.subtitle)}</div>
            </div>
            <span class="track-badge ${t.id}">${esc(t.license || "")}</span>
          </div>
          ${renderGitStrip(t)}
          <div class="prog-wrap">
            <div class="row between small"><span class="muted">当前里程碑完成度</span><strong class="num">${esc(pct)}%</strong></div>
            <div class="prog-bar"><div class="prog-fill ${fillCls}" style="width:${pct}%"></div></div>
          </div>
          <div class="track-kpis">
            ${kpis.map(([k, v]) => `<div class="track-kpi"><span>${esc(k)}</span><strong title="${esc(v)}">${esc(v)}</strong></div>`).join("")}
          </div>
          <div>
            <div class="small muted" style="margin-bottom:6px">直达专属子页</div>
            <div class="track-subpage-pills">
              ${subs.map(([lbl, rt]) => `<button type="button" class="chip" data-route="${esc(rt)}">${esc(lbl)}</button>`).join("")}
            </div>
          </div>
          <div class="track-card-foot">
            <button type="button" class="btn sm primary" data-route="${esc(`${t.id}/overview`)}">${esc(ctaMap[t.id])}</button>
            <span class="small muted mono">更新于 ${esc(fmtRelTime(t.latestCommitTime))}</span>
          </div>
        </article>
      `;
    }).join("");

    const mergedCommits = [];
    for (const t of tracks) {
      for (const c of (t.git || []).slice(0, 6)) {
        mergedCommits.push({ track: t.id, entry: c, ts: Array.isArray(c) ? (Number(c[1]) || 0) : 0 });
      }
    }
    mergedCommits.sort((a, b) => b.ts - a.ts);
    const crossLinks = Array.isArray(APP.tracks && APP.tracks.crossLinks) ? APP.tracks.crossLinks : [];

    return `
      <section class="hub-intro">
        <div>
          <h1 class="hub-intro-title">Axon 三大独立域总览：引擎核 · 客户端 · 官网</h1>
          <p class="hub-intro-sub">${alerts.length ? `三仓同步提示：${esc(alerts.join(" · "))}` : "三大仓库架构职责彻底解耦，点击任一域卡片或顶部主导航进入专属主页与子页。"}</p>
        </div>
        <div class="row wrap" style="gap:8px">
          ${state.syncMode !== "live"
            ? `<button type="button" class="btn sm" data-action="connect">连接本地父目录</button><button type="button" class="btn sm ghost" data-copy="c:\\Users\\Administrator\\Desktop\\AXON\\Axon-rs\\Axon-Live.cmd">复制实时服务命令</button>`
            : `<button type="button" class="btn sm" data-action="refresh">刷新三仓状态</button>`}
          <button type="button" class="btn sm ghost" data-action="handoff">复制三域交接</button>
        </div>
      </section>

      <section class="track-grid" aria-label="三大独立主页入口">${cards}</section>

      <section class="card mb-16">
        <div class="card-head">
          <div>
            <h2>三域物理隔离与协议协同拓扑</h2>
            <p>每个仓库拥有独立架构与发布节奏，仅通过显式回环协议与可校验 JSON 契约衔接</p>
          </div>
        </div>
        <div class="synergy-flow">
          <button type="button" class="synergy-node" data-route="engine/arch">
            <div class="row between"><span class="track-badge engine">底层引擎核 · axon-rs</span><code class="small">:4771</code></div>
            <strong>${esc((APP.architecture && APP.architecture.totals && APP.architecture.totals.crates) || 16)} Crates 纯引擎与形式化内核</strong>
            <span class="small muted">提供免费算力池路由、Git Worktree 并发编排、Windows LPAC+Job 原生沙箱与 WAL 账本。</span>
          </button>
          <div class="synergy-arrow" aria-hidden="true"><span>MCP + HTTP/SSE</span><span>⇄</span><span>零源码耦合</span></div>
          <button type="button" class="synergy-node" data-route="client/arch">
            <div class="row between"><span class="track-badge client">交互客户端 · axon-soma</span><code class="small">:4780</code></div>
            <strong>${esc((APP.architecture && APP.architecture.clientRepo && APP.architecture.clientRepo.totals && APP.architecture.clientRepo.totals.crates) || 13)} Crates 同核 CLI / TUI / Desktop</strong>
            <span class="small muted">全仓 0 unsafe，承载会话编排、上下文压缩、权限门禁与 30 题多 Harness 真实盲测基准。</span>
          </button>
          <div class="synergy-arrow" aria-hidden="true"><span>Commit-Reveal</span><span>→</span><span>脱敏轨迹 &amp; 包</span></div>
          <button type="button" class="synergy-node" data-route="site/arch">
            <div class="row between"><span class="track-badge site">官方门户 · axonsoma.com</span><code class="small">Strict CSP</code></div>
            <strong>零构建双语静态榜单与四端分发</strong>
            <span class="small muted">Python 标准库脱敏发布、SHA-256 防刷榜校验、0 innerHTML / 0 CDN、韩国源站 + CF。</span>
          </button>
        </div>
      </section>

      <div class="grid-main">
        <div class="stack-col">
          <section class="card">
            <div class="card-head">
              <div><h2>三仓合并提交时间线</h2><p>按时间倒序汇总引擎核、客户端、官网最近 12 次提交</p></div>
              <button type="button" class="btn xs ghost" data-action="refresh">刷新</button>
            </div>
            <ul class="compact-list">
              ${mergedCommits.slice(0, 12).map(x => renderGitCommit(x.entry, x.track)).join("")}
            </ul>
          </section>
        </div>
        <div class="stack-col">
          <section class="card">
            <div class="card-head"><div><h2>跨域协同发布门禁</h2><p>三线接口状态与上线前置条件</p></div></div>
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

  /* --- View 1: Engine Core Homepage (#engine/overview) --- */
  function renderEnginePage(uniqueIters, ability) {
    const t = getTrackData("engine");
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
            <span class="badge mono">axon-rs · ${esc(t.branch || "main")}@${esc(head)}</span>
            ${t.ahead ? `<span class="badge warn">+${esc(t.ahead)} 未推送</span>` : `<span class="badge ok">远端已同步</span>`}
            <span class="badge">${esc(arch.edition || "Rust 2024")}</span>
            <span class="badge ${(health.violations ?? 0) === 0 ? "ok" : "warn"}">${esc(health.violations ?? 0)} 违规健康棘轮</span>
          </div>
          <h1 class="hero-title">引擎核 · ${esc(health.headline || "Axon Rust 算力池与形式化底座")}</h1>
          <p class="hero-summary">${fmtCode(health.verdict || t.goal || "")}</p>
          <div class="hero-actions">
            <button type="button" class="btn primary" data-route="engine/arch">查看引擎架构 →</button>
            <button type="button" class="btn" data-route="engine/quality">健康与 17 维评测</button>
            <button type="button" class="btn ghost" data-route="engine/archive">四轮验收与版本档案</button>
          </div>
        </div>
        <div class="hero-right">
          ${renderScoreRing(health.overallScore ?? 91.5, health.grade || "A")}
          <div class="hero-stats">
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.crates ?? 12)} Crates</span><span class="hero-stat-lbl">纯引擎工作区</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(fmtNum(m.prodLines ?? totals.prodLines ?? 0))} 行</span><span class="hero-stat-lbl">Rust 生产源码</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(fmtNum(m.rustTests ?? totals.rustTests ?? 0))} 测</span><span class="hero-stat-lbl">Rust 单元测试</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(ability.current)}/${esc(ability.max)}</span><span class="hero-stat-lbl">${esc(ability.count)} 维能力总分</span></div>
          </div>
        </div>
      </section>
      <section class="kpi-strip">
        <button type="button" class="kpi-card" data-route="engine/quality"><div class="kpi-label">健康总评</div><div class="kpi-value">${esc(health.overallScore ?? 91.5)} <span class="kpi-unit">/ ${esc(health.grade || "A")}</span></div><div class="kpi-sub">棘轮 prod=${esc(m.prodLineCeilings ?? 0)} · fn=${esc(m.longFnBudgets ?? 18)}</div></button>
        <button type="button" class="kpi-card" data-route="engine/quality:abilities"><div class="kpi-label">17 维能力</div><div class="kpi-value">${esc(ability.current)} <span class="kpi-unit">/ ${esc(ability.max)}</span></div><div class="kpi-sub">较初版 ${esc(ability.initial)} (+${esc(ability.delta)})</div></button>
        <button type="button" class="kpi-card" data-route="engine/arch"><div class="kpi-label">对外接口面</div><div class="kpi-value">${esc(totals.cliCount ?? 20)} / ${esc(totals.mcpCount ?? 10)} <span class="kpi-unit">CLI/MCP</span></div><div class="kpi-sub">${esc(totals.httpCount ?? 21)} HTTP/SSE · :4771 守护</div></button>
        <button type="button" class="kpi-card" data-route="engine/iterations"><div class="kpi-label">引擎核迭代</div><div class="kpi-value">${esc(engineIters.length)} <span class="kpi-unit">次迭代</span></div><div class="kpi-sub">${esc(t.dirty ?? 0)} 项未提交 · v${esc(m.version || "0.2.0")}</div></button>
      </section>
      ${renderMilestonesCard(t, "引擎核里程碑进度")}
      ${renderRetrospective()}
      <div class="grid-main">
        <div class="stack-col">
          ${renderActionsCard(t.actions || health.actions, "引擎核优先收敛行动")}
          ${renderRecentIterations(engineIters, "engine/iterations", "引擎核近期迭代", "仅展示归属 axon-rs 引擎核的迭代记录")}
        </div>
        <div class="stack-col">
          ${renderTrackRepoCard(t, "axon-rs 仓库实时状态")}
        </div>
      </div>
    `;
  }

  /* --- View 2: Client Homepage (#client/overview) --- */
  function renderClientPage(uniqueIters) {
    const t = getTrackData("client");
    const m = t.metrics || {};
    const somaData = APP.somaHarness || {};
    const somaMeta = somaData.meta || {};
    const somaDims = Array.isArray(somaData.dims) ? somaData.dims : [];
    const somaPeerRef = somaData.peerRef || {};
    let sAhead = 0, sTie = 0, sBehind = 0;
    for (const d of somaDims) {
      const pr = somaPeerRef[d.name];
      if (!Array.isArray(pr) || pr[0] == null) continue;
      if (d.score > pr[0]) sAhead++;
      else if (d.score < pr[0]) sBehind++;
      else sTie++;
    }
    const standingLabel = somaDims.length ? `${sAhead} 领先 · ${sTie} 同分 · ${sBehind} 落后 (vs 8 家 HF)` : "—";
    const msCount = (t.milestones || []).length || 8;
    const clientIters = uniqueIters.filter(ev => classifyIterationTrack(ev) === "client");
    const svc = state.live.services || {};

    return `
      <section class="hero hero-client card mb-16">
        <div class="hero-left">
          <div class="badge-row">
            <span class="badge mono">axon-soma · ${esc(t.branch || "main")}@${esc(t.head || "—")}</span>
            ${t.ahead ? `<span class="badge warn">+${esc(t.ahead)} 未推送远端</span>` : `<span class="badge ok">远端已同步</span>`}
            <span class="badge">${esc(t.license || "MITNC-1.1")}</span>
            <span class="badge ok">OS 沙箱 9/10 · ${esc(m.unsafeCount ?? 0)} unsafe</span>
          </div>
          <h1 class="hero-title">客户端 · Axon Soma 双端同核工作台 v${esc(m.version || "0.1.0")}</h1>
          <p class="hero-summary">${fmtCode(somaMeta.headline || t.focus || t.goal || "")}</p>
          <div class="hero-actions">
            <button type="button" class="btn primary" data-route="client/arch">查看客户端架构 →</button>
            <button type="button" class="btn" data-route="client/harness">Harness 14 维与 HF 对照</button>
            <button type="button" class="btn ghost" data-route="client/arch:boundary">:4780 ↔ :4771 协议边界</button>
          </div>
        </div>
        <div class="hero-right">
          ${renderScoreRing(m.score ?? 89.2, m.grade || "A-")}
          <div class="hero-stats">
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.crates ?? 13)} Crates</span><span class="hero-stat-lbl">CLI / TUI / Desktop</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(fmtNum(m.prodLines ?? 0))} 行</span><span class="hero-stat-lbl">${esc(m.rsFiles ?? 0)} .rs · ${esc(m.uiFiles ?? 0)} UI</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.tests ?? 724)} 测</span><span class="hero-stat-lbl">Rust 测试用例</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.dimTotal ?? 118)}/${esc(m.dimMax ?? 140)}</span><span class="hero-stat-lbl">14 维 Harness 总分</span></div>
          </div>
        </div>
      </section>
      <section class="kpi-strip">
        <button type="button" class="kpi-card" data-route="client/harness"><div class="kpi-label">Harness 14 维</div><div class="kpi-value">${esc(m.dimTotal ?? 118)} <span class="kpi-unit">/ ${esc(m.dimMax ?? 140)}</span></div><div class="kpi-sub">${esc(standingLabel)}</div></button>
        <button type="button" class="kpi-card" data-route="client/arch:crates"><div class="kpi-label">安全与模块化</div><div class="kpi-value">${esc(m.unsafeCount ?? 0)} <span class="kpi-unit">unsafe</span></div><div class="kpi-sub">13 Crate 纯 Rust · 健康门禁 0 违规</div></button>
        <button type="button" class="kpi-card" data-route="client/arch:boundary"><div class="kpi-label">会话与沙箱桥</div><div class="kpi-value">:4780 <span class="kpi-unit">${svc.soma4780 ? "UP" : "待命"}</span></div><div class="kpi-sub">直连 :4771 LPAC+Job 零降级</div></button>
        <button type="button" class="kpi-card" data-route="client/iterations"><div class="kpi-label">客户端迭代</div><div class="kpi-value">${esc(clientIters.length)} <span class="kpi-unit">次迭代</span></div><div class="kpi-sub">${t.ahead ? `+${esc(t.ahead)} 未推 · ` : ""}${esc(t.dirty ?? 0)} 项未提交</div></button>
      </section>
      ${renderMilestonesCard(t, `客户端 ${msCount} 阶段里程碑进度`)}
      <div class="grid-main">
        <div class="stack-col">
          ${renderActionsCard(t.actions, "客户端 P0 / P1 推进路线")}
          ${renderRecentIterations(clientIters, "client/iterations", "客户端近期迭代", "仅展示归属 axon-soma 客户端的迭代记录")}
        </div>
        <div class="stack-col">
          ${renderTrackRepoCard(t, "axon-soma 仓库实时状态")}
        </div>
      </div>
    `;
  }

  /* --- View 3: Website Homepage (#site/overview) --- */
  function renderSitePage(uniqueIters) {
    const t = getTrackData("site");
    const m = t.metrics || {};
    const lb = m.leaderboard || {};
    const rel = m.releases || {};
    const platforms = Array.isArray(rel.platforms) ? rel.platforms : [];
    const availPlats = platforms.filter(p => p[2]).length;
    const pct = calcMilestonePct(t);
    const siteIters = uniqueIters.filter(ev => classifyIterationTrack(ev) === "site");
    const splits = lb.splits || {};

    return `
      <section class="hero hero-site card mb-16">
        <div class="hero-left">
          <div class="badge-row">
            <span class="badge mono">axon-soma-site · ${esc(t.branch || "main")}@${esc(t.head || "—")}</span>
            ${t.dirty > 0 ? `<span class="badge warn">${esc(t.dirty)} 项待提交</span>` : `<span class="badge ok">工作区干净</span>`}
            <span class="badge">${esc(t.license || "MITNC-1.1")}</span>
            <span class="badge ${lb.isRealVerified ? "ok" : "warn"}">${esc(lb.tier || "OFFLINE_MOCK_SMOKE")}</span>
          </div>
          <h1 class="hero-title">官网 · ${esc(t.domain || "https://axonsoma.com")} 双语透明榜单门户</h1>
          <p class="hero-summary">${fmtCode(t.subtitle || "")} · 严格 CSP（0 <code>innerHTML</code> / 0 CDN）· 韩国源站 Nginx + Cloudflare Full(strict)。</p>
          <div class="hero-actions">
            <button type="button" class="btn primary" data-route="site/arch">查看官网架构 →</button>
            <button type="button" class="btn" data-route="site/data">榜单与四平台分发</button>
            <button type="button" class="btn ghost" data-copy="python -I -B -X utf8 -m http.server --directory &quot;D:\\DSH program\\axon-soma-site\\public&quot; 8080">复制本地预览命令</button>
          </div>
        </div>
        <div class="hero-right">
          ${renderScoreRing(pct, `v${m.version || "0.2.0"}`, "就绪度")}
          <div class="hero-stats">
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.pyTests ?? 20)} 测</span><span class="hero-stat-lbl">Python 门禁单测</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(m.publicFiles ?? 0)} 文件</span><span class="hero-stat-lbl">public/ 纯静态产物</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${esc(lb.trajectories ?? 30)} 条</span><span class="hero-stat-lbl">H2H 脱敏轨迹</span></div>
            <div class="hero-stat"><span class="hero-stat-val">${availPlats}/${platforms.length || 4}</span><span class="hero-stat-lbl">四平台发布包</span></div>
          </div>
        </div>
      </section>
      <section class="kpi-strip">
        <button type="button" class="kpi-card" data-route="site/data"><div class="kpi-label">Leaderboard 口径</div><div class="kpi-value" style="font-size:17px">${esc(lb.isRealVerified ? "REAL_VERIFIED" : "OFFLINE_MOCK")}</div><div class="kpi-sub">${esc(lb.somaSha ? `soma @ ${lb.somaSha}` : "诚实标示非真实 API")}</div></button>
        <button type="button" class="kpi-card" data-route="site/arch:pipeline"><div class="kpi-label">Commit-Reveal 题集</div><div class="kpi-value">${esc(lb.totalTasks ?? 15)} <span class="kpi-unit">题 · ${esc(lb.trajectories ?? 30)} 轨迹</span></div><div class="kpi-sub">dev ${esc(splits.dev ?? 8)} / holdout ${esc(splits.holdout_blind ?? 7)}</div></button>
        <button type="button" class="kpi-card" data-route="site/data"><div class="kpi-label">四端分发矩阵</div><div class="kpi-value" style="font-size:18px">${esc(rel.status || "source_only")}</div><div class="kpi-sub">${availPlats}/${platforms.length || 4} 平台 · tag ${esc(rel.latestTag || "待打标")}</div></button>
        <button type="button" class="kpi-card" data-route="site/iterations"><div class="kpi-label">官网迭代与工作区</div><div class="kpi-value">${esc(siteIters.length)} <span class="kpi-unit">次迭代</span></div><div class="kpi-sub">${esc(t.dirty ?? "—")} 项改动 · ${t.hasUpstream ? "已绑远端" : "待绑 origin"}</div></button>
      </section>
      ${renderMilestonesCard(t, "官网 6 阶段里程碑进度")}
      <div class="grid-main">
        <div class="stack-col">
          ${renderActionsCard(t.actions, "官网 P0 / P1 上线推进项")}
          ${renderRecentIterations(siteIters, "site/iterations", "官网近期迭代", "仅展示归属 axon-soma-site 官网的迭代记录")}
        </div>
        <div class="stack-col">
          ${renderTrackRepoCard(t, "axon-soma-site 仓库实时状态")}
        </div>
      </div>
    `;
  }

  /* --- View 4: Website Leaderboard & 4-Platform Distribution (#site/data) --- */
  function renderSiteDataPage() {
    const t = getTrackData("site");
    const m = t.metrics || {};
    const lb = m.leaderboard || {};
    const rel = m.releases || {};
    const entries = Array.isArray(lb.entries) ? lb.entries : [];
    const platforms = Array.isArray(rel.platforms) ? rel.platforms : [];
    const availPlats = platforms.filter(p => p[2]).length;
    const splits = lb.splits || {};

    return `
      <header class="page-head">
        <div>
          <h1>榜单快照与四平台分发矩阵</h1>
          <p>数据源：<code>public/data/leaderboard.v1.json</code> &amp; <code>releases.json</code> · Commit-Reveal SHA-256: <code>${esc(lb.suiteSha || "—")}</code></p>
        </div>
        <div class="page-actions">
          <button type="button" class="btn sm" data-route="site/arch:pipeline">查看脱敏发布管线 →</button>
          <button type="button" class="btn sm primary" data-copy="python -I -B -X utf8 &quot;D:\\DSH program\\axon-soma-site\\scripts\\publish_site_data.py&quot; --input ./real-h2h-out --soma-repo &quot;D:\\DSH program\\axon-soma&quot; --output-dir &quot;D:\\DSH program\\axon-soma-site\\public\\data&quot; --append-history">复制榜单发布命令</button>
        </div>
      </header>

      <section class="kpi-strip">
        <div class="kpi-card"><div class="kpi-label">当前验证层级</div><div class="kpi-value" style="font-size:16px">${esc(lb.tier || "OFFLINE_MOCK_SMOKE")}</div><div class="kpi-sub">${lb.isRealVerified ? "已通过真实 API 核验" : "框架烟雾快照（待真机实跑翻绿）"}</div></div>
        <div class="kpi-card"><div class="kpi-label">防过拟合拆分</div><div class="kpi-value">${esc(splits.dev ?? 8)} / ${esc(splits.holdout_blind ?? 7)} <span class="kpi-unit">dev/blind</span></div><div class="kpi-sub">过拟合告警：${lb.overfitAlert ? "触发告警" : "正常（0 告警）"}</div></div>
        <div class="kpi-card"><div class="kpi-label">配对脱敏轨迹</div><div class="kpi-value">${esc(lb.trajectories ?? 30)} <span class="kpi-unit">条 JSON</span></div><div class="kpi-sub">单文件 &lt;= 128 KiB · 历史批次 ${esc(lb.historyCount ?? 1)}</div></div>
        <div class="kpi-card"><div class="kpi-label">多平台二进制</div><div class="kpi-value">${availPlats} / ${platforms.length || 4} <span class="kpi-unit">就绪</span></div><div class="kpi-sub">${esc(rel.mirror || "Korea Origin + Cloudflare CDN")}</div></div>
      </section>

      <div class="grid-2 mb-16">
        <section class="card card-flush">
          <div class="card-head">
            <div>
              <h2>分层排行榜快照（leaderboard.v1.json）</h2>
              <p>生成时间：${esc(lb.generatedAt || "构建快照")} · 关联客户端 SHA：<code>${esc(lb.somaSha || "—")}</code></p>
            </div>
            <span class="badge ${lb.isRealVerified ? "done" : "warn"}">${lb.isRealVerified ? "REAL_VERIFIED" : "诚实标示烟雾"}</span>
          </div>
          <div class="table-wrap">
            <table class="tbl">
              <thead><tr><th>Runner / Harness</th><th>通过率 (Pass@1)</th><th>缓存命中</th><th>P50 耗时</th></tr></thead>
              <tbody>
                ${entries.length ? entries.map(en => `<tr>
                  <td><strong>${esc(en.name)}</strong><div class="small muted mono">${esc(en.model)}</div></td>
                  <td class="num"><strong>${esc(en.passed)}/${esc(en.total)}</strong> (${en.passAt1 != null ? Math.round(en.passAt1 * 100) + "%" : "—"})</td>
                  <td class="num">${en.cacheHitPct != null ? esc(en.cacheHitPct) + "%" : "—"}</td>
                  <td class="num">${en.p50Ms != null ? fmtNum(en.p50Ms) + " ms" : "—"}</td>
                </tr>`).join("") : `<tr><td colspan="4" class="muted">未读取到 leaderboard.v1.json 数据</td></tr>`}
              </tbody>
            </table>
          </div>
        </section>

        <section class="card card-flush">
          <div class="card-head">
            <div>
              <h2>四平台分发矩阵（releases.json）</h2>
              <p>版本标签：<code>${esc(rel.latestTag || "尚未打 tag")}</code> · 客户端基线：<code>${esc(rel.somaSha || "—")}</code></p>
            </div>
            <span class="badge ${availPlats > 0 ? "done" : "warn"}">${esc(rel.status || "source_only")}</span>
          </div>
          <div class="table-wrap">
            <table class="tbl">
              <thead><tr><th>目标平台</th><th>安装产物标识</th><th>分发状态</th></tr></thead>
              <tbody>
                ${platforms.length ? platforms.map(p => `<tr>
                  <td><strong>${esc(p[1])}</strong><div class="small muted mono">${esc(p[0])}</div></td>
                  <td><code class="small">${esc(p[3] || "—")}</code></td>
                  <td><span class="badge ${p[2] ? "done" : "warn"}">${p[2] ? "二进制已就绪" : "源码构建兜底"}</span></td>
                </tr>`).join("") : `<tr><td colspan="3" class="muted">未读取到 releases.json 数据</td></tr>`}
              </tbody>
            </table>
          </div>
        </section>
      </div>

      <section class="card">
        <div class="card-head"><div><h2>官网数据更新与门禁核验手册</h2><p>全部命令零第三方依赖，仅依赖 Python 3.10+ 标准库</p></div></div>
        <div class="grid-3">
          <div class="purpose-card">
            <h4>1. 门禁审计（20 项单测）</h4>
            <p>校验 JSON Schema、凭据脱敏、CSP 合规、中英双语键值对称与 OG 图片头。</p>
            <div class="cmd-box mt-12"><code>python -I -B -X utf8 -m unittest discover -s "D:\\DSH program\\axon-soma-site\\tests" -p "test_*.py" -v</code><button type="button" class="btn xs" data-copy="python -I -B -X utf8 -m unittest discover -s &quot;D:\\DSH program\\axon-soma-site\\tests&quot; -p &quot;test_*.py&quot; -v">复制</button></div>
          </div>
          <div class="purpose-card">
            <h4>2. 写入真实 H2H 评测轨迹</h4>
            <p>读取客户端 <code>real-h2h-out</code> 产出，自动脱敏并翻绿 <code>REAL_VERIFIED</code>。</p>
            <div class="cmd-box mt-12"><code>python -I -B -X utf8 "D:\\DSH program\\axon-soma-site\\scripts\\publish_site_data.py" --input ./real-h2h-out --soma-repo "D:\\DSH program\\axon-soma" --output-dir "D:\\DSH program\\axon-soma-site\\public\\data" --append-history</code><button type="button" class="btn xs" data-copy="python -I -B -X utf8 &quot;D:\\DSH program\\axon-soma-site\\scripts\\publish_site_data.py&quot; --input ./real-h2h-out --soma-repo &quot;D:\\DSH program\\axon-soma&quot; --output-dir &quot;D:\\DSH program\\axon-soma-site\\public\\data&quot; --append-history">复制</button></div>
          </div>
          <div class="purpose-card">
            <h4>3. 本地零构建静态预览</h4>
            <p>启动本地只读 HTTP 预览，检查中英文切换、轨迹 Diff 与下载兜底展示。</p>
            <div class="cmd-box mt-12"><code>python -I -B -X utf8 -m http.server --directory "D:\\DSH program\\axon-soma-site\\public" 8080</code><button type="button" class="btn xs" data-copy="python -I -B -X utf8 -m http.server --directory &quot;D:\\DSH program\\axon-soma-site\\public&quot; 8080">复制</button></div>
          </div>
        </div>
      </section>
    `;
  }

  let _currentMode = "hub";
  function render(mode) {
    const container = $("tab-overview");
    if (!container) return;
    _currentMode = mode || "hub";
    const ability = computeAbilitySummary();
    const uniqueIters = uniqueLatestIterations(state.iterations);

    if (_currentMode === "engine") container.innerHTML = renderEnginePage(uniqueIters, ability);
    else if (_currentMode === "client") container.innerHTML = renderClientPage(uniqueIters);
    else if (_currentMode === "site") container.innerHTML = renderSitePage(uniqueIters);
    else if (_currentMode === "site-data") container.innerHTML = renderSiteDataPage();
    else container.innerHTML = renderHubPortal(uniqueIters, ability);
  }

  registerTab("overview", {
    render,
    onLive() {
      if (state.route && state.route.panel === "overview") render(_currentMode);
    }
  });
})();
