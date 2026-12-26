/* 02-overview.js — Overview tab: Hero, 4 KPI signals, recent iterations, roadmap, purpose & live snapshot */

(function () {
  function statusTone(status) {
    const s = String(status || "");
    if (s === "已完成" || s === "已关联") return "ok";
    if (s === "进行中") return "info";
    if (s === "受阻" || s === "失败") return "bad";
    if (s === "待验证" || s === "待补录" || s === "已暂停" || s === "已回滚") return "warn";
    return "neutral";
  }

  function priorityTone(prio) {
    const p = String(prio || "").toUpperCase();
    if (p.includes("P0") || p.includes("高") || p.includes("URGENT")) return "bad";
    if (p.includes("P1") || p.includes("中")) return "warn";
    return "info";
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
        if (scoreMap.has(k) && v && v.score !== undefined && v.score !== null) {
          scoreMap.set(k, Number(v.score) || 0);
        }
      }
    }
    const current = scoreMap.size ? [...scoreMap.values()].reduce((a, b) => a + b, 0) : 129;
    const count = scoreMap.size || 17;
    const max = count * 10;
    return { current, max, initial, delta: current - initial, count };
  }

  function renderScoreRing(score, grade) {
    const clamped = Math.max(0, Math.min(100, Number(score) || 0));
    const r = 46;
    const c = 2 * Math.PI * r;
    const offset = c * (1 - clamped / 100);
    return `
      <div class="score-ring" aria-label="健康总分 ${esc(clamped)}，等级 ${esc(grade)}">
        <svg viewBox="0 0 112 112" width="112" height="112" role="img">
          <circle class="ring-track" cx="56" cy="56" r="${r}" fill="none" stroke-width="9"></circle>
          <circle class="ring-fill" cx="56" cy="56" r="${r}" fill="none" stroke-width="9"
            stroke-linecap="round"
            stroke-dasharray="${c.toFixed(2)}"
            stroke-dashoffset="${offset.toFixed(2)}"
            transform="rotate(-90 56 56)"></circle>
        </svg>
        <div class="score-ring-center">
          <div class="score-ring-num">${esc(clamped)}</div>
          <div class="score-ring-grade">${esc(grade || "A-")}</div>
        </div>
      </div>
    `;
  }

  function renderHero(ability) {
    const meta = APP.meta || {};
    const health = APP.health || {};
    const arch = APP.architecture || {};
    const totals = arch.totals || {};

    const commit = state.live.head || meta.commit || "HEAD";
    const describe = meta.describe || "";
    const edition = arch.edition || "Rust Edition 2024";
    const violations = health.violations ?? totals.violations ?? 0;

    const crates = totals.crates ?? (Array.isArray(arch.crates) ? arch.crates.length : 22);
    const prodLoc = totals.prodLines ?? totals.prodLoc ?? totals.prod_loc ?? totals.productionLines ?? 92243;
    const unitTests = totals.rustTests ?? totals.unitTests ?? totals.unit_tests ?? 703;
    const intTests = totals.nodeTests ?? totals.integrationTests ?? totals.integration_tests ?? 127;
    const testLabel = totals.testsLabel || `${fmtNum(unitTests)} + ${fmtNum(intTests)} 测试`;

    const verdict = health.verdict || "架构稳健，核心链路健康可控";
    const summary = health.summary || meta.summary || "以真实代码健康棘轮、多维能力基线与统一项目记忆驱动持续演进。";

    return `
      <section class="hero card">
        <div class="hero-left">
          <div class="badge-row">
            <span class="badge mono">HEAD ${esc(commit)}</span>
            ${describe ? `<span class="badge mono">${esc(describe)}</span>` : ""}
            <span class="badge">${esc(edition)}</span>
            <span class="badge ${violations === 0 ? "ok" : "warn"}">${esc(violations)} 违规健康棘轮</span>
          </div>
          <h1 class="hero-title">${esc(health.headline || "Swarm 64 并发压测与 Gen-3 进化落地，健康度 88.0 (A-)")}</h1>
          <p class="hero-summary muted">${fmtCode(verdict)}</p>
          <div class="hero-actions">
            <button type="button" class="btn primary" data-go-sub="architecture:layers">查看架构全景</button>
            <button type="button" class="btn" data-action="handoff">复制续开发指令</button>
            <button type="button" class="btn ghost" data-go-sub="quality:overview">健康评估详情</button>
          </div>
        </div>
        <div class="hero-right">
          ${renderScoreRing(health.overallScore ?? 85.4, health.grade ?? "A-")}
          <div class="hero-stats">
            <div class="hero-stat">
              <span class="hero-stat-val">${esc(crates)}${totals.somaCrates ? ` + ${esc(totals.somaCrates)}` : ""} Crates</span>
              <span class="hero-stat-lbl muted">${totals.somaCrates ? "引擎底座 + Soma 客户端" : "工作空间模块"}</span>
            </div>
            <div class="hero-stat">
              <span class="hero-stat-val">${esc(fmtNum(prodLoc))} 生产行</span>
              <span class="hero-stat-lbl muted">Rust 源码规模</span>
            </div>
            <div class="hero-stat">
              <span class="hero-stat-val">${esc(testLabel)}</span>
              <span class="hero-stat-lbl muted">单元 + 集成测试</span>
            </div>
            <div class="hero-stat">
              <span class="hero-stat-val">${esc(ability.current)}/${esc(ability.max)}</span>
              <span class="hero-stat-lbl muted">${esc(ability.count)} 维能力总分</span>
            </div>
          </div>
        </div>
      </section>
    `;
  }

  function renderKpiStrip(ability, uniqueIters) {
    const health = APP.health || {};
    const arch = APP.architecture || {};
    const totals = arch.totals || {};

    const score = health.overallScore ?? 85.4;
    const grade = health.grade ?? "A-";
    const crates = totals.crates ?? (Array.isArray(arch.crates) ? arch.crates.length : 22);
    const cli = totals.cliCount ?? totals.cliCommands ?? totals.cli ?? 20;
    const mcp = totals.mcpCount ?? totals.mcpTools ?? totals.mcp ?? 10;
    const http = totals.httpCount ?? totals.httpEndpoints ?? totals.http ?? 17;
    const somaSuffix = totals.somaCrates ? ` + ${totals.somaCrates} Soma` : "";

    const latest = uniqueIters[0];
    const iterSub = latest
      ? `${esc(latest.status || "—")} · ${esc(latest.title || "")}`
      : "暂无迭代记录";
    const deltaSign = ability.delta >= 0 ? "+" : "";

    return `
      <section class="grid-4 kpi-strip" aria-label="关键指标">
        <button type="button" class="card kpi-card" data-go-sub="quality:overview">
          <div class="kpi-label">健康总评</div>
          <div class="kpi-value">${esc(score)} <span class="kpi-unit">/ ${esc(grade)}</span></div>
          <div class="kpi-sub muted">${esc(health.violations ?? 0)} 违规棘轮 · 点击查看体检明细</div>
        </button>

        <button type="button" class="card kpi-card" data-go-sub="quality:abilities">
          <div class="kpi-label">${esc(ability.count)} 维能力</div>
          <div class="kpi-value">${esc(ability.current)} <span class="kpi-unit">/ ${esc(ability.max)}</span></div>
          <div class="kpi-sub muted">较初版 ${esc(ability.initial)} (${esc(deltaSign + ability.delta)})</div>
        </button>

        <button type="button" class="card kpi-card" data-go-sub="architecture:layers">
          <div class="kpi-label">架构规模</div>
          <div class="kpi-value">${esc(crates)}${totals.somaCrates ? ` <span class="kpi-unit">${esc(somaSuffix)}</span>` : ` <span class="kpi-unit">Crates</span>`}</div>
          <div class="kpi-sub muted">${esc(cli)} CLI / ${esc(mcp)} MCP / ${esc(http)} HTTP</div>
        </button>

        <button type="button" class="card kpi-card" data-go-sub="journal:iterations">
          <div class="kpi-label">迭代流水</div>
          <div class="kpi-value">${esc(uniqueIters.length)} <span class="kpi-unit">次迭代</span></div>
          <div class="kpi-sub muted text-ellipsis">${iterSub}</div>
        </button>
      </section>
    `;
  }

  function renderRecentIterations(uniqueIters) {
    const recent = uniqueIters.slice(0, 6);
    const rows = recent.length
      ? recent.map(ev => `
          <button type="button" class="iter-row" data-go-sub="journal:iterations">
            <div class="iter-row-top">
              <span class="pill ${statusTone(ev.status)}">${esc(ev.status || "未知")}</span>
              <span class="iter-row-title">${esc(ev.title || ev.id)}</span>
            </div>
            <div class="iter-row-meta muted">
              <span>${esc(ev.actor || "未知")} · ${esc(ev.area || "Axon")}</span>
              <span class="mono">${esc(fmtStamp(ev.time))}</span>
            </div>
          </button>
        `).join("")
      : `<p class="muted">暂无迭代记录。</p>`;

    return `
      <section class="card">
        <div class="card-head">
          <div>
            <h2>近期迭代动态</h2>
            <p class="muted">按迭代 ID 去重取最新状态，共 ${esc(uniqueIters.length)} 项</p>
          </div>
          <button type="button" class="btn sm ghost" data-go-sub="journal:iterations">全部流水 →</button>
        </div>
        <div class="iter-list">${rows}</div>
      </section>
    `;
  }

  function renderRoadmap() {
    const actions = Array.isArray(APP.health && APP.health.actions) ? APP.health.actions : [];
    const items = actions.length
      ? actions.map(act => {
          const prio = act.prio || act.priority || act.level || "P1";
          const title = act.title || act.name || "";
          const detail = act.detail || act.description || act.reason || "";
          const cmd = act.cmd || act.command || "";
          return `
            <div class="roadmap-item">
              <div class="roadmap-head">
                <span class="pill ${priorityTone(prio)}">${esc(prio)}</span>
                <strong>${esc(title || detail)}</strong>
              </div>
              ${title && detail ? `<p class="roadmap-detail muted">${fmtCode(detail)}</p>` : ""}
              ${cmd ? `
                <div class="cmd-box">
                  <code>${esc(cmd)}</code>
                  <button type="button" class="btn xs" data-copy="${esc(cmd)}">复制</button>
                </div>
              ` : ""}
            </div>
          `;
        }).join("")
      : `<p class="muted">当前无高优先阻塞收敛项。</p>`;

    return `
      <section class="card">
        <div class="card-head">
          <div>
            <h2>当前优先收敛路线</h2>
            <p class="muted">来自健康评估与架构棘轮的可执行动作</p>
          </div>
          <button type="button" class="btn sm ghost" data-go-sub="quality:overview">健康详情 →</button>
        </div>
        <div class="roadmap-list">${items}</div>
      </section>
    `;
  }

  function renderPurposeCard() {
    return `
      <section class="card purpose-card">
        <div class="card-head">
          <div>
            <h2>开发初衷</h2>
            <p class="muted">产品取舍与成本原则</p>
          </div>
        </div>
        <blockquote class="purpose-quote">少花套餐费，也能享受顶尖模型的开发效果。</blockquote>
        <div class="priority-chain" aria-label="优先级顺序">
          <span>安全</span><span class="sep">›</span>
          <span>质量</span><span class="sep">›</span>
          <span>成本</span><span class="sep">›</span>
          <span>速度</span>
        </div>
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

    const winsHtml = wins.map(w => `
      <div class="list-item" style="flex-direction:column;gap:4px">
        <div class="row wrap" style="gap:6px">
          ${w.tag ? `<span class="badge done">${esc(w.tag)}</span>` : ""}
          <strong style="font-size:13.2px">${esc(w.title || "")}</strong>
        </div>
        ${w.detail ? `<p class="small" style="color:var(--ink-2)">${fmtCode(w.detail)}</p>` : ""}
      </div>
    `).join("");

    const gapsHtml = gaps.map(g => {
      const prio = g.prio || "P1";
      return `
        <div class="list-item" style="flex-direction:column;gap:4px;background:var(--surface)">
          <div class="row wrap" style="gap:6px">
            <span class="pill tone-${priorityTone(prio)}">${esc(prio)}</span>
            <strong style="font-size:13.2px">${esc(g.title || "")}</strong>
          </div>
          ${g.detail ? `<p class="small" style="color:var(--ink-2)">${fmtCode(g.detail)}</p>` : ""}
        </div>
      `;
    }).join("");

    const benchHtml = benches.length ? `
      <div class="mt-16">
        <div class="row between wrap" style="margin-bottom:8px">
          <h3 style="font-size:14px">核心基准与真实账单复盘对照</h3>
          <span class="small muted">严格区分个人免费积分池、商业付费 API 与未核账估算</span>
        </div>
        <div class="table-wrap" tabindex="0" role="region" aria-label="核心基准与真实账单复盘对照">
          <table class="tbl">
            <thead>
              <tr>
                <th scope="col">基准批次</th>
                <th scope="col">合格交付</th>
                <th scope="col">核心实测指标</th>
                <th scope="col">诚实口径与边界</th>
              </tr>
            </thead>
            <tbody>
              ${benches.map(b => `
                <tr>
                  <th scope="row" style="font-weight:650">${esc(b.name || "")}</th>
                  <td><span class="badge tone-${esc(b.tone || "info")}">${esc(b.delivery || "—")}</span></td>
                  <td class="num" style="font-size:12.6px">${fmtCode(b.result || "")}</td>
                  <td class="small muted">${fmtCode(b.note || "")}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      </div>
    ` : "";

    return `
      <section class="card mb-16" aria-label="阶段复盘诊断">
        <div class="card-head">
          <div>
            <h2>阶段复盘诊断：核心突破 vs 待解短板</h2>
            <p class="muted">复盘快照：${esc(retro.updatedAt || "")} · 严守实测回执与反例护栏，零虚高评分</p>
          </div>
          <button type="button" class="btn sm ghost" data-go-sub="quality:abilities">17 维逐项依据 →</button>
        </div>
        <div class="grid-2">
          <div class="stack">
            <div class="row between"><h3 style="font-size:14px;color:var(--teal)">已验证突破 (${wins.length})</h3><span class="badge done">实测落盘</span></div>
            ${winsHtml}
          </div>
          <div class="stack">
            <div class="row between"><h3 style="font-size:14px;color:var(--amber)">真实短板与待收敛项 (${gaps.length})</h3><span class="badge warn">诚实边界</span></div>
            ${gapsHtml}
          </div>
        </div>
        ${benchHtml}
      </section>
    `;
  }

  function renderGitCommit(entry) {
    if (Array.isArray(entry)) {
      const sha = entry[0] || "";
      const when = entry[1] || "";
      const msg = entry[2] || "";
      return `
        <li>
          ${sha ? `<code class="commit-sha">${esc(String(sha).slice(0, 8))}</code>` : ""}
          <span class="commit-msg">${esc(msg)}</span>
          ${when ? `<span class="commit-time muted mono">${esc(fmtDate(when))}</span>` : ""}
        </li>
      `;
    }
    if (typeof entry === "string") {
      const m = entry.match(/^([0-9a-f]{6,12})\s+(.*)$/i);
      if (m) {
        return `<li><code class="commit-sha">${esc(m[1])}</code><span class="commit-msg">${esc(m[2])}</span></li>`;
      }
      return `<li><span class="commit-msg">${esc(entry)}</span></li>`;
    }
    const sha = entry.hash || entry.sha || entry.commit || "";
    const msg = entry.subject || entry.message || entry.title || "";
    const when = entry.date || entry.time || "";
    return `
      <li>
        ${sha ? `<code class="commit-sha">${esc(String(sha).slice(0, 8))}</code>` : ""}
        <span class="commit-msg">${esc(msg)}</span>
        ${when ? `<span class="commit-time muted mono">${esc(fmtDate(when))}</span>` : ""}
      </li>
    `;
  }

  function renderRecentFile(entry) {
    if (Array.isArray(entry)) {
      const path = entry[0] || "";
      const ts = entry[1] || "";
      return `
        <li>
          <code class="file-path">${esc(path)}</code>
          ${ts ? `<span class="file-meta muted mono">${esc(fmtStamp(ts))}</span>` : ""}
        </li>
      `;
    }
    if (typeof entry === "string") {
      return `<li><code class="file-path">${esc(entry)}</code></li>`;
    }
    const path = entry.path || entry.file || entry.name || "";
    const meta = entry.lines != null
      ? `${fmtNum(entry.lines)} 行`
      : entry.loc != null
        ? `${fmtNum(entry.loc)} 行`
        : entry.modified
          ? fmtStamp(entry.modified)
          : "";
    return `
      <li>
        <code class="file-path">${esc(path)}</code>
        ${meta ? `<span class="file-meta muted mono">${esc(meta)}</span>` : ""}
      </li>
    `;
  }

  function renderRepoSnapshot() {
    const meta = APP.meta || {};
    const totals = (APP.architecture && APP.architecture.totals) || {};
    const live = state.live || {};

    const branch = live.branch || meta.branch || "main";
    const head = (state.syncMode === "live" && live.head) ? live.head : (meta.commit || live.head || "—");
    const dirtyCount = live.dirtyCount ?? (Array.isArray(live.dirty) ? live.dirty.length : 0);
    const rustFilesCount = live.rustFileCount ?? totals.rustFiles ?? totals.files ?? (Array.isArray(live.files) ? live.files.length : "—");

    const commits = Array.isArray(live.git) ? live.git.slice(0, 6) : [];
    const files = Array.isArray(live.files) ? live.files.slice(0, 5) : [];

    return `
      <section class="card repo-card">
        <div class="card-head">
          <div>
            <h2>仓库快照与动态</h2>
            <p class="muted">${state.syncMode === "live" ? "实时同步数据" : "内置快照数据"}</p>
          </div>
          <button type="button" class="btn xs ghost" data-action="refresh">刷新</button>
        </div>

        <div class="repo-kv">
          <div><span class="muted">分支</span><strong class="mono">${esc(branch)}</strong></div>
          <div><span class="muted">HEAD</span><strong class="mono">${esc(String(head).slice(0, 10))}</strong></div>
          <div><span class="muted">工作区改动</span><strong class="mono">${esc(dirtyCount)}</strong></div>
          <div><span class="muted">Rust 文件</span><strong class="mono">${esc(fmtNum(rustFilesCount))}</strong></div>
        </div>

        <div class="repo-subblock">
          <h3>最近提交</h3>
          ${commits.length
            ? `<ul class="compact-list commits-list">${commits.map(renderGitCommit).join("")}</ul>`
            : `<p class="muted">暂无提交记录。</p>`}
        </div>

        <div class="repo-subblock">
          <h3>近期活跃 Rust 文件</h3>
          ${files.length
            ? `<ul class="compact-list files-list">${files.map(renderRecentFile).join("")}</ul>`
            : `<p class="muted">连接本地仓库或启动 Axon-Live 后显示实时文件列表。</p>`}
        </div>
      </section>
    `;
  }

  function render() {
    const container = $("tab-overview");
    if (!container) return;

    const ability = computeAbilitySummary();
    const uniqueIters = uniqueLatestIterations(state.iterations);

    container.innerHTML = `
      ${renderHero(ability)}
      ${renderKpiStrip(ability, uniqueIters)}
      ${renderRetrospective()}
      <div class="grid-main">
        <div class="stack-col">
          ${renderRecentIterations(uniqueIters)}
          ${renderRoadmap()}
        </div>
        <div class="stack-col">
          ${renderPurposeCard()}
          ${renderRepoSnapshot()}
        </div>
      </div>
    `;
  }

  registerTab("overview", {
    render,
    onLive() {
      if (state.route && state.route.tab === "overview") {
        render();
      }
    }
  });
})();
