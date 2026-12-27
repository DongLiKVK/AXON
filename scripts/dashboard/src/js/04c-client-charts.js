(() => {
  "use strict";
  const e = esc;
  const C_SOMA = "#0b7a6c";
  const C_PI = "#4f46e5";
  const C_COST = "#d97706";
  const C_CACHE = "#0284c7";
  const C_MUTED = "#64748b";
  const C_GRID = "rgba(100,116,139,0.22)";

  let curView = "all";
  let curSuite = "all";
  let sortKey = "";
  let sortDir = -1;

  function series() {
    return (APP.somaHarness && APP.somaHarness.iterationSeries) || null;
  }

  function svgShell(w, h, body, label) {
    return `<svg viewBox="0 0 ${w} ${h}" style="width:100%;max-width:${w}px;display:block" role="img" aria-label="${e(label)}">${body}</svg>`;
  }

  function renderComboChart(rows, piRef, opts) {
    if (!Array.isArray(rows) || !rows.length) return `<div class="empty-state">暂无数据</div>`;
    const w = 780, h = 290, pl = 52, pr = 56, pt = 28, pb = 54;
    const cw = w - pl - pr, ch = h - pt - pb;
    const maxEff = Math.max(
      ...rows.map(d => d.ek || 0),
      piRef ? (piRef.ek || 0) : 0,
      100
    ) * 1.15;
    const step = cw / rows.length;
    const bw = Math.min(44, step * 0.48);
    const xAt = i => pl + step * i + step / 2;
    const yEff = v => pt + ch - (Math.max(0, v) / maxEff) * ch;
    const yPct = v => pt + ch - (Math.max(0, Math.min(100, v)) / 100) * ch;

    let out = "";
    for (let g = 0; g <= 4; g++) {
      const pct = g * 25;
      const y = yPct(pct);
      const effV = Math.round((maxEff * g) / 4);
      out += `<line x1="${pl}" y1="${y}" x2="${w - pr}" y2="${y}" stroke="${C_GRID}" stroke-dasharray="${g === 0 ? "" : "3 3"}"/>`;
      out += `<text x="${pl - 6}" y="${y + 4}" font-size="10" fill="${C_MUTED}" text-anchor="end">${pct}%</text>`;
      out += `<text x="${w - pr + 6}" y="${y + 4}" font-size="10" fill="${C_COST}" text-anchor="start">${effV}k</text>`;
    }

    if (piRef) {
      const py = yPct(piRef.pp);
      out += `<line x1="${pl}" y1="${py}" x2="${w - pr}" y2="${py}" stroke="${C_PI}" stroke-width="1.4" stroke-dasharray="5 4" opacity="0.8"/>`;
      out += `<text x="${w - pr - 2}" y="${py - 4}" font-size="9.5" fill="${C_PI}" text-anchor="end">Pi Pass ${piRef.pp}%</text>`;
      const ey = yEff(piRef.ek);
      out += `<line x1="${pl}" y1="${ey}" x2="${w - pr}" y2="${ey}" stroke="${C_COST}" stroke-width="1.2" stroke-dasharray="2 3" opacity="0.65"/>`;
      out += `<text x="${pl + 3}" y="${ey - 4}" font-size="9.5" fill="${C_COST}" text-anchor="start">Pi ${Math.round(piRef.ek)}k</text>`;
    }

    rows.forEach((d, i) => {
      const cx = xAt(i);
      const by = yEff(d.ek);
      const bh = Math.max(2, pt + ch - by);
      const tip = `${d.l}\nPass@1: ${d.p}/${d.t} (${d.pp}%)\n有效计费: ${d.ek}k | 缓存: ${d.cp}%\n轮次: ${d.r} | 耗时: ${d.w}s`;
      out += `<g><title>${e(tip)}</title>`;
      out += `<rect x="${cx - bw / 2}" y="${by}" width="${bw}" height="${bh}" rx="4" fill="${C_COST}" opacity="0.26" stroke="${C_COST}" stroke-width="1"/>`;
      out += `<text x="${cx}" y="${pt + ch + 16}" font-size="10.5" font-weight="600" fill="var(--ink)" text-anchor="middle">${e(d.s)}</text>`;
      out += `<text x="${cx}" y="${pt + ch + 29}" font-size="9.5" fill="${C_MUTED}" text-anchor="middle">${e(d.p + "/" + d.t + " · " + d.r + "r")}</text>`;
      out += `</g>`;
    });

    const pPts = rows.map((d, i) => `${xAt(i)},${yPct(d.pp)}`).join(" ");
    const cPts = rows.map((d, i) => `${xAt(i)},${yPct(d.cp)}`).join(" ");
    out += `<polyline points="${pPts}" fill="none" stroke="${C_SOMA}" stroke-width="2.4" stroke-linejoin="round"/>`;
    if (opts && opts.showCache) {
      out += `<polyline points="${cPts}" fill="none" stroke="${C_CACHE}" stroke-width="2" stroke-dasharray="4 2" stroke-linejoin="round"/>`;
    }
    rows.forEach((d, i) => {
      const cx = xAt(i);
      out += `<circle cx="${cx}" cy="${yPct(d.pp)}" r="4.2" fill="#fff" stroke="${C_SOMA}" stroke-width="2.2"><title>${e(d.l)} Pass@1: ${d.pp}%</title></circle>`;
      out += `<text x="${cx}" y="${yPct(d.pp) - 8}" font-size="9.5" font-weight="700" fill="${C_SOMA}" text-anchor="middle">${d.pp}%</text>`;
      if (opts && opts.showCache) {
        out += `<circle cx="${cx}" cy="${yPct(d.cp)}" r="3.4" fill="${C_CACHE}"><title>${e(d.l)} 缓存: ${d.cp}%</title></circle>`;
      }
    });

    out += `<text x="${pl}" y="14" font-size="10" fill="${C_SOMA}" font-weight="600">● Pass@1 (%)</text>`;
    let lx = pl + 88;
    if (opts && opts.showCache) {
      out += `<text x="${lx}" y="14" font-size="10" fill="${C_CACHE}" font-weight="600">● 缓存命中 (%)</text>`;
      lx += 98;
    }
    out += `<text x="${lx}" y="14" font-size="10" fill="${C_COST}" font-weight="600">▮ 有效计费 (k)</text>`;
    if (piRef) {
      out += `<text x="${lx + 96}" y="14" font-size="10" fill="${C_PI}" font-weight="600">-- Pi 参照</text>`;
    }
    return svgShell(w, h, out, opts && opts.title ? opts.title : "迭代趋势图");
  }

  function renderCrossSuiteChart(items) {
    if (!Array.isArray(items) || !items.length) return `<div class="empty-state">暂无跨套件数据</div>`;
    const w = 780, h = 280, pl = 48, pr = 20, pt = 28, pb = 48;
    const cw = w - pl - pr, ch = h - pt - pb;
    const step = cw / items.length;
    const xAt = i => pl + step * i + step / 2;
    const yPct = v => pt + ch - (Math.max(0, Math.min(100, v)) / 100) * ch;
    let out = "";
    for (let p = 0; p <= 100; p += 20) {
      const y = yPct(p);
      out += `<line x1="${pl}" y1="${y}" x2="${w - pr}" y2="${y}" stroke="${C_GRID}" stroke-dasharray="${p === 0 ? "" : "3 3"}"/>`;
      out += `<text x="${pl - 6}" y="${y + 4}" font-size="10" fill="${C_MUTED}" text-anchor="end">${p}%</text>`;
    }
    const sPts = items.map((d, i) => `${xAt(i)},${yPct(d.spp)}`).join(" ");
    const pPts = items.map((d, i) => `${xAt(i)},${yPct(d.ppp)}`).join(" ");
    out += `<polyline points="${pPts}" fill="none" stroke="${C_PI}" stroke-width="2" stroke-dasharray="5 3"/>`;
    out += `<polyline points="${sPts}" fill="none" stroke="${C_SOMA}" stroke-width="2.5"/>`;
    items.forEach((d, i) => {
      const cx = xAt(i);
      const tip = `${d.lbl}\nSoma (${d.sw}): ${d.sp}/${d.t} (${d.spp}%) · ${d.sek}k · ${d.sr}r\nPi: ${d.pp}/${d.t} (${d.ppp}%) · ${d.pek}k · ${d.pr}r`;
      out += `<g><title>${e(tip)}</title>`;
      out += `<circle cx="${cx}" cy="${yPct(d.ppp)}" r="3.6" fill="#fff" stroke="${C_PI}" stroke-width="2"/>`;
      out += `<circle cx="${cx}" cy="${yPct(d.spp)}" r="4.4" fill="${C_SOMA}"/>`;
      const dy = d.spp >= d.ppp ? -9 : 14;
      out += `<text x="${cx}" y="${yPct(d.spp) + dy}" font-size="9.5" font-weight="700" fill="${C_SOMA}" text-anchor="middle">${d.spp}%</text>`;
      out += `<text x="${cx}" y="${pt + ch + 16}" font-size="10.5" font-weight="600" fill="var(--ink)" text-anchor="middle">${e(d.lbl)}</text>`;
      out += `<text x="${cx}" y="${pt + ch + 29}" font-size="9" fill="${C_MUTED}" text-anchor="middle">${e(d.sw + " vs Pi")}</text>`;
      out += `</g>`;
    });
    out += `<text x="${pl}" y="14" font-size="10" fill="${C_SOMA}" font-weight="600">● Soma Pass@1</text>`;
    out += `<text x="${pl + 98}" y="14" font-size="10" fill="${C_PI}" font-weight="600">-- Pi 1.10.0 Pass@1</text>`;
    return svgShell(w, h, out, "跨套件 Pass@1 对比");
  }

  function renderToolEvoChart(toolEvo) {
    if (!Array.isArray(toolEvo) || !toolEvo.length) return "";
    const w = 780, h = 220, pl = 44, pr = 18, pt = 28, pb = 40;
    const cw = w - pl - pr, ch = h - pt - pb;
    const keys = [["edit", "edit_file", C_SOMA], ["arr", "edits[]", "#059669"], ["read", "read_file", C_CACHE], ["write", "write_file", C_PI], ["cmd", "run_command", C_COST]];
    const maxV = Math.max(...toolEvo.flatMap(r => keys.map(([k]) => r[k] || 0)), 100) * 1.12;
    const gStep = cw / toolEvo.length;
    const bw = Math.min(22, (gStep * 0.78) / keys.length);
    let out = "";
    for (let g = 0; g <= 4; g++) {
      const v = Math.round((maxV * g) / 4);
      const y = pt + ch - (v / maxV) * ch;
      out += `<line x1="${pl}" y1="${y}" x2="${w - pr}" y2="${y}" stroke="${C_GRID}" stroke-dasharray="${g === 0 ? "" : "3 3"}"/>`;
      out += `<text x="${pl - 6}" y="${y + 4}" font-size="10" fill="${C_MUTED}" text-anchor="end">${v}</text>`;
    }
    keys.forEach(([, lbl, col], idx) => {
      out += `<text x="${pl + idx * 102}" y="14" font-size="10" font-weight="600" fill="${col}">▮ ${e(lbl)}</text>`;
    });
    toolEvo.forEach((r, gi) => {
      const gx = pl + gi * gStep + gStep / 2 - (keys.length * bw) / 2;
      keys.forEach(([k, lbl, col], ki) => {
        const val = r[k] || 0;
        const y = pt + ch - (val / maxV) * ch;
        const bh = Math.max(1, pt + ch - y);
        const x = gx + ki * bw;
        out += `<rect x="${x}" y="${y}" width="${bw - 2}" height="${bh}" rx="2" fill="${col}"><title>${e(r.w + " " + lbl + ": " + val)}</title></rect>`;
        if (val > 0) {
          out += `<text x="${x + (bw - 2) / 2}" y="${y - 3}" font-size="8.5" fill="${col}" text-anchor="middle">${val}</text>`;
        }
      });
      out += `<text x="${pl + gi * gStep + gStep / 2}" y="${pt + ch + 18}" font-size="10.5" font-weight="600" fill="var(--ink)" text-anchor="middle">${e(r.w)}</text>`;
    });
    return svgShell(w, h, out, "v6_large 工具调用画像演进");
  }

  function renderTable(allRows) {
    const filtered = allRows.filter(r => {
      if (curSuite === "all") return true;
      if (curSuite === "v5") return r.k === "v5_30" || r.k === "v5_large";
      if (curSuite === "v4") return r.k === "v4_30" || r.k === "v4_large";
      return r.k === curSuite;
    });
    const list = filtered.slice();
    if (sortKey) {
      list.sort((a, b) => {
        const av = a[sortKey], bv = b[sortKey];
        if (typeof av === "number" && typeof bv === "number") return (av - bv) * sortDir;
        return String(av ?? "").localeCompare(String(bv ?? ""), "zh-Hans-CN") * sortDir;
      });
    }
    const cols = [["l", "版本 / 批次"], ["k", "套件"], ["pp", "Pass@1"], ["ek", "计费(k)"], ["cp", "缓存%"], ["r", "轮次"], ["w", "耗时(s)"], ["f", "工具错"], ["n", "说明"]];
    const arrow = k => (sortKey === k ? (sortDir === 1 ? " ▲" : " ▼") : "");
    return `<div class="table-wrap" style="overflow-x:auto"><table class="tbl"><thead><tr>${cols.map(([k, lbl]) => `<th data-csort="${k}" style="cursor:pointer;white-space:nowrap">${e(lbl)}${arrow(k)}</th>`).join("")}</tr></thead><tbody>${list.map(r => {
      const hi = r.s === "W12.1" || r.s === "W11-R100" ? ' style="background:rgba(11,122,108,0.06)"' : (r.pi === 1 ? ' class="muted"' : "");
      return `<tr${hi}><td><strong>${e(r.l)}</strong></td><td><span class="badge muted">${e(r.k)}</span></td><td class="num"><strong>${r.p}/${r.t}</strong> (${r.pp}%)</td><td class="num">${r.ek.toLocaleString()}k</td><td class="num">${r.cp}%</td><td class="num">${r.r}</td><td class="num">${r.w}s</td><td class="num">${r.f === null ? "—" : r.f}</td><td class="small">${e(r.n)}</td></tr>`;
    }).join("")}</tbody></table></div>`;
  }

  function unpackRows(raw) {
    if (!Array.isArray(raw)) return [];
    return raw.map(a => Array.isArray(a) ? ({
      l: a[0], s: a[1], k: a[2], p: a[3], t: a[4],
      pp: a[4] ? Math.round((a[3] / a[4]) * 1000) / 10 : 0,
      ek: a[5], cp: a[6], r: a[7], w: a[8], f: a[9], pi: a[10], n: a[11] || ""
    }) : a);
  }

  function derive(s) {
    const rows = unpackRows(s.allRows);
    const byS = (k, role) => rows.filter(x => x.k === k && x.pi === role);
    const piOf = k => { const a = byS(k, 1); return a.length ? a[a.length - 1] : null; };
    const order = [["v3", "v3 30t"], ["v4_30", "v4_30"], ["v4_large", "v4_lg 12t"], ["v5_30", "v5_30"], ["v5_large", "v5_lg 16t"], ["v6_30", "v6_30"], ["v6_large", "v6_lg 16t"], ["v7_30", "v7_30"], ["v7_large", "v7_lg 16t"]];
    const crossSuite = [];
    order.forEach(([k, lbl]) => {
      const sl = byS(k, 0);
      const pr = piOf(k);
      if (!sl.length || !pr) return;
      const sr = k === "v4_large" ? (sl.find(x => String(x.l).includes("Minimal4")) || sl[sl.length - 1]) : sl[sl.length - 1];
      crossSuite.push({ k, lbl, sw: sr.s, sp: sr.p, t: sr.t, spp: sr.pp, sek: sr.ek, sr: sr.r, pp: pr.p, ppp: pr.pp, pek: pr.ek, pr: pr.r });
    });
    return {
      rows,
      v6Large: byS("v6_large", 0),
      v6LargePi: piOf("v6_large"),
      v6_30: byS("v6_30", 0),
      v6_30Pi: piOf("v6_30"),
      v2: byS("v2", 0),
      v2Pi: piOf("v2"),
      crossSuite
    };
  }

  function render(requestedView) {
    const root = $("tab-client-charts");
    if (!root) return;
    if (requestedView) curView = requestedView;
    const s = series();
    if (!s) {
      root.innerHTML = `<section class="card"><div class="empty-state">尚未同步迭代数据，请运行 <code>python scripts/dashboard/sync_soma_excel.py --build</code>。</div></section>`;
      return;
    }
    const dv = derive(s);
    const k = s.kpis || {};
    const v6_46 = k.v6_46 || {};
    const v6l = k.v6_large || {};
    const v630 = k.v6_30 || {};
    const cum = k.cum || {};
    const kpiHtml = `<div class="kpi-grid">
      <div class="kpi-card"><div class="kpi-label">最新 46 题盲测总榜</div><div class="kpi-value num">${e(v6_46.sp)}/${e(v6_46.t)}</div><div class="small muted">Pi ${e(v6_46.pp)}/${e(v6_46.t)} · ${e(s.latestWave)}</div></div>
      <div class="kpi-card"><div class="kpi-label">最新大仓 16 题 (${e(v6l.w)})</div><div class="kpi-value num">${e(v6l.sp)}/${e(v6l.t)}</div><div class="small muted">缓存 ${e(v6l.cp)}% · ${e(v6l.ek)}k · Pi ${e(v6l.pp)}/${e(v6l.t)}</div></div>
      <div class="kpi-card"><div class="kpi-label">最新小仓 30 题 (${e(v630.w)})</div><div class="kpi-value num">${e(v630.sp)}/${e(v630.t)}</div><div class="small muted">${e(v630.ek)}k vs Pi ${e(v630.pek)}k (${e(v630.pp)}/${e(v630.t)})</div></div>
      <div class="kpi-card"><div class="kpi-label">全盲测累计 (${e(cum.t)} 题)</div><div class="kpi-value num">${e(cum.sp)}/${e(cum.t)}</div><div class="small muted">Pi ${e(cum.pp)}/${e(cum.t)} · 同步 ${e(s.updatedAt)}</div></div>
    </div>`;

    const views = [["all", "全部总览"], ["v6_large", "v6 大仓 16 题"], ["v6_30", "v6 小仓 30 题"], ["cross", `跨套件 ${e(cum.t || 210)} 题`], ["v2", "v2 早期演进"]];
    const subHtml = `<div class="subtabs" role="tablist" aria-label="客户端迭代图表视图">${views.map(([id, lbl]) => `<button type="button" role="tab" class="subtab${curView === id ? " active" : ""}" aria-selected="${curView === id}" data-cview="${id}">${e(lbl)}</button>`).join("")}</div>`;

    const cards = [];
    if (curView === "all" || curView === "v6_large") {
      cards.push(`<section class="card mt-16"><div class="card-head"><div><h2>v6_large 大仓 16 题演进（W10 → W12.1）</h2><p>Pass@1 (%)、KV 缓存命中率 (%) 与有效计费 Token (k)，虚线为 Pi 1.10.0 基线</p></div></div><div style="overflow-x:auto">${renderComboChart(dv.v6Large, dv.v6LargePi, { showCache: true, title: "v6_large 演进" })}</div></section>`);
      cards.push(`<section class="card mt-16"><div class="card-head"><div><h2>v6_large 工具画像演进（edit_file.edits[] 实证）</h2><p>edit_file 178 → 106 → 85 (-52.2%)，W12.1 edits[] 采用率 89.4% (76/85)，write_file 39 → 13</p></div></div><div style="overflow-x:auto">${renderToolEvoChart(s.toolEvo)}</div></section>`);
    }
    if (curView === "all" || curView === "cross") {
      cards.push(`<section class="card mt-16"><div class="card-head"><div><h2>跨套件盲测 Pass@1 对比（v3 → v6_large）</h2><p>Soma 各代代表版本与同模型 Pi 1.10.0 连续 7 批零重叠题集对打</p></div></div><div style="overflow-x:auto">${renderCrossSuiteChart(dv.crossSuite)}</div></section>`);
    }
    if (curView === "all" || curView === "v6_30") {
      cards.push(`<section class="card mt-16"><div class="card-head"><div><h2>v6_30 小仓 30 题（W10 12r → W11-R100 公平预算）</h2><p>W11-R100 达到 28/30 (93.3%)，有效计费 965.9k 低于 Pi 1,029.1k</p></div></div><div style="overflow-x:auto">${renderComboChart(dv.v6_30, dv.v6_30Pi, { showCache: true, title: "v6_30 演进" })}</div></section>`);
    }
    if (curView === "all" || curView === "v2") {
      cards.push(`<section class="card mt-16"><div class="card-head"><div><h2>eval_suite_v2 早期演进（W4 → W8.6）</h2><p>10 轮迭代 Pass@1 与有效计费 Token 演进（基线参照 Pi 25/30）</p></div></div><div style="overflow-x:auto">${renderComboChart(dv.v2, dv.v2Pi, { showCache: false, title: "v2 演进" })}</div></section>`);
    }

    const pills = [["all", "全部"], ["v7_large", "v7_large"], ["v7_30", "v7_30"], ["v6_large", "v6_large"], ["v6_30", "v6_30"], ["v5", "v5"], ["v4", "v4"], ["v3", "v3"], ["v2", "v2"], ["smoke", "冒烟"]];
    const archiveHtml = `<section class="card mt-16"><div class="card-head"><div><h2>全量迭代明细档案（同步自 ${e(s.source || "Excel")}）</h2><p>点击筛选套件或点击表头排序；每次迭代后运行 <code>sync_soma_excel.py --build</code> 自动刷新</p></div></div><div class="chips" style="margin-bottom:10px">${pills.map(([id, lbl]) => `<button type="button" class="chip${curSuite === id ? " active" : ""}" data-csuite="${id}">${e(lbl)}</button>`).join("")}</div>${renderTable(dv.rows)}</section>`;

    root.innerHTML = `<header class="page-head"><div><h1>客户端 · Axon Soma 迭代数据图</h1><p>纯离线 SVG 趋势图 · 数据源 <code>${e(s.source || "Axon_Soma_Harness对比记录.xlsx")}</code> · 同步日期 ${e(s.updatedAt || "—")}</p></div><div class="page-actions"><button type="button" class="btn btn-line btn-sm" data-copy="python scripts/dashboard/sync_soma_excel.py --build">复制同步命令</button></div></header>${kpiHtml}<div class="mt-16">${subHtml}</div>${cards.join("")}${archiveHtml}`;

    root.onclick = ev => {
      const btn = ev.target.closest("button, th");
      if (!btn) return;
      if (btn.dataset.cview) { curView = btn.dataset.cview; render(curView); }
      else if (btn.dataset.csuite) { curSuite = btn.dataset.csuite; render(curView); }
      else if (btn.dataset.csort) {
        const k2 = btn.dataset.csort;
        if (sortKey === k2) sortDir *= -1;
        else { sortKey = k2; sortDir = -1; }
        render(curView);
      }
    };
  }

  registerTab("client-charts", {
    render,
    onLive() {
      if (state.route && state.route.panel === "client-charts") render(curView);
    }
  });
})();
