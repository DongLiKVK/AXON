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
    return `<svg viewBox="0 0 ${w} ${h}" style="width:100%;max-width:${w}px;${w > 780 ? `min-width:${w}px;` : ""}display:block" role="img" aria-label="${e(label)}">${body}</svg>`;
  }

  function renderComboChart(rows, piRef, opts) {
    if (!Array.isArray(rows) || !rows.length) return `<div class="empty-state">暂无数据</div>`;
    const isFn = typeof piRef === "function";
    const w = (opts && opts.w) || Math.max(780, rows.length * 56), h = 290, pl = 48, pr = 52, pt = 28, pb = 54;
    const cw = w - pl - pr, ch = h - pt - pb;
    const maxEff = Math.max(...rows.map(d => Math.max(d.ek || 0, isFn ? (piRef(d)?.ek || 0) : 0)), isFn ? 0 : (piRef?.ek || 0), 100) * 1.15;
    const step = cw / rows.length, bw = Math.min(44, step * 0.48);
    const xAt = i => pl + step * i + step / 2;
    const yEff = v => pt + ch - (Math.max(0, v) / maxEff) * ch;
    const yPct = v => pt + ch - (Math.max(0, Math.min(100, v)) / 100) * ch;
    let out = "";
    for (let g = 0; g <= 4; g++) {
      const pct = g * 25, y = yPct(pct);
      out += `<line x1="${pl}" y1="${y}" x2="${w - pr}" y2="${y}" stroke="${C_GRID}" stroke-dasharray="${g ? "3 3" : ""}"/>` +
        `<text x="${pl - 6}" y="${y + 4}" font-size="10" fill="${C_MUTED}" text-anchor="end">${pct}%</text>` +
        `<text x="${w - pr + 6}" y="${y + 4}" font-size="10" fill="${C_COST}">${Math.round(maxEff * g / 4)}k</text>`;
    }
    if (!isFn && piRef) {
      const py = yPct(piRef.pp), ey = yEff(piRef.ek);
      out += `<line x1="${pl}" y1="${py}" x2="${w - pr}" y2="${py}" stroke="${C_PI}" stroke-width="1.4" stroke-dasharray="5 4" opacity="0.8"/>` +
        `<text x="${w - pr - 2}" y="${py - 4}" font-size="9.5" fill="${C_PI}" text-anchor="end">Pi ${piRef.pp}%</text>` +
        `<line x1="${pl}" y1="${ey}" x2="${w - pr}" y2="${ey}" stroke="${C_COST}" stroke-width="1.2" stroke-dasharray="2 3" opacity="0.65"/>` +
        `<text x="${pl + 3}" y="${ey - 4}" font-size="9.5" fill="${C_COST}">Pi ${Math.round(piRef.ek)}k</text>`;
    }
    rows.forEach((d, i) => {
      const cx = xAt(i), by = yEff(d.ek), pr2 = isFn ? piRef(d) : null;
      const sub = isFn ? `${d.k.replace("_large", "L").replace("_30", "")}·${d.p}/${d.t}` : `${d.p}/${d.t}·${d.r}r`;
      const tip = `${d.l}\nPass@1: ${d.p}/${d.t} (${d.pp}%)\n计费: ${d.ek}k | 缓存: ${d.cp}%\n轮次: ${d.r} | 耗时: ${d.w}s` + (pr2 ? `\nPi: ${pr2.p}/${pr2.t} (${pr2.pp}%) · ${pr2.ek}k` : "");
      out += `<g><title>${e(tip)}</title><rect x="${cx - bw / 2}" y="${by}" width="${bw}" height="${Math.max(2, pt + ch - by)}" rx="4" fill="${C_COST}" opacity="0.26" stroke="${C_COST}"/>` +
        `<text x="${cx}" y="${pt + ch + 16}" font-size="9.5" font-weight="600" fill="var(--ink)" text-anchor="middle">${e(d.s)}</text>` +
        `<text x="${cx}" y="${pt + ch + 28}" font-size="8.5" fill="${C_MUTED}" text-anchor="middle">${e(sub)}</text></g>`;
    });
    if (isFn) {
      const pRefs = rows.map((d, i) => [xAt(i), piRef(d)]).filter(([, p]) => p);
      if (pRefs.length) {
        out += `<polyline points="${pRefs.map(([x, p]) => `${x},${yPct(p.pp)}`).join(" ")}" fill="none" stroke="${C_PI}" stroke-width="1.6" stroke-dasharray="5 3" opacity="0.85"/>`;
        pRefs.forEach(([x, p]) => { out += `<circle cx="${x}" cy="${yPct(p.pp)}" r="3.2" fill="#fff" stroke="${C_PI}" stroke-width="1.6"/>`; });
      }
    }
    out += `<polyline points="${rows.map((d, i) => `${xAt(i)},${yPct(d.pp)}`).join(" ")}" fill="none" stroke="${C_SOMA}" stroke-width="2.4" stroke-linejoin="round"/>`;
    if (opts?.showCache) out += `<polyline points="${rows.map((d, i) => `${xAt(i)},${yPct(d.cp)}`).join(" ")}" fill="none" stroke="${C_CACHE}" stroke-width="2" stroke-dasharray="4 2" stroke-linejoin="round"/>`;
    rows.forEach((d, i) => {
      const cx = xAt(i);
      out += `<circle cx="${cx}" cy="${yPct(d.pp)}" r="4" fill="#fff" stroke="${C_SOMA}" stroke-width="2.1"/>` +
        `<text x="${cx}" y="${yPct(d.pp) - 8}" font-size="9" font-weight="700" fill="${C_SOMA}" text-anchor="middle">${d.pp}%</text>`;
      if (opts?.showCache) out += `<circle cx="${cx}" cy="${yPct(d.cp)}" r="3" fill="${C_CACHE}"/>`;
    });
    out += `<text x="${pl}" y="14" font-size="10" fill="${C_SOMA}" font-weight="600">● Pass@1</text>`;
    let lx = pl + 68;
    if (opts?.showCache) { out += `<text x="${lx}" y="14" font-size="10" fill="${C_CACHE}" font-weight="600">● 缓存%</text>`; lx += 58; }
    out += `<text x="${lx}" y="14" font-size="10" fill="${C_COST}" font-weight="600">▮ 计费(k)</text>`;
    if (piRef) out += `<text x="${lx + 68}" y="14" font-size="10" fill="${C_PI}" font-weight="600">-- Pi 参照</text>`;
    return svgShell(w, h, out, opts?.title || "迭代趋势图");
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
      out += `<text x="${cx}" y="${pt + ch + 16}" font-size="9.5" font-weight="600" fill="var(--ink)" text-anchor="middle">${e(d.lbl)}</text>`;
      out += `<text x="${cx}" y="${pt + ch + 28}" font-size="8.5" fill="${C_MUTED}" text-anchor="middle">${e(d.sw)}</text>`;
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
      const v = Math.round((maxV * g) / 4), y = pt + ch - (v / maxV) * ch;
      out += `<line x1="${pl}" y1="${y}" x2="${w - pr}" y2="${y}" stroke="${C_GRID}" stroke-dasharray="${g ? "3 3" : ""}"/><text x="${pl - 6}" y="${y + 4}" font-size="10" fill="${C_MUTED}" text-anchor="end">${v}</text>`;
    }
    keys.forEach(([, lbl, col], idx) => { out += `<text x="${pl + idx * 102}" y="14" font-size="10" font-weight="600" fill="${col}">▮ ${e(lbl)}</text>`; });
    toolEvo.forEach((r, gi) => {
      const gx = pl + gi * gStep + gStep / 2 - (keys.length * bw) / 2;
      keys.forEach(([k, lbl, col], ki) => {
        const val = r[k] || 0, y = pt + ch - (val / maxV) * ch, x = gx + ki * bw;
        out += `<rect x="${x}" y="${y}" width="${bw - 2}" height="${Math.max(1, pt + ch - y)}" rx="2" fill="${col}"><title>${e(r.w + " " + lbl + ": " + val)}</title></rect>`;
        if (val > 0) out += `<text x="${x + (bw - 2) / 2}" y="${y - 3}" font-size="8.5" fill="${col}" text-anchor="middle">${val}</text>`;
      });
      out += `<text x="${pl + gi * gStep + gStep / 2}" y="${pt + ch + 18}" font-size="9.5" font-weight="600" fill="var(--ink)" text-anchor="middle">${e(r.w)}</text>`;
    });
    return svgShell(w, h, out, "大仓工具调用画像演进");
  }
  function renderTable(allRows) {
    const list = allRows.filter(r => curSuite === "all" || (curSuite === "v5" ? r.k.startsWith("v5_") : curSuite === "v4" ? r.k.startsWith("v4_") : r.k === curSuite));
    if (sortKey) list.sort((a, b) => (typeof a[sortKey] === "number" && typeof b[sortKey] === "number" ? a[sortKey] - b[sortKey] : String(a[sortKey] ?? "").localeCompare(String(b[sortKey] ?? ""), "zh-Hans-CN")) * sortDir);
    const cols = [["l", "版本"], ["k", "套件"], ["pp", "Pass@1"], ["ek", "计费(k)"], ["cp", "缓存%"], ["r", "轮次"], ["w", "耗时(s)"], ["f", "错"], ["n", "说明"]];
    const arrow = k => (sortKey === k ? (sortDir === 1 ? " ▲" : " ▼") : "");
    const hiSet = new Set(["W14.3", "W14.2", "W14", "W12.1", "W11-R100"]);
    return `<div class="table-wrap" style="overflow-x:auto"><table class="tbl"><thead><tr>${cols.map(([k, lbl]) => `<th data-csort="${k}" style="cursor:pointer;white-space:nowrap">${e(lbl)}${arrow(k)}</th>`).join("")}</tr></thead><tbody>${list.map(r => `<tr${hiSet.has(r.s) ? ' style="background:rgba(11,122,108,0.06)"' : r.pi === 1 ? ' class="muted"' : ""}><td><strong>${e(r.l)}</strong></td><td><span class="badge muted">${e(r.k)}</span></td><td class="num"><strong>${r.p}/${r.t}</strong> (${r.pp}%)</td><td class="num">${r.ek.toLocaleString()}k</td><td class="num">${r.cp}%</td><td class="num">${r.r}</td><td class="num">${r.w}s</td><td class="num">${r.f === null ? "—" : r.f}</td><td class="small">${e(r.n)}</td></tr>`).join("")}</tbody></table></div>`;
  }
  function unpackRows(raw) {
    return Array.isArray(raw) ? raw.map(a => Array.isArray(a) ? ({ l: a[0], s: a[1], k: a[2], p: a[3], t: a[4], pp: a[4] ? Math.round(a[3] / a[4] * 1000) / 10 : 0, ek: a[5], cp: a[6], r: a[7], w: a[8], f: a[9], pi: a[10], n: a[11] || "" }) : a) : [];
  }
  function derive(s) {
    const rows = unpackRows(s.allRows);
    const byS = (k, role) => rows.filter(x => x.k === k && x.pi === role);
    const piOf = k => byS(k, 1).at(-1) || null;
    const order = [["v3", "v3 30t"], ["v4_30", "v4_30"], ["v4_large", "v4L 12t"], ["v5_30", "v5_30"], ["v5_large", "v5L 16t"], ["v6_30", "v6_30"], ["v6_large", "v6L 16t"], ["v7_30", "v7_30"], ["v7_large", "v7L 16t"], ["v8_30", "v8_30"], ["v8_large", "v8L 16t"]];
    const crossSuite = order.map(([k, lbl]) => {
      const sl = byS(k, 0), pr = piOf(k);
      if (!sl.length || !pr) return null;
      const sr = k === "v4_large" ? (sl.find(x => String(x.l).includes("Minimal4")) || sl.at(-1)) : sl.at(-1);
      return { k, lbl, sw: sr.s, sp: sr.p, t: sr.t, spp: sr.pp, sek: sr.ek, sr: sr.r, pp: pr.p, ppp: pr.pp, pek: pr.ek, pr: pr.r };
    }).filter(Boolean);
    return { rows, piOf, allLarge: rows.filter(x => !x.pi && x.k.endsWith("_large")), allSmall: rows.filter(x => !x.pi && (x.k === "v2" || x.k === "v3" || x.k.endsWith("_30"))), v8L: byS("v8_large", 0), v8LPi: piOf("v8_large"), v830: byS("v8_30", 0), v830Pi: piOf("v8_30"), v7L: byS("v7_large", 0), v7LPi: piOf("v7_large"), v730: byS("v7_30", 0), v730Pi: piOf("v7_30"), v6L: byS("v6_large", 0), v6LPi: piOf("v6_large"), v630: byS("v6_30", 0), v630Pi: piOf("v6_30"), v2: byS("v2", 0), v2Pi: piOf("v2"), crossSuite };
  }
  function render(requestedView) {
    const root = $("tab-client-charts");
    if (!root) return;
    if (requestedView) curView = requestedView;
    const s = series();
    if (!s) { root.innerHTML = `<section class="card"><div class="empty-state">请运行 <code>sync_soma_excel.py --build</code></div></section>`; return; }
    const dv = derive(s), k = s.kpis || {}, v46 = k.v6_46 || {}, vl = k.v6_large || {}, v30 = k.v6_30 || {}, cum = k.cum || {};
    const kpiHtml = `<div class="kpi-grid">` +
      `<div class="kpi-card"><div class="kpi-label">最新 46 题总榜</div><div class="kpi-value num">${e(v46.sp)}/${e(v46.t)}</div><div class="small muted">Pi ${e(v46.pp)}/${e(v46.t)}·${e(s.latestWave)}</div></div>` +
      `<div class="kpi-card"><div class="kpi-label">大仓 16 题(${e(vl.w)})</div><div class="kpi-value num">${e(vl.sp)}/${e(vl.t)}</div><div class="small muted">缓存 ${e(vl.cp)}%·${e(vl.ek)}k·Pi ${e(vl.pp)}/${e(vl.t)}</div></div>` +
      `<div class="kpi-card"><div class="kpi-label">小仓 30 题(${e(v30.w)})</div><div class="kpi-value num">${e(v30.sp)}/${e(v30.t)}</div><div class="small muted">${e(v30.ek)}k vs Pi ${e(v30.pek)}k(${e(v30.pp)}/${e(v30.t)})</div></div>` +
      `<div class="kpi-card"><div class="kpi-label">累计(${e(cum.t)}题)</div><div class="kpi-value num">${e(cum.sp)}/${e(cum.t)}</div><div class="small muted">Pi ${e(cum.pp)}/${e(cum.t)}·${e(s.updatedAt)}</div></div></div>`;
    const views = [["all", "全部总览"], ["large", "大仓全演进"], ["small", "小仓全演进"], ["cross", `跨套件 ${e(cum.t || 256)} 题`], ["v8", "v8"], ["v7", "v7"], ["v6", "v6"], ["v2", "v2"]];
    const subHtml = `<div class="subtabs" role="tablist" aria-label="迭代图表视图">${views.map(([id, lbl]) => `<button type="button" role="tab" class="subtab${curView === id ? " active" : ""}" aria-selected="${curView === id}" data-cview="${id}">${e(lbl)}</button>`).join("")}</div>`;
    const card = (h, p, b) => `<section class="card mt-16"><div class="card-head"><div><h2>${h}</h2><p>${p}</p></div></div><div style="overflow-x:auto">${b}</div></section>`;
    const cards = [], piFn = d => dv.piOf(d.k);
    if (curView === "all" || curView === "large") cards.push(card("大仓全版本演进（W8.8 → W14.3 · v4L → v8L）", `${dv.allLarge.length} 代大仓：Pass@1、缓存、计费 Token 与同套件 Pi 虚线`, renderComboChart(dv.allLarge, piFn, { showCache: true, title: "大仓全版本演进" })));
    if (curView === "all" || curView === "small") cards.push(card("小仓全版本演进（W4 → W14.3 · v2 → v8_30）", `${dv.allSmall.length} 代小仓：Pass@1、缓存、计费 Token 与同套件 Pi 虚线`, renderComboChart(dv.allSmall, piFn, { showCache: true, title: "小仓全版本演进" })));
    if (curView === "all" || curView === "cross") {
      cards.push(card("跨套件盲测 Pass@1（v3 → v8_large）", `Soma 代表版 vs Pi 1.10.0（${dv.crossSuite.length} 批零重叠题集）`, renderCrossSuiteChart(dv.crossSuite)));
      cards.push(card("大仓工具画像演进（W10 → W14.3）", "edit 178→64(-64%)，W14.3 edits[] 100%(64/64)，cmd 290→99~108", renderToolEvoChart(s.toolEvo)));
    }
    if (curView === "v8") {
      cards.push(card("v8_large（W14.2 → W14.3）", "Pass@1、缓存与计费（虚线 Pi）", renderComboChart(dv.v8L, dv.v8LPi, { showCache: true, title: "v8_large" })));
      cards.push(card("v8_30（W14.2 → W14.3）", "W14.2 1,184.6k(-38%)；W14.3 零 exit!=0", renderComboChart(dv.v830, dv.v830Pi, { showCache: true, title: "v8_30" })));
    }
    if (curView === "v7") {
      cards.push(card("v7_large（W12.2 → W14）", "W14 12/16 · 781.1k(-31.2%) · 工具错 5", renderComboChart(dv.v7L, dv.v7LPi, { showCache: true, title: "v7_large" })));
      cards.push(card("v7_30（W12.2 → W14）", "W14 26/30(86.7%) · 1,468.0k 反超 Pi", renderComboChart(dv.v730, dv.v730Pi, { showCache: true, title: "v7_30" })));
    }
    if (curView === "v6") {
      cards.push(card("v6_large（W10 → W12.1）", "Pass@1、缓存与计费", renderComboChart(dv.v6L, dv.v6LPi, { showCache: true, title: "v6_large" })));
      cards.push(card("v6_30（W10 → W11-R100）", "W11-R100 28/30 · 965.9k", renderComboChart(dv.v630, dv.v630Pi, { showCache: true, title: "v6_30" })));
    }
    if (curView === "v2") cards.push(card("v2 早期演进（W4 → W8.6）", "10 轮 Pass@1 与计费（Pi 25/30）", renderComboChart(dv.v2, dv.v2Pi, { showCache: false, title: "v2 演进" })));
    const pills = ["all", "v8_large", "v8_30", "v7_large", "v7_30", "v6_large", "v6_30", "v5", "v4", "v3", "v2", "smoke"];
    const archiveHtml = card(`全量明细档案（${e(s.source || "Excel")}）`, "筛选套件或点击表头排序", `<div class="chips" style="margin-bottom:10px">${pills.map(id => `<button type="button" class="chip${curSuite === id ? " active" : ""}" data-csuite="${id}">${id === "all" ? "全部" : id === "smoke" ? "冒烟" : id}</button>`).join("")}</div>${renderTable(dv.rows)}`);
    root.innerHTML = `<header class="page-head"><div><h1>客户端 · Axon Soma 迭代数据图</h1><p>数据源 <code>${e(s.source || "Excel")}</code> · ${e(s.updatedAt || "—")}</p></div><div class="page-actions"><button type="button" class="btn btn-line btn-sm" data-copy="python scripts/dashboard/sync_soma_excel.py --build">复制同步命令</button></div></header>${kpiHtml}<div class="mt-16">${subHtml}</div>${cards.join("")}${archiveHtml}`;
    root.onclick = ev => {
      const b = ev.target.closest("button, th");
      if (!b) return;
      if (b.dataset.cview) curView = b.dataset.cview;
      else if (b.dataset.csuite) curSuite = b.dataset.csuite;
      else if (b.dataset.csort) { sortDir = sortKey === b.dataset.csort ? -sortDir : -1; sortKey = b.dataset.csort; }
      else return;
      render(curView);
    };
  }
  registerTab("client-charts", { render, onLive() { if (state.route?.panel === "client-charts") render(curView); } });
})();
