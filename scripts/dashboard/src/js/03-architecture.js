/* 03-architecture.js — Dedicated Pure Engine Core Architecture (axon-rs) */
(() => {
  const teal = "#0b7a6c", blue = "#1e4fd6", gray = "#8092a8", amber = "#bd790d";
  const e = value => esc(String(value ?? ""));
  const list = value => Array.isArray(value) ? value : value ? [value] : [];
  const num = value => Number(value || 0).toLocaleString("en-US");
  const bullets = values => `<ul>${list(values).map(v => `<li>${e(v)}</li>`).join("")}</ul>`;
  const button = (action, key, label, active = false) => `<button type="button" class="chip${active ? " active" : ""}" data-${action}="${e(key)}" aria-pressed="${active}">${e(label)}</button>`;
  const command = c => `<div class="verify-cmd"><code>${e(c.verifyCmd)}</code><button type="button" class="btn xs" data-verify="${e(c.name)}">复制</button></div>`;
  const links = (label, names) => `<div><strong>${label}：</strong> ${list(names).map(n => button("jump", n, n)).join(" ") || "—"}</div>`;
  const relations = c => links("上游依赖", c.deps) + `<div style="margin-top:4px">${links("下游调用方", c.dependents)}</div>`;
  const edge = (path, color = gray, dashed = false) => `<path d="${path}" stroke="${color}" stroke-width="1.7" fill="none" ${dashed ? 'stroke-dasharray="6 4"' : ""} marker-end="url(#arch-${color.slice(1)})"/>`;
  const label = (x, y, text) => `<text x="${x}" y="${y}" font-size="13" font-weight="700" fill="currentColor">${e(text)}</text>`;

  function svg(width, height, body, title) {
    const markers = [gray, teal, blue, amber].map(color => `<marker id="arch-${color.slice(1)}" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0 0L6 3L0 6Z" fill="${color}"/></marker>`).join("");
    return `<svg viewBox="0 0 ${width} ${height}" style="width:100%;min-width:720px;display:block" aria-label="${e(title)}"><defs>${markers}</defs>${body}</svg>`;
  }

  function node(n, selected, color, dim = false) {
    const { x, y, w, h } = n, cx = x + w / 2, cy = y + h / 2;
    const text = (value, offset, size) => {
      const units = Array.from(String(value)).reduce((sum, ch) => sum + (ch.charCodeAt(0) > 255 ? 1 : 0.59), 0);
      return `<text x="${cx}" y="${cy + offset}" font-size="${Math.min(size, (w - 12) / Math.max(1, units))}" font-weight="${size === 13 ? 650 : 400}">${e(value)}</text>`;
    };
    return `<g class="svg-node ${e(n.tone)}${selected ? " selected" : ""}" data-node="${e(n.id)}" tabindex="0" role="button" aria-pressed="${selected}" aria-label="${e(n.title)}" style="cursor:pointer;opacity:${dim ? ".36" : "1"}" text-anchor="middle" fill="#162b44">
      <title>${e(n.desc || n.title)}</title><rect x="${x}" y="${y}" width="${w}" height="${h}" rx="9" fill="${selected ? "#eaf1ff" : color === teal ? "#e6f7f2" : "#fff"}" stroke="${selected ? blue : color || gray}" stroke-width="${selected || color ? 2.4 : 1.2}"/>
      ${text(n.title, n.sub ? -3 : 5, 13)}${n.sub ? text(n.sub, 14, 11) : ""}</g>`;
  }

  function layers(data, selected, title) {
    const width = Math.max(900, ...data.flatMap(l => l.nodes.map(n => n.x + n.w + 16)));
    const body = data.map(l => `<rect x="3" y="${l.y}" width="${width - 6}" height="${l.h}" rx="12" fill="${e(l.color)}" stroke="${e(l.stroke)}"/>
      ${label(15, l.y + 21, l.title)}${l.nodes.map(n => {
        const pad = n.x < 150 ? 27 : 9;
        return node({ ...n, y: l.y + pad, h: l.h - pad - 8 }, n === selected);
      }).join("")}`).join("");
    return svg(width, Math.max(...data.map(l => l.y + l.h)) + 8, body, title);
  }

  function pipeline(nodes, selected, title) {
    const width = Math.max(...nodes.map(n => n.x + n.w)) + 24;
    const rows = [];
    for (const n of [...nodes].sort((a, b) => a.y - b.y || a.x - b.x)) {
      const row = rows.find(r => Math.abs(r[0].y - n.y) < 16);
      if (row) row.push(n); else rows.push([n]);
    }
    let body = label(130, 24, "Stage 1 · 接入与脱敏") + label(130, 199, "Stage 2 · 调度与隔离执行") + label(130, 366, "Stage 3 · 验收与账本落盘");
    rows.forEach((row, i) => {
      row.sort((a, b) => a.x - b.x);
      row.forEach((n, j) => {
        const next = row[j + 1];
        if (next) body += edge(`M${n.x + n.w} ${n.y + n.h / 2}L${next.x} ${next.y + next.h / 2}`);
      });
      const end = row[row.length - 1], next = rows[i + 1]?.[0];
      if (next) {
        const mid = next.y - 32;
        body += edge(`M${end.x + end.w / 2} ${end.y + end.h}V${mid}H${next.x + next.w / 2}V${next.y}`);
      }
    });
    body += edge("M78 212V170Q78 152 96 152H395Q438 152 460 118", amber, true);
    return svg(width, Math.max(...nodes.map(n => n.y + n.h)) + 20, body + nodes.map(n => node(n, n === selected)).join(""), title);
  }

  function dag(crates, selected, title) {
    const tiers = [...new Set(crates.map(c => c.tier))].sort((a, b) => String(a).localeCompare(String(b), "en", { numeric: true }));
    const boxes = new Map();
    let body = label(20, 26, `axon-rs 纯引擎依赖拓扑 · ${crates.length} Crates`);
    tiers.forEach((tier, i) => {
      const group = crates.filter(c => c.tier === tier), step = 920 / Math.max(1, group.length);
      group.forEach((c, j) => {
        boxes.set(c.name, { id: c.name, title: c.name, sub: `${num(c.prodLines)} 行 · ${c.tests} tests`, x: 18 + j * step, y: 52 + i * 104, w: step - 16, h: 58 });
      });
    });
    let active = "";
    for (const c of crates) for (const dep of list(c.deps)) {
      const a = boxes.get(c.name), b = boxes.get(dep);
      if (!a || !b) continue;
      const color = c === selected ? teal : dep === selected.name ? blue : gray;
      const dir = b.y >= a.y ? 1 : -1;
      const x = a.x + a.w / 2, y = a.y + (dir > 0 ? a.h : 0);
      const tx = b.x + b.w / 2, ty = b.y + (dir > 0 ? 0 : b.h);
      const path = a.y === b.y ? `M${x} ${y}v18H${tx}v-18` : `M${x} ${y}L${tx} ${ty}`;
      if (color === gray) body += `<g opacity=".24">${edge(path)}</g>`; else active += edge(path, color);
    }
    return svg(956, 56 + 104 * tiers.length, body + active + crates.map(c => {
      const color = list(selected.deps).includes(c.name) ? teal : list(selected.dependents).includes(c.name) ? blue : null;
      return node(boxes.get(c.name), c === selected, color, !color && c !== selected);
    }).join(""), title);
  }

  function compare(data) {
    return `<div class="arch-stack"><section class="card card-flush"><div class="table-wrap"><table class="tbl"><thead><tr><th>架构维度</th><th>早期目标架构</th><th>v4.1 当前纯引擎实装</th><th>状态</th></tr></thead><tbody>
      ${data.evolutionCompare.map(r => `<tr><th>${e(r.dim)}</th><td>${e(r.legacy)}</td><td>${e(r.v41)}</td><td><span class="badge done">${e(r.status)}</span></td></tr>`).join("")}</tbody></table></div></section>
      <section class="card"><div class="card-head"><div><h3>早期历史目标蓝图归档</h3><p>历史蓝图已与三域看板解耦独立存放，保持当前页面轻量清爽。</p></div><a class="btn btn-primary btn-sm" href="./Axon-Target-Blueprint-Legacy.html" target="_blank" rel="noopener">打开早期目标蓝图 ↗</a></div></section></div>`;
  }

  function inspector(n, crates) {
    const owners = n.name ? [n] : crates.filter(c => list(n.crate).some(ref => String(ref).split(/[^\w-]+/).includes(c.name)));
    return `<aside class="inspector" aria-live="polite"><h3>${e(n.title || n.name)}</h3><p class="muted">${e(n.desc || n.role)}</p>
      ${list(n.paths).map(p => `<div><code>${e(p)}</code></div>`).join("")}
      ${owners.map(c => `<div style="padding-top:8px;border-top:1px solid var(--line)"><h4>${button("jump", c.name, c.name)} <span class="badge done">${e(c.health)}</span></h4><p class="small muted" style="margin:5px 0">${num(c.prodLines)} 行生产代码 · ${num(c.tests)} 测试 · unsafe ${c.unsafeCount} · unwrap ${c.unwrapCount}</p>
        ${list(c.invariants).length ? `<strong>形式化/裁判护栏</strong>${bullets(c.invariants)}` : ""}${relations(c)}${command(c)}</div>`).join("") || ""}</aside>`;
  }

  function crateCard(c) {
    return `<details class="crate-item"><summary><div class="row between wrap"><strong>${e(c.name)}</strong><span class="badge done">${e(c.health)}</span></div><div class="small muted">${e(c.layer)}</div><p>${e(c.role)}</p><div class="small mono muted">${num(c.prodLines)} 行 · ${c.tests} 测${list(c.badges).length ? ` · ${e(list(c.badges).join(" / "))}` : ""}</div></summary>
      <div style="padding-top:8px;border-top:1px solid var(--line);display:grid;gap:6px">${relations(c)}<h4>核心热点模块</h4>${list(c.topModules).slice(0, 6).map(m => `<div class="small"><code>${e(m.name)}</code> · ${num(m.lines)} 行 (${e(m.role)})</div>`).join("")}
      ${bullets(c.invariants)}${command(c)}</div></details>`;
  }

  function render(requested) {
    const root = document.getElementById("tab-architecture"), data = APP.architecture;
    const { crates, totals: t, interfaces } = data;
    const totalCrates = t.crates ?? crates.length;
    const tabs = {
      layers: "引擎六层全景",
      pipeline: "v4.1 Mission 链路",
      dag: `${totalCrates} Crate 依赖拓扑 (DAG)`,
      compare: "演进对照 & 历史蓝图"
    };
    const tabKeys = Object.keys(tabs);
    const find = selector => root.querySelector(selector);
    let tab = tabKeys.includes(requested) ? requested : "layers", filter = 0;
    const filters = ["全部 " + totalCrates, "接入与编排", "形式化/裁判保护", "沙箱/隔离边界"];
    const subtitle = `axon-rs · ${data.describe} · commit ${data.commit} · ${data.edition} · ${totalCrates} 纯引擎 Crates · ${num(t.prodLines)} 行生产源码 · ${data.unsafePolicy}`;

    root.innerHTML = `<header class="page-head"><div><h1>引擎核 · Axon Rust 架构全景</h1><p>${e(subtitle)}</p></div><div class="page-actions">${button("summary", "copy", "复制引擎架构摘要")}<button type="button" class="btn sm ghost" data-route="client/arch:boundary">查看与客户端 :4780 边界 →</button></div></header>
      <div class="subtabs" role="tablist" aria-label="引擎架构视图"></div>
      <div class="arch-stack">
        <div data-stage></div>
        <section class="card card-flush"><div class="card-head"><div><h2>${e(totalCrates)} 纯引擎 Crate 与热点模块清单</h2><p>源自 scripts/module_manifest.json 单一事实源</p></div><div class="row wrap"><div class="chips" data-filters></div><input type="search" class="input" style="width:220px" aria-label="搜索引擎 Crate" placeholder="搜索 Crate、职责、模块…"></div></div><div class="crate-grid"></div></section>
        <div class="grid-2">
          <section class="card"><div class="card-head"><h2>引擎对外接口契约 (:4771 &amp; CLI)</h2><div class="chips" data-switch></div></div><div class="iface-scroll"></div></section>
          <section class="card"><div class="card-head"><h2>隔离、状态与 WAL 存储边界</h2></div><div class="stack">${data.storage.map(s => `<div class="purpose-card"><div class="row between wrap"><strong>${e(s.title)}</strong><span class="badge ${e(s.tone)}">${e(s.tag)}</span></div><p style="margin-top:4px">${e(s.desc)}</p></div>`).join("")}</div></section>
        </div>
        <section class="card"><div class="card-head"><div><h2>四层形式化验证金字塔与诚实边界</h2><p>从常规单测到 Kani 有界模型检测与 Lean 4 定理证明</p></div></div><div class="grid-4 mb-16">${data.verification.map(v => `<div class="purpose-card"><h4>${e(v.layer)}</h4><div class="small mono" style="color:var(--d-accent);margin-bottom:4px">${e(v.scope)}</div><p>${e(v.detail)}</p></div>`).join("")}</div>
          <div class="grid-3">${Object.entries({ live: "已落地生效", paused: "已暂停边界", deferred: "已延后规划" }).map(([k, title]) => `<div class="bound-box ${k}"><strong>${title}</strong>${bullets(data.boundaries[k])}</div>`).join("")}</div></section>
      </div>`;

    function stage(id) {
      find(".subtabs").innerHTML = Object.entries(tabs).map(([key, title]) => {
        const active = key === tab;
        return `<button type="button" role="tab" aria-selected="${active}" class="subtab${active ? " active" : ""}" data-view="${e(key)}" tabindex="${active ? 0 : -1}">${e(title)}</button>`;
      }).join("");
      const target = find("[data-stage]");
      if (tab === "compare") { target.innerHTML = compare(data); return; }
      const nodes = tab === "dag" ? crates : tab === "layers" ? data.layers.flatMap(l => l.nodes) : data.pipeline;
      const selected = nodes.find(n => String(n.id ?? n.name) === id) || nodes[0];
      const chart = tab === "dag" ? dag(crates, selected, tabs.dag) : tab === "pipeline" ? pipeline(nodes, selected, tabs.pipeline) : layers(data.layers, selected, tabs.layers);
      const legend = tab === "dag" ? `箭头：调用方 → 依赖 · <span style="color:${teal}">绿色：上游依赖</span> · <span style="color:${blue}">蓝色：下游调用方</span>` : tab === "pipeline" ? "实线：Mission 主执行链路 · 琥珀色虚线：结果分类器 → DirectFastPathGate 快速旁路" : "点击任意架构节点检视所属 Crate、代码规模、形式化不变量与快速验证命令";
      target.innerHTML = `<section class="card card-flush"><div class="arch-body"><div class="svg-stage">${chart}</div>${inspector(selected, crates)}</div><div class="legend">${legend}</div></section>`;
    }

    function inventory() {
      const query = find('input[type="search"]').value.trim().toLowerCase();
      find("[data-filters]").innerHTML = filters.map((title, i) => button("filter", i, title, i === filter)).join("");
      find(".crate-grid").innerHTML = crates.filter(c => {
        const text = [c.name, c.layer, c.role, ...list(c.badges), ...list(c.invariants)].join(" ");
        const match = [
          true,
          /接入|编排|cli|pool|swarm|router/i.test(text),
          /形式化|裁判|kani|lean4|protocol_model_check|referee/i.test(text),
          /ffi|隔离|边界|sandbox|security/i.test(text)
        ];
        return match[filter] && [text, ...list(c.topModules).map(m => `${m.name} ${m.role}`)].join(" ").toLowerCase().includes(query);
      }).map(crateCard).join("") || `<div class="empty-state">无匹配的引擎 Crate</div>`;
    }

    function showInterfaces(key) {
      find("[data-switch]").innerHTML = Object.entries({ mcp: "MCP", http: "HTTP/SSE", cli: "CLI" }).map(([k, title]) => button("iface", k, `${title} (${interfaces[k].length})`, k === key)).join("");
      find(".iface-scroll").innerHTML = interfaces[key].map(i => `<div class="iface-row"><div class="row between wrap"><code>${e(i.name || `${i.method} ${i.path}`)}</code><span class="badge">${e(i.group)}</span></div><p class="small">${e(i.desc)}</p><small class="muted mono">${e(i.src || (i.name && i.path) || "")}</small></div>`).join("");
    }

    root.onclick = event => {
      const el = event.target.closest("button, .svg-node");
      if (!el) return;
      const d = el.dataset;
      if (d.view) { tab = d.view; stage(); }
      else if (d.node != null) { stage(d.node); find(".svg-node.selected")?.focus({ preventScroll: true }); }
      else if (d.jump) { tab = "dag"; stage(d.jump); find("[data-stage]").scrollIntoView({ block: "start" }); }
      else if (d.verify) copyText(crates.find(c => c.name === d.verify)?.verifyCmd || "");
      else if (d.summary) copyText(`Axon Rust 引擎核架构全景\n${subtitle}\n${crates.map(c => `${c.name}: ${c.role}`).join("\n")}`);
      else if (d.filter != null) { filter = Number(d.filter); inventory(); }
      else if (d.iface) showInterfaces(d.iface);
    };

    root.onkeydown = event => {
      const tabEl = event.target.closest('.subtabs [role="tab"]');
      if (tabEl && ["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) {
        event.preventDefault();
        const cur = tabKeys.indexOf(tabEl.dataset.view);
        const next = event.key === "Home" ? 0 : event.key === "End" ? tabKeys.length - 1 : (cur + (event.key === "ArrowRight" ? 1 : -1) + tabKeys.length) % tabKeys.length;
        tab = tabKeys[next];
        stage();
        find(`.subtabs [data-view="${tab}"]`)?.focus();
        return;
      }
      const el = event.target.closest(".svg-node");
      if (el && ["Enter", " "].includes(event.key)) {
        event.preventDefault();
        el.dispatchEvent(new MouseEvent("click", { bubbles: true }));
      }
    };

    find('input[type="search"]').oninput = inventory;
    stage();
    inventory();
    showInterfaces("mcp");
  }

  registerTab("architecture", render);
})();
