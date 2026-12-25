(() => {
  const tabs = { layers: '全仓六层全景', pipeline: 'v4.1 Mission 链路', dag: '17 Crate 依赖拓扑 (DAG)', compare: '演进对照 & 历史蓝图' };
  const teal = '#0b7a6c', blue = '#2457cf', gray = '#8092a8', amber = '#bd790d';
  const e = value => esc(String(value ?? ''));
  const list = value => Array.isArray(value) ? value : value ? [value] : [];
  const num = value => Number(value || 0).toLocaleString('en-US');
  const bullets = values => `<ul>${list(values).map(v => `<li>${e(v)}</li>`).join('')}</ul>`;
  const button = (action, key, label, active = false) => `<button type="button" class="btn chip${active ? ' active' : ''}" data-${action}="${e(key)}" aria-pressed="${active}">${e(label)}</button>`;
  const command = c => `<div class="verify-cmd"><code style="overflow-wrap:anywhere">${e(c.verifyCmd)}</code> ${button('verify', c.name, '复制命令')}</div>`;
  const acf = c => /acf|axon-client-foundation/i.test(c.workspace);
  const links = (label, names) => `<div><strong>${label}</strong> ${list(names).map(n => button('jump', n, n)).join(' ') || '—'}</div>`;
  const relations = c => links('上游依赖', c.deps) + links('下游调用方', c.dependents);
  const edge = (path, color = gray, dashed = false) => `<path d="${path}" stroke="${color}" stroke-width="1.7" fill="none" ${dashed ? 'stroke-dasharray="6 4"' : ''} marker-end="url(#arch-${color.slice(1)})"/>`;
  const label = (x, y, text) => `<text x="${x}" y="${y}" font-size="13" font-weight="700" fill="currentColor">${e(text)}</text>`;
  function svg(width, height, body, title) {
    const markers = [gray, teal, blue, amber].map(color => `<marker id="arch-${color.slice(1)}" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0 0L6 3L0 6Z" fill="${color}"/></marker>`).join('');
    return `<svg viewBox="0 0 ${width} ${height}" style="width:100%;min-width:720px;display:block" aria-label="${e(title)}"><defs>${markers}</defs>${body}</svg>`;
  }
  function node(n, selected, color, dim = false) {
    const { x, y, w, h } = n, cx = x + w / 2, cy = y + h / 2;
    const text = (value, offset, size) => {
      const units = Array.from(String(value)).reduce((sum, ch) => sum + (ch.charCodeAt(0) > 255 ? 1 : .59), 0);
      return `<text x="${cx}" y="${cy + offset}" font-size="${Math.min(size, (w - 12) / units)}" font-weight="${size === 13 ? 650 : 400}">${e(value)}</text>`;
    };
    return `<g class="svg-node ${e(n.tone)}${selected ? ' selected' : ''}" data-node="${e(n.id)}" tabindex="0" role="button" aria-pressed="${selected}" aria-label="${e(n.title)}" style="cursor:pointer;opacity:${dim ? '.42' : '1'}" text-anchor="middle" fill="#192f46">
      <title>${e(n.desc || n.title)}</title><rect x="${x}" y="${y}" width="${w}" height="${h}" rx="9" fill="${selected ? '#e5efff' : color === teal ? '#e6f7f2' : '#fff'}" stroke="${selected ? blue : color || gray}" stroke-width="${selected || color ? 2.5 : 1.2}"/>
      ${text(n.title, n.sub ? -3 : 5, 13)}${n.sub ? text(n.sub, 14, 11) : ''}</g>`;
  }
  function layers(data, selected) {
    const width = Math.max(900, ...data.flatMap(l => l.nodes.map(n => n.x + n.w + 16)));
    const body = data.map(l => `<rect x="3" y="${l.y}" width="${width - 6}" height="${l.h}" rx="12" fill="${e(l.color)}" stroke="${e(l.stroke)}"/>
      ${label(15, l.y + 21, l.title)}${l.nodes.map(n => {
        const pad = n.x < 150 ? 27 : 9;
        return node({ ...n, y: l.y + pad, h: l.h - pad - 8 }, n === selected);
      }).join('')}`).join('');
    return svg(width, Math.max(...data.map(l => l.y + l.h)) + 8, body, tabs.layers);
  }
  function pipeline(nodes, selected) {
    const width = Math.max(...nodes.map(n => n.x + n.w)) + 24;
    const rows = [];
    for (const n of [...nodes].sort((a, b) => a.y - b.y || a.x - b.x)) {
      const row = rows.find(r => Math.abs(r[0].y - n.y) < 16);
      if (row) row.push(n); else rows.push([n]);
    }
    let body = label(130, 24, 'Stage 1') + label(130, 199, 'Stage 2') + label(130, 366, 'Stage 3');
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
    body += edge('M78 212V170Q78 152 96 152H395Q438 152 460 118', amber, true);
    return svg(width, Math.max(...nodes.map(n => n.y + n.h)) + 20, body + nodes.map(n => node(n, n === selected)).join(''), tabs.pipeline);
  }
  function dag(crates, selected) {
    const main = crates.filter(c => !acf(c)), foundation = crates.filter(acf);
    const tiers = [...new Set(main.map(c => c.tier))].sort((a, b) => String(a).localeCompare(String(b), 'en', { numeric: true }));
    const boxes = new Map();
    let body = label(20, 26, '主 Workspace · 12') + label(748, 26, 'axon-client-foundation · 5');
    function place(c, x, row, w) {
      boxes.set(c.name, { id: c.name, title: c.name, sub: `${num(c.prodLines)} 行 · ${c.tests} tests`, x, y: 55 + row * 109, w, h: 58 });
    }
    tiers.forEach((tier, i) => {
      const group = main.filter(c => c.tier === tier), step = 700 / group.length;
      group.forEach((c, j) => place(c, 16 + j * step, i, step - 16));
    });
    foundation.forEach((c, i) => place(c, 748, i, 232));
    let active = '';
    for (const c of crates) for (const dep of list(c.deps)) {
      const a = boxes.get(c.name), b = boxes.get(dep);
      if (!a || !b) continue;
      const color = c === selected ? teal : dep === selected.name ? blue : gray;
      const dir = b.y >= a.y ? 1 : -1;
      const x = a.x + a.w / 2, y = a.y + (dir > 0 ? a.h : 0);
      const tx = b.x + b.w / 2, ty = b.y + (dir > 0 ? 0 : b.h);
      const path = a.y === b.y ? `M${x} ${y}v19H${tx}v-19` : Math.abs(a.y - b.y) === 109 ? `M${x} ${y}L${tx} ${ty}` : `M${x} ${y}v${dir * 18}H728V${ty - dir * 18}H${tx}V${ty}`;
      if (color === gray) body += `<g opacity=".25">${edge(path)}</g>`; else active += edge(path, color);
    }
    return svg(996, 55 + 109 * Math.max(tiers.length, foundation.length), body + active + crates.map(c => {
      const color = list(selected.deps).includes(c.name) ? teal : list(selected.dependents).includes(c.name) ? blue : null;
      return node(boxes.get(c.name), c === selected, color, !color && c !== selected);
    }).join(''), tabs.dag);
  }
  function compare(data) {
    return `<section class="card" style="overflow:auto"><table><thead><tr><th>维度</th><th>早期目标架构</th><th>v4.1 当前实装</th><th>状态</th></tr></thead><tbody>
      ${data.evolutionCompare.map(r => `<tr><th>${e(r.dim)}</th><td>${e(r.legacy)}</td><td>${e(r.v41)}</td><td>${e(r.status)}</td></tr>`).join('')}</tbody></table></section>
      <section class="card"><h3>历史蓝图</h3><p>早期目标蓝图已与主仪表盘解耦，按需打开，让主页面更轻、加载更快。</p>
      <a class="btn btn-primary" href="./Axon-Target-Blueprint-Legacy.html" target="_blank" rel="noopener">在新标签打开早期 1.25 MB 目标蓝图 ↗</a></section>`;
  }
  function inspector(n, crates) {
    const owners = n.name ? [n] : crates.filter(c => list(n.crate).some(ref => String(ref).split(/[^\w-]+/).includes(c.name)));
    return `<aside class="inspector" aria-live="polite"><h3>${e(n.title || n.name)}</h3><p>${e(n.desc || n.role)}</p>
      ${list(n.paths).map(p => `<div><code>${e(p)}</code></div>`).join('')}
      ${owners.map(c => `<h4>${button('jump', c.name, c.name)} · ${e(c.health)}</h4><p>${num(c.prodLines)} 行生产代码 · ${num(c.tests)} 测试 · unsafe ${c.unsafeCount} · unwrap ${c.unwrapCount}</p>
        <strong>不变量</strong>${bullets(c.invariants)}${relations(c)}${command(c)}`).join('') || e(n.crate)}</aside>`;
  }
  function crateCard(c) {
    return `<details class="crate-item"><summary><strong>${e(c.name)}</strong> · ${e(c.layer)} · ${e(c.health)}<p>${e(c.role)}</p>${num(c.prodLines)} 行 · ${c.tests} 测试 · ${e(list(c.badges).join(' / '))}</summary>
      ${relations(c)}<h4>核心模块</h4>${list(c.topModules).map(m => `<p><code>${e(m.name)}</code> · ${num(m.lines)} 行<br>${e(m.role)}</p>`).join('')}
      ${bullets(c.invariants)}${command(c)}</details>`;
  }
  function render(requested) {
    const root = document.getElementById('tab-architecture'), data = APP.architecture;
    const { crates, totals: t, interfaces } = data;
    const find = selector => root.querySelector(selector);
    let tab = Object.keys(tabs).includes(requested) ? requested : 'layers', filter = 0;
    const filters = ['全部 17', '主 Workspace 12', 'ACF 底座 5', '形式化/裁判保护', 'FFI/隔离边界'];
    const subtitle = `${data.describe} · commit ${data.commit} · Cargo manifest · ${data.edition} · ${t.crates} crates · ${num(t.prodLines)} 行生产代码`;
    root.innerHTML = `<header class="page-head"><div><h1>Axon Rust 架构全景</h1><p>${e(subtitle)}</p></div><div>${button('summary', 'copy', '复制架构摘要')} <a class="btn" href="#quality:overview" data-go-sub="quality:overview">健康评估</a></div></header>
      <nav class="subtabs"></nav><div data-stage></div>
      <section class="card card-flush"><div class="card-head"><h2>17 Crate 与核心模块清单</h2><div data-filters></div><input type="search" aria-label="搜索 Crate 与核心模块" placeholder="搜索 Crate、职责、模块"></div><div class="crate-grid"></div></section>
      <div class="grid-2"><section class="card"><h2>对外接口面</h2><div data-switch></div><div class="iface-scroll"></div></section>
      <section class="card"><h2>隔离、状态与存储边界</h2>${data.storage.map(s => `<div><strong>${e(s.title)}</strong> <span class="badge ${e(s.tone)}">${e(s.tag)}</span><p>${e(s.desc)}</p></div>`).join('')}</section></div>
      <section class="card"><h2>四层验证金字塔与诚实边界</h2><div class="grid-4">${data.verification.map(v => `<div><h3>${e(v.layer)}</h3><strong>${e(v.scope)}</strong><p>${e(v.detail)}</p></div>`).join('')}</div>
      <div class="grid-3">${Object.entries({live:'已落地', paused:'已暂停', deferred:'已延后'}).map(([k, title]) => `<div class="bound-box ${k}"><h3>${title}</h3>${bullets(data.boundaries[k])}</div>`).join('')}</div></section>`;
    function stage(id) {
      find('.subtabs').innerHTML = Object.entries(tabs).map(([key, title]) => button('view', key, title, key === tab)).join('');
      const target = find('[data-stage]');
      if (tab === 'compare') { target.innerHTML = compare(data); return; }
      const nodes = tab === 'dag' ? crates : tab === 'layers' ? data.layers.flatMap(l => l.nodes) : data.pipeline;
      const selected = nodes.find(n => String(n.id ?? n.name) === id) || nodes[0];
      const chart = tab === 'dag' ? dag(crates, selected) : tab === 'pipeline' ? pipeline(nodes, selected) : layers(data.layers, selected);
      const legend = tab === 'dag' ? `箭头：调用方 → 依赖 · <span style="color:${teal}">上游依赖</span> · <span style="color:${blue}">下游调用方</span>` : tab === 'pipeline' ? '实线：主链路 · 琥珀色虚线：结果分类器 → DirectFastPathGate' : '选择节点查看职责、路径与验证命令';
      target.innerHTML = `<section class="card card-flush"><div class="arch-body"><div class="svg-stage" style="overflow:auto">${chart}</div>${inspector(selected, crates)}</div><div class="legend">${legend}</div></section>`;
    }
    function inventory() {
      const query = find('input').value.trim().toLowerCase();
      find('[data-filters]').innerHTML = filters.map((title, i) => button('filter', i, title, i === filter)).join('');
      find('.crate-grid').innerHTML = crates.filter(c => {
        const text = [c.name, c.layer, c.role, ...list(c.badges)].join(' ');
        const match = [true, !acf(c), acf(c), /形式化|裁判|formal|judge|proof/i.test(text), /ffi|隔离|边界|isolation|sandbox/i.test(text)];
        return match[filter] && [text, ...list(c.topModules).map(m => `${m.name} ${m.role}`)].join(' ').toLowerCase().includes(query);
      }).map(crateCard).join('') || '<p>无匹配的 Crate</p>';
    }
    function showInterfaces(key) {
      find('[data-switch]').innerHTML = Object.entries({mcp:'MCP', http:'HTTP/SSE', cli:'CLI'}).map(([k, title]) => button('iface', k, `${title} (${interfaces[k].length})`, k === key)).join('');
      find('.iface-scroll').innerHTML = interfaces[key].map(i => `<div class="iface-row"><code>${e(i.name || `${i.method} ${i.path}`)}</code> ${e(i.group)}<p>${e(i.desc)}</p><small>${e(i.src || (i.name && i.path))}</small></div>`).join('');
    }
    root.onclick = event => {
      const el = event.target.closest('button, .svg-node');
      if (!el) return;
      const d = el.dataset;
      if (d.view) { tab = d.view; stage(); }
      else if (d.node != null) { stage(d.node); find('.svg-node.selected').focus({preventScroll:true}); }
      else if (d.jump) { tab = 'dag'; stage(d.jump); find('[data-stage]').scrollIntoView({block:'start'}); }
      else if (d.verify) copyText(crates.find(c => c.name === d.verify).verifyCmd, el);
      else if (d.summary) copyText(`Axon Rust 架构全景\n${subtitle}\n${data.unsafePolicy}\n${crates.map(c => `${c.name}: ${c.role}`).join('\n')}`, el);
      else if (d.filter != null) { filter = Number(d.filter); inventory(); }
      else if (d.iface) showInterfaces(d.iface);
    };
    root.onkeydown = event => {
      const el = event.target.closest('.svg-node');
      if (el && ['Enter', ' '].includes(event.key)) {
        event.preventDefault();
        el.dispatchEvent(new MouseEvent('click', { bubbles: true }));
      }
    };
    find('input').oninput = inventory;
    stage(); inventory(); showInterfaces('mcp');
  }
  registerTab('architecture', render);
})();
