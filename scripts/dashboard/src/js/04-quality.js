(() => {
  "use strict";

  const STORAGE_KEY = "axon-ability-history-v1";
  const TONE_COLOR = {
    good: "var(--good, #22c55e)",
    ok: "var(--good, #22c55e)",
    warn: "var(--warn, #f59e0b)",
    bad: "var(--bad, #ef4444)",
    info: "var(--accent, #38bdf8)",
    muted: "var(--muted, #94a3b8)",
  };

  function getQState() {
    if (!state.quality) {
      state.quality = {
        subtab: "overview",
        selectedDim: "",
        radarLayers: { base22: true, prev24: true, peerRef: false, nextGate: false },
        crateSort: { key: "health", dir: "asc" },
        runId: "latest",
        baseline: "prev24",
        abFilter: "all",
        peerFilter: "all",
        peerPick: "",
      };
    }
    return state.quality;
  }

  function safeUrl(raw) {
    if (typeof raw !== "string") return "";
    const trimmed = raw.trim();
    return /^https?:\/\//i.test(trimmed) ? trimmed : "";
  }

  function loadLocalHistory() {
    try {
      const raw = localStorage.getItem(STORAGE_KEY);
      if (!raw) return [];
      const parsed = JSON.parse(raw);
      const list = Array.isArray(parsed)
        ? parsed
        : Array.isArray(parsed?.reviews)
          ? parsed.reviews
          : Array.isArray(parsed?.entries)
            ? parsed.entries
            : [];
      return list.filter((x) => x && typeof x === "object" && x.changes && typeof x.changes === "object");
    } catch {
      return [];
    }
  }

  function saveLocalHistory(list) {
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(list));
      return true;
    } catch {
      toast("无法写入 localStorage");
      return false;
    }
  }

  function getSupersededSet() {
    const raw = APP.abilities?.supersededReviews || [];
    const set = new Set();
    for (const item of raw) {
      if (typeof item === "string") set.add(item);
      else if (item && typeof item.runId === "string") set.add(item.runId);
    }
    return set;
  }

  function computeAbilityModel(targetRunId = "latest") {
    const rubric = APP.abilities?.rubric || [];
    const superseded = getSupersededSet();
    const embedded = (APP.abilities?.embeddedReviews || []).filter(
      (r) => r && (!r.runId || !superseded.has(r.runId))
    );
    const local = loadLocalHistory();

    const timeline = [
      ...embedded.map((r, i) => ({
        id: r.runId || `embedded-${i + 1}`,
        runId: r.runId || `embedded-${i + 1}`,
        kind: "embedded",
        ts: r.time || "",
        note: r.note || "",
        changes: r.changes || {},
      })),
      ...local.map((r, i) => ({
        id: r.id || `local-${i + 1}`,
        runId: r.runId || r.id || `local-${i + 1}`,
        kind: "local",
        ts: r.ts || "",
        note: r.note || "",
        changes: r.changes || {},
      })),
    ];

    const dims = rubric.map((r, idx) => ({
      idx: idx + 1,
      name: r.name,
      rubricScore: Number(r.score) || 0,
      score: Number(r.score) || 0,
      prevScore: Number(r.score) || 0,
      evidence: r.evidence || "",
      next: r.next || "",
      source: "rubric",
      lastRunId: "",
      changedInSelected: false,
      changedFromRubric: false,
    }));
    const byName = new Map(dims.map((d) => [d.name, d]));

    let stopAt = timeline.length - 1;
    if (targetRunId && targetRunId !== "latest") {
      const idx = timeline.findIndex((t) => t.id === targetRunId || t.runId === targetRunId);
      if (idx >= 0) stopAt = idx;
    }

    for (let i = 0; i <= stopAt; i++) {
      const rev = timeline[i];
      const isSelected = targetRunId === "latest" ? i === stopAt : i === stopAt;
      for (const [dimName, ch] of Object.entries(rev.changes || {})) {
        const d = byName.get(dimName);
        if (!d || !ch || typeof ch !== "object") continue;
        d.prevScore = d.score;
        if (ch.score !== undefined && ch.score !== null && !Number.isNaN(Number(ch.score))) {
          d.score = Number(ch.score);
        }
        if (typeof ch.evidence === "string" && ch.evidence.trim()) {
          d.evidence = ch.evidence;
        }
        if (typeof ch.next === "string" && ch.next.trim()) {
          d.next = ch.next;
        }
        d.source = rev.kind;
        d.lastRunId = rev.runId;
        d.changedFromRubric = d.score !== d.rubricScore || d.evidence !== (rubric[d.idx - 1]?.evidence || "");
        if (isSelected) d.changedInSelected = true;
      }
    }

    const total = dims.reduce((acc, d) => acc + d.score, 0);
    const max = dims.length * 10;
    return { dims, byName, total, max, timeline, localCount: local.length };
  }

  function scoreTone(score) {
    if (score >= 8) return "good";
    if (score >= 6) return "info";
    if (score >= 5) return "warn";
    return "bad";
  }

  function fmtWeight(w) {
    if (typeof w === "string") return w;
    const n = Number(w);
    if (Number.isNaN(n)) return "";
    return n <= 1 ? `${Math.round(n * 100)}%` : `${n}%`;
  }

  function fmtDelta(delta) {
    if (delta === null || delta === undefined || Number.isNaN(delta)) return `<span class="muted">—</span>`;
    const rounded = Math.round(delta * 10) / 10;
    if (rounded > 0) return `<span class="tone-good">+${rounded}</span>`;
    if (rounded < 0) return `<span class="tone-bad">${rounded}</span>`;
    return `<span class="muted">0</span>`;
  }

  function getBaselineValue(dim, baselineKey) {
    const b = APP.health?.baselines || {};
    const toFinite = (val) => {
      if (val == null || (typeof val === "string" && !val.trim())) return null;
      const n = Number(val);
      return Number.isFinite(n) ? n : null;
    };
    if (baselineKey === "rubric") return toFinite(dim.rubricScore);
    if (baselineKey === "peerRef") {
      const ref = b.peerRef?.[dim.name];
      return Array.isArray(ref) ? toFinite(ref[0]) : null;
    }
    if (baselineKey === "nextGate") {
      const n1 = toFinite(b.nextGateScore?.[dim.name]);
      if (n1 != null) return n1;
      const n2 = toFinite(b.nextGate?.[dim.name]);
      if (n2 != null) return n2;
      return Math.min(10, (Number(dim.score) || 0) + 1);
    }
    const map = b[baselineKey];
    return map ? toFinite(map[dim.name]) : null;
  }

  function buildReportText(model) {
    const h = APP.health || {};
    const lines = [
      `# Axon 健康与能力评估报告`,
      `- 评估时间：${h.evaluatedAt || "未知"} | Commit：${h.commit || ""} (${h.describe || ""})`,
      `- 综合得分：${h.overallScore ?? "—"} / ${h.grade || "—"} | 17 维能力总分：${model.total}/${model.max}`,
      `- 结论：${h.verdict || ""}`,
      ``,
      `## 五维加权健康指数`,
      ...(h.indices || []).map((x) => `- ${x.name} (${fmtWeight(x.weight)}): ${x.score} — ${x.summary || ""}`),
      ``,
      `## 17 维能力明细`,
      ...model.dims.map((d) => {
        const prev = getBaselineValue(d, "prev24");
        const delta = prev != null ? ` (vs ${APP.health?.baselines?.prevLabel || "940a899"}: ${d.score - prev >= 0 ? "+" : ""}${d.score - prev})` : "";
        return `- ${d.idx}. ${d.name}: ${d.score}/10${delta} — ${d.evidence}`;
      }),
    ];
    if ((h.actions || []).length) {
      lines.push(``, `## 优先改进动作`);
      for (const a of h.actions) {
        lines.push(`- [${a.prio || "P1"}] ${a.title}: ${a.detail || ""}${a.cmd ? ` (\`${a.cmd}\`)` : ""}`);
      }
    }
    return lines.join("\n");
  }

  function doCopy(text, label = "已复制") {
    try {
      if (typeof copyText === "function") {
        if (copyText.length >= 2) {
          copyText(text, label);
          return;
        }
        copyText(text);
        toast(label);
        return;
      }
    } catch {
      // fall through
    }
    if (navigator.clipboard?.writeText) {
      navigator.clipboard.writeText(text).then(() => toast(label)).catch(() => toast("复制失败"));
    } else {
      toast("当前环境不支持剪贴板");
    }
  }

  // ---------- Overview: SVG 17-Dim Radar ----------
  function renderRadarSvg(model, qs) {
    const dims = model.dims;
    const n = dims.length;
    if (!n) return `<div class="muted">暂无 17 维能力数据</div>`;

    const cx = 240;
    const cy = 220;
    const maxR = 152;
    const pt = (i, val) => {
      const ang = -Math.PI / 2 + (2 * Math.PI * i) / n;
      const r = (Math.max(0, Math.min(10, val)) / 10) * maxR;
      return [cx + r * Math.cos(ang), cy + r * Math.sin(ang)];
    };
    const polyPts = (getter) =>
      dims
        .map((d, i) => {
          const v = getter(d);
          const [x, y] = pt(i, v == null ? 0 : v);
          return `${x.toFixed(1)},${y.toFixed(1)}`;
        })
        .join(" ");

    const rings = [2, 4, 6, 8, 10]
      .map((lv) => {
        const pts = dims
          .map((_, i) => {
            const [x, y] = pt(i, lv);
            return `${x.toFixed(1)},${y.toFixed(1)}`;
          })
          .join(" ");
        return `<polygon points="${pts}" fill="none" stroke="var(--border, rgba(148,163,184,0.22))" stroke-width="${lv === 10 ? 1.2 : 0.8}"/>`;
      })
      .join("");

    const selectedName = qs.selectedDim || dims[0].name;
    const spokes = dims
      .map((d, i) => {
        const [x2, y2] = pt(i, 10);
        const [lx, ly] = pt(i, 11.45);
        const active = d.name === selectedName;
        const anchor = Math.abs(lx - cx) < 12 ? "middle" : lx > cx ? "start" : "end";
        const shortLabel = d.name.length > 6 ? `${d.idx}.${d.name.slice(0, 5)}` : `${d.idx}.${d.name}`;
        return `<g class="radar-spoke${active ? " active" : ""}" data-radar-dim="${esc(d.name)}" style="cursor:pointer">
          <line x1="${cx}" y1="${cy}" x2="${x2.toFixed(1)}" y2="${y2.toFixed(1)}" stroke="${active ? "var(--accent, #38bdf8)" : "var(--border, rgba(148,163,184,0.2))"}" stroke-width="${active ? 2 : 0.8}"/>
          <text x="${lx.toFixed(1)}" y="${(ly + 3).toFixed(1)}" text-anchor="${anchor}" font-size="10" fill="${active ? "var(--accent, #38bdf8)" : "var(--muted, #94a3b8)"}" font-weight="${active ? 700 : 400}">${esc(shortLabel)}</text>
        </g>`;
      })
      .join("");

    const layers = qs.radarLayers || {};
    const overlays = [];
    if (layers.base22 && APP.health?.baselines?.base22) {
      overlays.push(
        `<polygon points="${polyPts((d) => getBaselineValue(d, "base22"))}" fill="none" stroke="#94a3b8" stroke-width="1.2" stroke-dasharray="3 3" opacity="0.75"/>`
      );
    }
    if (layers.prev24 && APP.health?.baselines?.prev24) {
      overlays.push(
        `<polygon points="${polyPts((d) => getBaselineValue(d, "prev24"))}" fill="rgba(245,158,11,0.08)" stroke="#f59e0b" stroke-width="1.3" stroke-dasharray="5 2" opacity="0.85"/>`
      );
    }
    if (layers.peerRef && APP.health?.baselines?.peerRef) {
      overlays.push(
        `<polygon points="${polyPts((d) => getBaselineValue(d, "peerRef"))}" fill="none" stroke="#a855f7" stroke-width="1.3" stroke-dasharray="2 2" opacity="0.85"/>`
      );
    }
    if (layers.nextGate && APP.health?.baselines?.nextGate) {
      overlays.push(
        `<polygon points="${polyPts((d) => getBaselineValue(d, "nextGate"))}" fill="none" stroke="#22c55e" stroke-width="1.2" stroke-dasharray="6 3" opacity="0.75"/>`
      );
    }

    const latestPoly = `<polygon points="${polyPts((d) => d.score)}" fill="rgba(56,189,248,0.22)" stroke="var(--accent, #38bdf8)" stroke-width="2"/>`;
    const dots = dims
      .map((d, i) => {
        const [x, y] = pt(i, d.score);
        const active = d.name === selectedName;
        return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${active ? 5 : 3.2}" fill="${active ? "var(--accent, #38bdf8)" : TONE_COLOR[scoreTone(d.score)]}" stroke="var(--bg, #0f172a)" stroke-width="1.2" data-radar-dim="${esc(d.name)}" style="cursor:pointer"><title>${esc(d.name)}: ${d.score}/10</title></circle>`;
      })
      .join("");

    return `<svg viewBox="0 0 480 440" width="100%" style="max-height:380px;display:block;overflow:visible" role="img" aria-label="17 维能力演进雷达图">
      ${rings}
      ${spokes}
      ${overlays.join("")}
      ${latestPoly}
      ${dots}
    </svg>`;
  }

  function renderSpokeInspector(model, qs) {
    const dim = model.byName.get(qs.selectedDim) || model.dims[0];
    if (!dim) return "";
    const b22 = getBaselineValue(dim, "base22");
    const p24 = getBaselineValue(dim, "prev24");
    const gate = getBaselineValue(dim, "nextGate");
    const peerRef = APP.health?.baselines?.peerRef?.[dim.name];
    const peerTxt = Array.isArray(peerRef) && peerRef[0] != null ? `${peerRef[0]} (${peerRef[1]} 家)` : "无参照";
    const rawNextGate = APP.health?.baselines?.nextGate?.[dim.name];
    const nextText = typeof rawNextGate === "string" && rawNextGate.trim() ? rawNextGate : dim.next;

    return `<div class="spoke-inspector card-sub" style="margin-top:10px;padding:12px;border-radius:8px;border:1px solid var(--border, rgba(148,163,184,0.2))">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
        <div>
          <strong>#${dim.idx} ${esc(dim.name)}</strong>
          <span class="badge tone-${scoreTone(dim.score)}" style="margin-left:6px">${dim.score} / 10</span>
        </div>
        <div style="display:flex;gap:6px;flex-wrap:wrap;font-size:12px">
          <span>vs base22: ${b22 != null ? fmtDelta(dim.score - b22) : "—"}</span>
          <span>vs ${esc(APP.health?.baselines?.prevLabel || "940a899")}: ${p24 != null ? fmtDelta(dim.score - p24) : "—"}</span>
          <span>同行中位: <strong>${esc(peerTxt)}</strong></span>
          <span>下阶段门槛: <strong>${gate != null ? `${gate} 分` : "—"}</strong></span>
        </div>
      </div>
      <div style="margin-top:8px;font-size:13px;line-height:1.5">
        <div><span class="muted">实证依据：</span>${esc(dim.evidence || "暂无")}</div>
        ${nextText ? `<div style="margin-top:4px"><span class="muted">下步提升：</span>${esc(nextText)}</div>` : ""}
      </div>
      <div style="margin-top:8px;display:flex;gap:8px">
        <button type="button" class="btn btn-sm" data-jump-subtab="abilities">查看 17 维明细</button>
        <button type="button" class="btn btn-sm" data-jump-subtab="peers">查看同行对照</button>
      </div>
    </div>`;
  }

  function renderOverview(model, qs) {
    const h = APP.health || {};
    const indices = h.indices || [];
    const pillars = h.pillars || [];
    const crates = [...(h.crates || [])];
    const actions = h.actions || [];
    const selectedName = qs.selectedDim || model.dims[0]?.name || "";

    const indexStrip = `<div class="grid-5">
      ${indices
        .map((idx) => {
          const pct = Math.max(0, Math.min(100, Number(idx.score) || 0));
          const tone = idx.tone || scoreTone(pct / 10);
          return `<div class="card idx-card">
            <div style="display:flex;justify-content:space-between;align-items:baseline;gap:6px">
              <span class="idx-name" style="font-weight:600">${esc(idx.name)}</span>
              <span class="badge muted">${esc(fmtWeight(idx.weight))}</span>
            </div>
            <div class="idx-score tone-${esc(tone)}" style="font-size:26px;font-weight:700;margin:6px 0">${esc(String(idx.score))}</div>
            <div class="idx-bar"><div class="idx-bar-fill tone-${esc(tone)}" style="width:${pct}%;background:${TONE_COLOR[tone] || TONE_COLOR.info}"></div></div>
            <div class="muted" style="font-size:12px;margin-top:6px;line-height:1.4">${esc(idx.summary || "")}</div>
          </div>`;
        })
        .join("")}
    </div>`;

    const layerDefs = [
      ["base22", "初始基线 (base22)"],
      ["prev24", `上轮基线 (${APP.health?.baselines?.prevLabel || "940a899"})`],
      ["peerRef", "同行中位"],
      ["nextGate", "下阶段门槛"],
    ];
    const layerBtns = layerDefs
      .map(([k, label]) => {
        const on = Boolean(qs.radarLayers?.[k]);
        return `<button type="button" class="chip${on ? " active" : ""}" data-radar-layer="${k}">${esc(label)}</button>`;
      })
      .join("");

    const radarCard = `<div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:8px">
        <div>
          <h3 style="margin:0">17 维能力演进雷达</h3>
          <div class="muted" style="font-size:12px">总分 ${model.total}/${model.max} · 点击任意轴线或节点查看实证</div>
        </div>
        <div class="chips" style="display:flex;gap:6px;flex-wrap:wrap">${layerBtns}</div>
      </div>
      ${renderRadarSvg(model, qs)}
      ${renderSpokeInspector(model, qs)}
    </div>`;

    const pillarsCard = `<div class="card">
      <h3 style="margin:0 0 8px">五大能力支柱</h3>
      <div style="display:flex;flex-direction:column;gap:10px">
        ${pillars
          .map((p) => {
            const pDims = (p.dims || []).map((dn) => model.byName.get(dn)).filter(Boolean);
            const pSum = pDims.reduce((a, d) => a + d.score, 0);
            const pMax = pDims.length * 10;
            return `<div class="pillar-item" style="padding:10px;border-radius:8px;border:1px solid var(--border, rgba(148,163,184,0.18))">
              <div style="display:flex;justify-content:space-between;align-items:baseline;gap:8px">
                <strong>${esc(p.name)}</strong>
                <span class="muted" style="font-size:12px">${pSum}/${pMax}</span>
              </div>
              ${p.note ? `<div class="muted" style="font-size:12px;margin:4px 0 8px">${esc(p.note)}</div>` : ""}
              <div style="display:flex;flex-wrap:wrap;gap:6px">
                ${(p.dims || [])
                  .map((dn) => {
                    const d = model.byName.get(dn);
                    const sc = d ? d.score : "—";
                    const tone = d ? scoreTone(d.score) : "muted";
                    const active = dn === selectedName;
                    return `<button type="button" class="dim-chip tone-${tone}${active ? " active" : ""}" data-radar-dim="${esc(dn)}">${esc(dn)} <span>${sc}</span></button>`;
                  })
                  .join("")}
              </div>
            </div>`;
          })
          .join("")}
      </div>
      ${
        actions.length
          ? `<div style="margin-top:14px">
              <h4 style="margin:0 0 8px">优先改进动作</h4>
              <div style="display:flex;flex-direction:column;gap:8px">
                ${actions
                  .map(
                    (a, idx) => `<div style="padding:8px 10px;border-radius:6px;border:1px solid var(--border, rgba(148,163,184,0.18));font-size:12px">
                      <div style="display:flex;justify-content:space-between;gap:8px;align-items:center">
                        <div><span class="badge tone-${esc(a.tone || "info")}">${esc(a.prio || "P1")}</span> <strong style="margin-left:4px">${esc(a.title)}</strong></div>
                        ${a.cmd ? `<button type="button" class="btn btn-sm" data-copy-action="${idx}">复制命令</button>` : ""}
                      </div>
                      ${a.detail ? `<div class="muted" style="margin-top:4px">${esc(a.detail)}</div>` : ""}
                      ${a.cmd ? `<div style="margin-top:4px">${fmtCode(a.cmd)}</div>` : ""}
                    </div>`
                  )
                  .join("")}
              </div>
            </div>`
          : ""
      }
    </div>`;

    const sortKey = qs.crateSort?.key || "health";
    const sortDir = qs.crateSort?.dir === "desc" ? -1 : 1;
    crates.sort((a, b) => {
      const av = a[sortKey];
      const bv = b[sortKey];
      if (typeof av === "number" && typeof bv === "number") return (av - bv) * sortDir;
      return String(av ?? "").localeCompare(String(bv ?? ""), "zh-Hans-CN") * sortDir;
    });

    const cols = [
      ["name", "Crate"],
      ["layer", "层级"],
      ["files", "文件"],
      ["loc", "代码行"],
      ["tests", "测试"],
      ["unsafe", "Unsafe"],
      ["unwraps", "Unwrap"],
      ["hotspot", "热点文件"],
      ["health", "健康度"],
    ];

    const totals = crates.reduce(
      (t, c) => {
        t.files += Number(c.files) || 0;
        t.loc += Number(c.loc) || 0;
        t.tests += Number(c.tests) || 0;
        t.unsafe += Number(c.unsafe) || 0;
        t.unwraps += Number(c.unwraps) || 0;
        return t;
      },
      { files: 0, loc: 0, tests: 0, unsafe: 0, unwraps: 0 }
    );

    const crateTable = `<div class="card" style="margin-top:16px">
      <div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:8px;margin-bottom:8px">
        <h3 style="margin:0">Workspace ${crates.length} Crate 健康表</h3>
        <span class="muted" style="font-size:12px">点击表头排序 · 合计 ${totals.files} 文件 / ${totals.loc.toLocaleString()} LOC / ${totals.tests} 测试</span>
      </div>
      <div class="table-wrap" style="overflow-x:auto">
        <table class="tbl">
          <thead>
            <tr>
              ${cols
                .map(([k, label]) => {
                  const arrow = sortKey === k ? (sortDir === 1 ? " ▲" : " ▼") : "";
                  return `<th data-crate-sort="${k}" style="cursor:pointer;white-space:nowrap">${esc(label)}${arrow}</th>`;
                })
                .join("")}
            </tr>
          </thead>
          <tbody>
            ${crates
              .map(
                (c) => `<tr>
                  <td><strong>${esc(c.name)}</strong></td>
                  <td><span class="badge muted">${esc(c.layer || "")}</span></td>
                  <td>${Number(c.files) || 0}</td>
                  <td>${(Number(c.loc) || 0).toLocaleString()}</td>
                  <td>${Number(c.tests) || 0}</td>
                  <td class="${Number(c.unsafe) > 0 ? "tone-warn" : "muted"}">${Number(c.unsafe) || 0}</td>
                  <td class="${Number(c.unwraps) > 20 ? "tone-warn" : ""}">${Number(c.unwraps) || 0}</td>
                  <td style="font-size:12px">${c.hotspot ? fmtCode(c.hotspot) : `<span class="muted">—</span>`}</td>
                  <td><span class="badge tone-${esc(c.tone || "info")}">${esc(String(c.health ?? "—"))}</span></td>
                </tr>`
              )
              .join("")}
          </tbody>
        </table>
      </div>
    </div>`;

    return `${indexStrip}<div class="grid-main" style="margin-top:16px">${radarCard}${pillarsCard}</div>${crateTable}`;
  }

  // ---------- Abilities Subtab ----------
  function renderTicks(score) {
    const s = Math.round(Number(score) || 0);
    const tone = scoreTone(s);
    let html = `<div class="ticks" aria-label="${s}/10">`;
    for (let i = 1; i <= 10; i++) {
      html += `<span class="tick${i <= s ? ` on tone-${tone}` : ""}"></span>`;
    }
    html += `</div>`;
    return html;
  }

  function renderAbilities(model, qs) {
    const embeddedRuns = APP.abilities?.embeddedRuns || [];
    const runOptions = [
      `<option value="latest"${qs.runId === "latest" ? " selected" : ""}>最新综合评分 (${model.total}/${model.max})</option>`,
      ...model.timeline.map((t) => {
        const tag = t.kind === "local" ? "[本地]" : "[嵌入]";
        const cnt = Object.keys(t.changes || {}).length;
        return `<option value="${esc(t.id)}"${qs.runId === t.id ? " selected" : ""}>${tag} ${esc(t.runId)} (${cnt} 维变更)</option>`;
      }),
    ].join("");

    const baseDefs = [
      ["prev24", `对比上轮 (${APP.health?.baselines?.prevLabel || "940a899"})`],
      ["base22", "对比初始基线 (base22)"],
      ["peerRef", "对比同行中位"],
      ["nextGate", "对比下阶段门槛"],
      ["rubric", "对比 Rubric 原值"],
    ];
    const baseOptions = baseDefs
      .map(([k, label]) => `<option value="${k}"${qs.baseline === k ? " selected" : ""}>${esc(label)}</option>`)
      .join("");

    const enriched = model.dims.map((d) => {
      const baseVal = getBaselineValue(d, qs.baseline);
      const delta = baseVal != null ? d.score - baseVal : null;
      return { ...d, baseVal, delta };
    });

    const filtered = enriched.filter((d) => {
      if (qs.abFilter === "weak") return d.score <= 5;
      if (qs.abFilter === "up") return d.delta != null && d.delta > 0;
      if (qs.abFilter === "changed") return qs.runId === "latest" ? d.changedFromRubric : d.changedInSelected;
      return true;
    });

    const weakCount = enriched.filter((d) => d.score <= 5).length;
    const upCount = enriched.filter((d) => d.delta != null && d.delta > 0).length;
    const changedCount = enriched.filter((d) =>
      qs.runId === "latest" ? d.changedFromRubric : d.changedInSelected
    ).length;

    const filterDefs = [
      ["all", `全部 ${model.dims.length}`],
      ["weak", `短板 ≤5 (${weakCount})`],
      ["up", `本轮提升 (${upCount})`],
      ["changed", `仅改分 (${changedCount})`],
    ];

    const matchedRun = embeddedRuns.find(
      (r) => qs.runId !== "latest" && (r.path?.includes(qs.runId) || r.time === qs.runId)
    );

    const totalBase = enriched.reduce((a, d) => a + (d.baseVal != null ? d.baseVal : d.score), 0);
    const netDelta = Math.round((model.total - totalBase) * 10) / 10;

    return `<div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:12px">
        <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">
          <select id="qRunPick" class="select">${runOptions}</select>
          <select id="qBasePick" class="select">${baseOptions}</select>
        </div>
        <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">
          <button type="button" class="btn btn-primary" id="qOpenRatingBtn">记录评分</button>
          <button type="button" class="btn" id="qExportBtn">导出记录</button>
          <button type="button" class="btn" id="qImportBtn">导入记录</button>
          <input type="file" id="qImportFile" accept=".json,application/json" style="display:none"/>
        </div>
      </div>

      <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:12px">
        <div class="chips" style="display:flex;gap:6px;flex-wrap:wrap">
          ${filterDefs
            .map(
              ([k, label]) =>
                `<button type="button" class="chip${qs.abFilter === k ? " active" : ""}" data-ab-filter="${k}">${esc(label)}</button>`
            )
            .join("")}
        </div>
        <div class="muted" style="font-size:12px">
          当前总分 <strong>${model.total}/${model.max}</strong> · 相对基线 ${fmtDelta(netDelta)} · 本地记录 <strong>${model.localCount}</strong> 条
        </div>
      </div>

      ${
        matchedRun
          ? `<details style="margin-bottom:12px;padding:8px 10px;border:1px solid var(--border, rgba(148,163,184,0.2));border-radius:6px">
              <summary style="cursor:pointer;font-size:13px">关联运行记录：${esc(matchedRun.path || "")} (${esc(matchedRun.time || "")})</summary>
              <pre style="white-space:pre-wrap;font-size:12px;margin:8px 0 0;max-height:220px;overflow:auto">${esc(matchedRun.body || "")}</pre>
            </details>`
          : ""
      }

      <div class="table-wrap" style="overflow-x:auto">
        <table class="tbl">
          <thead>
            <tr>
              <th style="width:36px">#</th>
              <th style="min-width:130px">能力维度</th>
              <th style="min-width:155px">评分</th>
              <th style="width:90px">变化</th>
              <th style="width:95px">同行参照</th>
              <th>实证依据</th>
              <th style="min-width:180px">下步提升</th>
            </tr>
          </thead>
          <tbody>
            ${
              filtered.length
                ? filtered
                    .map((d) => {
                      const ref = APP.health?.baselines?.peerRef?.[d.name];
                      const refTxt = Array.isArray(ref) && ref[0] != null ? `${ref[0]} (${ref[1]}家)` : "—";
                      const tag =
                        d.source === "local"
                          ? `<span class="badge tone-info" style="margin-left:4px">本地</span>`
                          : d.changedInSelected
                            ? `<span class="badge tone-good" style="margin-left:4px">本轮</span>`
                            : "";
                      return `<tr>
                        <td class="muted">${d.idx}</td>
                        <td><strong>${esc(d.name)}</strong>${tag}</td>
                        <td>
                          <div style="display:flex;align-items:center;gap:8px">
                            <strong class="tone-${scoreTone(d.score)}">${d.score}</strong>
                            ${renderTicks(d.score)}
                          </div>
                        </td>
                        <td>${fmtDelta(d.delta)}${d.baseVal != null ? `<div class="muted" style="font-size:11px">基线 ${d.baseVal}</div>` : ""}</td>
                        <td class="muted" style="font-size:12px">${esc(refTxt)}</td>
                        <td style="font-size:12px;line-height:1.45">${esc(d.evidence || "—")}</td>
                        <td class="muted" style="font-size:12px;line-height:1.45">${esc(d.next || "—")}</td>
                      </tr>`;
                    })
                    .join("")
                : `<tr><td colspan="7" class="muted" style="text-align:center;padding:20px">当前筛选条件下无匹配维度</td></tr>`
            }
          </tbody>
        </table>
      </div>
    </div>`;
  }

  // ---------- Peers Subtab ----------
  function classifyPeerRelation(axonScore, refScore) {
    if (refScore === null || refScore === undefined || Number.isNaN(refScore)) return "none";
    const diff = axonScore - refScore;
    if (diff > 0) return "ahead";
    if (diff < 0) return "behind";
    return "tie";
  }

  function renderPeers(model, qs) {
    const peers = APP.abilities?.peers || [];
    const peerScores = APP.abilities?.peerScores || {};
    const pickedIdx = qs.peerPick !== "" ? Number(qs.peerPick) : -1;
    const visiblePeers =
      pickedIdx >= 0 && peers[pickedIdx]
        ? [{ peer: peers[pickedIdx], idx: pickedIdx }]
        : peers.map((peer, idx) => ({ peer, idx }));

    const rows = model.dims.map((d) => {
      const cells = peerScores[d.name] || [];
      let refScore = null;
      if (pickedIdx >= 0) {
        const entry = cells[pickedIdx];
        if (Array.isArray(entry) && entry[0] != null) refScore = Number(entry[0]);
      } else {
        const pr = APP.health?.baselines?.peerRef?.[d.name];
        if (Array.isArray(pr) && pr[0] != null) {
          refScore = Number(pr[0]);
        } else {
          const valid = cells
            .filter((c) => Array.isArray(c) && c[0] != null)
            .map((c) => Number(c[0]))
            .sort((a, b) => a - b);
          if (valid.length) {
            const mid = Math.floor(valid.length / 2);
            refScore = valid.length % 2 ? valid[mid] : (valid[mid - 1] + valid[mid]) / 2;
          }
        }
      }
      const rel = classifyPeerRelation(d.score, refScore);
      return { dim: d, cells, refScore, rel };
    });

    const counts = { all: rows.length, behind: 0, ahead: 0, tie: 0, none: 0 };
    for (const r of rows) counts[r.rel]++;

    const filteredRows = rows.filter((r) => qs.peerFilter === "all" || r.rel === qs.peerFilter);

    const filterDefs = [
      ["all", `全部 (${counts.all})`],
      ["behind", `落后 (${counts.behind})`],
      ["ahead", `领先 (${counts.ahead})`],
      ["tie", `同分 (${counts.tie})`],
      ["none", `无参照 (${counts.none})`],
    ];

    const peerOptions = [
      `<option value=""${qs.peerPick === "" ? " selected" : ""}>全部 ${peers.length} 家同行</option>`,
      ...peers.map(
        (p, i) =>
          `<option value="${i}"${String(qs.peerPick) === String(i) ? " selected" : ""}>${esc(p.short)} — ${esc(p.name)}</option>`
      ),
    ].join("");

    return `<div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:12px">
        <div class="chips" style="display:flex;gap:6px;flex-wrap:wrap">
          ${filterDefs
            .map(
              ([k, label]) =>
                `<button type="button" class="chip${qs.peerFilter === k ? " active" : ""}" data-peer-filter="${k}">${esc(label)}</button>`
            )
            .join("")}
        </div>
        <div style="display:flex;gap:8px;align-items:center">
          <select id="qPeerPick" class="select">${peerOptions}</select>
        </div>
      </div>

      <div class="table-wrap" style="overflow-x:auto">
        <table class="tbl peer-matrix">
          <thead>
            <tr>
              <th class="sticky-col-1" style="min-width:150px">能力维度</th>
              <th class="sticky-col-2" style="min-width:74px;text-align:center">Axon</th>
              ${visiblePeers
                .map(
                  ({ peer, idx }) =>
                    `<th style="min-width:92px;text-align:center;cursor:pointer" data-peer-head="${idx}" title="${esc(`${peer.name} · ${peer.area || ""}`)}">
                      <div>${esc(peer.short)}</div>
                      <div class="muted" style="font-size:10px;font-weight:400">${esc(peer.area || "")}</div>
                    </th>`
                )
                .join("")}
            </tr>
          </thead>
          <tbody>
            ${
              filteredRows.length
                ? filteredRows
                    .map(({ dim, cells, refScore }) => {
                      const refBadge = refScore != null ? `<span class="muted" style="font-size:11px;margin-left:4px">中位 ${refScore}</span>` : "";
                      return `<tr>
                        <td class="sticky-col-1"><strong>${dim.idx}. ${esc(dim.name)}</strong>${refBadge}</td>
                        <td class="sticky-col-2" style="text-align:center"><strong class="tone-${scoreTone(dim.score)}">${dim.score}</strong></td>
                        ${visiblePeers
                          .map(({ idx }) => {
                            const entry = cells[idx];
                            if (!Array.isArray(entry) || entry[0] == null) {
                              return `<td class="muted" style="text-align:center">—</td>`;
                            }
                            const pScore = Number(entry[0]);
                            const diff = dim.score - pScore;
                            const tone = diff > 0 ? "good" : diff < 0 ? "bad" : "muted";
                            const diffTxt = diff > 0 ? `+${diff}` : diff < 0 ? `${diff}` : "=";
                            return `<td style="text-align:center">
                              <button type="button" class="btn btn-sm peer-cell tone-${tone}" data-peer-cell="${esc(dim.name)}" data-peer-idx="${idx}" style="min-width:62px">
                                <span>${pScore}</span> <small>(${diffTxt})</small>
                              </button>
                            </td>`;
                          })
                          .join("")}
                      </tr>`;
                    })
                    .join("")
                : `<tr><td colspan="${visiblePeers.length + 2}" class="muted" style="text-align:center;padding:20px">当前筛选条件下无匹配维度</td></tr>`
            }
          </tbody>
        </table>
      </div>

      <div class="muted" style="margin-top:12px;font-size:12px;line-height:1.5;border-top:1px solid var(--border, rgba(148,163,184,0.18));padding-top:10px">
        免责声明：以上 8 家同行能力对照评分为截至 <strong>2026-12-22</strong> 的公开资料估算值，仅供参考，可能滞后于各项目最新上游演进。点击任意单元格可查看对比依据与参考链接。
      </div>
    </div>`;
  }

  function openPeerCellModal(dimName, peerIdx, model) {
    const dim = model.byName.get(dimName);
    const peer = APP.abilities?.peers?.[peerIdx];
    const entry = APP.abilities?.peerScores?.[dimName]?.[peerIdx];
    if (!dim || !peer || !Array.isArray(entry)) return;

    const [pScore, note, linkIdx] = entry;
    const diff = dim.score - Number(pScore);
    const diffLabel = diff > 0 ? `Axon 领先 +${diff}` : diff < 0 ? `Axon 落后 ${diff}` : "双方同分";
    const links = Array.isArray(peer.links) ? peer.links : [];
    const primaryUrl = linkIdx != null && links[linkIdx] ? safeUrl(links[linkIdx]) : "";

    const linkItems = links
      .map((u, i) => {
        const url = safeUrl(u);
        if (!url) return "";
        const mark = i === linkIdx ? " <strong>(本维直接依据)</strong>" : "";
        return `<li><a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${esc(url)}</a>${mark}</li>`;
      })
      .filter(Boolean)
      .join("");

    const html = `<div style="display:flex;flex-direction:column;gap:10px;font-size:13px;line-height:1.55">
      <div style="display:flex;gap:12px;flex-wrap:wrap;align-items:center">
        <span>Axon：<strong class="tone-${scoreTone(dim.score)}">${dim.score}/10</strong></span>
        <span>${esc(peer.name)}：<strong>${esc(String(pScore))}/10</strong></span>
        <span class="badge tone-${diff > 0 ? "good" : diff < 0 ? "bad" : "info"}">${esc(diffLabel)}</span>
      </div>
      <div><span class="muted">同行领域：</span>${esc(peer.area || "—")}</div>
      <div><span class="muted">同行评估说明（2026-12-22 估算）：</span><br/>${esc(note || "暂无说明")}</div>
      <div><span class="muted">Axon 实证依据：</span><br/>${esc(dim.evidence || "暂无")}</div>
      ${
        primaryUrl
          ? `<div><span class="muted">直接参考：</span><a href="${esc(primaryUrl)}" target="_blank" rel="noopener noreferrer">${esc(primaryUrl)}</a></div>`
          : ""
      }
      ${linkItems ? `<div><span class="muted">全部参考链接：</span><ul style="margin:4px 0 0 18px;padding:0">${linkItems}</ul></div>` : ""}
    </div>`;

    openModal(`${dim.name} · Axon vs ${peer.short}`, html);
  }

  function openPeerInfoModal(peerIdx) {
    const peer = APP.abilities?.peers?.[peerIdx];
    if (!peer) return;
    const links = (peer.links || [])
      .map((u) => {
        const url = safeUrl(u);
        return url ? `<li><a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${esc(url)}</a></li>` : "";
      })
      .filter(Boolean)
      .join("");
    const html = `<div style="font-size:13px;line-height:1.6">
      <div><strong>${esc(peer.name)}</strong> (${esc(peer.short)})</div>
      <div class="muted" style="margin:4px 0 8px">定位：${esc(peer.area || "—")}</div>
      ${links ? `<div>参考链接：<ul style="margin:4px 0 0 18px;padding:0">${links}</ul></div>` : `<div class="muted">暂无外部链接</div>`}
    </div>`;
    openModal(`同行档案 · ${peer.short}`, html);
  }

  // ---------- #ratingModal Wiring ----------
  function closeRatingModal(modal) {
    if (!modal) return;
    if (typeof modal.close === "function" && modal.open) {
      modal.close();
    } else {
      modal.classList.remove("open", "active", "show");
      modal.setAttribute("aria-hidden", "true");
      modal.style.display = "none";
    }
  }

  function showRatingModal(modal) {
    if (!modal) return;
    if (typeof modal.showModal === "function") {
      if (!modal.open) modal.showModal();
    } else {
      modal.style.display = "flex";
      modal.classList.add("open");
      modal.setAttribute("aria-hidden", "false");
    }
  }

  function openRatingModal() {
    let modal = $("#ratingModal");
    if (!modal) {
      modal = document.createElement("div");
      modal.id = "ratingModal";
      modal.className = "modal";
      modal.style.cssText =
        "position:fixed;inset:0;background:rgba(2,6,23,0.72);display:none;align-items:center;justify-content:center;z-index:999;padding:16px";
      document.body.appendChild(modal);
    }

    const model = computeAbilityModel("latest");
    const localCount = model.localCount;

    modal.innerHTML = `<div class="modal-card" style="background:var(--panel, #0f172a);color:var(--fg, #e2e8f0);border:1px solid var(--border, rgba(148,163,184,0.25));border-radius:12px;max-width:780px;width:100%;max-height:88vh;display:flex;flex-direction:column;overflow:hidden">
      <div style="display:flex;justify-content:space-between;align-items:center;padding:14px 16px;border-bottom:1px solid var(--border, rgba(148,163,184,0.2))">
        <div>
          <h3 style="margin:0">记录 17 维自举评分</h3>
          <div class="muted" style="font-size:12px">仅保存有改动的维度至 localStorage (${STORAGE_KEY}) · 当前本地历史 ${localCount} 条</div>
        </div>
        <button type="button" class="btn btn-sm" data-rm-close aria-label="关闭">✕</button>
      </div>
      <div style="padding:12px 16px;overflow-y:auto;flex:1">
        <div style="display:grid;grid-template-columns:1fr 2fr;gap:8px;margin-bottom:12px">
          <input id="rmRunId" class="input" type="text" placeholder="Run ID（可选，默认时间戳）"/>
          <input id="rmNote" class="input" type="text" placeholder="本次自举/评审备注（可选）"/>
        </div>
        <table class="tbl">
          <thead>
            <tr>
              <th>维度</th>
              <th style="width:70px">当前</th>
              <th style="width:86px">新评分</th>
              <th>新实证依据（可选）</th>
            </tr>
          </thead>
          <tbody>
            ${model.dims
              .map(
                (d) => `<tr data-rm-dim="${esc(d.name)}" data-rm-cur="${d.score}">
                  <td><strong>${d.idx}. ${esc(d.name)}</strong></td>
                  <td class="muted">${d.score}/10</td>
                  <td><input type="number" class="input rm-score" min="0" max="10" step="1" value="${d.score}" style="width:68px"/></td>
                  <td><input type="text" class="input rm-ev" placeholder="${esc(d.evidence.slice(0, 48))}" style="width:100%"/></td>
                </tr>`
              )
              .join("")}
          </tbody>
        </table>
      </div>
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:12px 16px;border-top:1px solid var(--border, rgba(148,163,184,0.2))">
        <button type="button" class="btn" id="rmUndoBtn"${localCount ? "" : " disabled"}>撤销上次本地记录 (${localCount})</button>
        <div style="display:flex;gap:8px">
          <button type="button" class="btn" data-rm-close>取消</button>
          <button type="button" class="btn btn-primary" id="rmSaveBtn">保存评分</button>
        </div>
      </div>
    </div>`;

    modal.querySelectorAll("[data-rm-close]").forEach((btn) => {
      btn.addEventListener("click", () => closeRatingModal(modal));
    });
    modal.onclick = (e) => {
      if (e.target === modal) closeRatingModal(modal);
    };

    const saveBtn = modal.querySelector("#rmSaveBtn");
    if (saveBtn) {
      saveBtn.addEventListener("click", () => {
        const changes = {};
        modal.querySelectorAll("tr[data-rm-dim]").forEach((tr) => {
          const name = tr.getAttribute("data-rm-dim");
          const cur = Number(tr.getAttribute("data-rm-cur"));
          const rawScore = tr.querySelector(".rm-score")?.value;
          const ev = (tr.querySelector(".rm-ev")?.value || "").trim();
          const nextScore = Math.max(0, Math.min(10, Math.round(Number(rawScore))));
          if (Number.isNaN(nextScore)) return;
          if (nextScore !== cur || ev) {
            changes[name] = { score: nextScore };
            if (ev) changes[name].evidence = ev;
          }
        });

        const keys = Object.keys(changes);
        if (!keys.length) {
          toast("未检测到评分或依据变更");
          return;
        }
        const now = new Date().toISOString();
        const runId = (modal.querySelector("#rmRunId")?.value || "").trim() || `local-${now.slice(0, 19).replace(/[:T]/g, "-")}`;
        const note = (modal.querySelector("#rmNote")?.value || "").trim();
        const history = loadLocalHistory();
        history.push({ id: `loc-${Date.now()}`, ts: now, runId, note, changes });
        if (saveLocalHistory(history)) {
          toast(`已保存 ${keys.length} 维评分变更`);
          closeRatingModal(modal);
          getQState().runId = "latest";
          renderQuality();
        }
      });
    }

    const undoBtn = modal.querySelector("#rmUndoBtn");
    if (undoBtn) {
      undoBtn.addEventListener("click", () => {
        const history = loadLocalHistory();
        if (!history.length) return;
        history.pop();
        if (saveLocalHistory(history)) {
          toast("已撤销最近一次本地评分记录");
          getQState().runId = "latest";
          closeRatingModal(modal);
          renderQuality();
        }
      });
    }

    showRatingModal(modal);
  }

  function exportLocalHistory() {
    const history = loadLocalHistory();
    const payload = JSON.stringify(
      { version: 1, key: STORAGE_KEY, exportedAt: new Date().toISOString(), reviews: history },
      null,
      2
    );
    try {
      const blob = new Blob([payload], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `axon-ability-history-${new Date().toISOString().slice(0, 10)}.json`;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
      toast(`已导出 ${history.length} 条本地评分记录`);
    } catch {
      doCopy(payload, "已复制本地评分 JSON");
    }
  }

  function importLocalHistory(file) {
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      try {
        const parsed = JSON.parse(String(reader.result || ""));
        const list = Array.isArray(parsed)
          ? parsed
          : Array.isArray(parsed?.reviews)
            ? parsed.reviews
            : Array.isArray(parsed?.entries)
              ? parsed.entries
              : null;
        if (!list) {
          toast("导入失败：JSON 格式无效");
          return;
        }
        const valid = list.filter((x) => x && typeof x === "object" && x.changes && typeof x.changes === "object");
        if (saveLocalHistory(valid)) {
          toast(`已导入 ${valid.length} 条本地评分记录`);
          getQState().runId = "latest";
          renderQuality();
        }
      } catch {
        toast("导入失败：无法解析 JSON");
      }
    };
    reader.readAsText(file);
  }

  // ---------- Main Tab Render & Event Wiring ----------
  function renderQuality(requestedSub) {
    const root = $("#tab-quality");
    if (!root) return;

    const qs = getQState();
    if (typeof requestedSub === "string" && ["overview", "abilities", "peers"].includes(requestedSub)) {
      qs.subtab = requestedSub;
    }
    const h = APP.health || {};
    const activeRunId = qs.subtab === "abilities" ? qs.runId : "latest";
    const model = computeAbilityModel(activeRunId);
    const latestModel = activeRunId === "latest" ? model : computeAbilityModel("latest");

    if (!qs.selectedDim && latestModel.dims.length) {
      qs.selectedDim = latestModel.dims[0].name;
    }

    const subtitleParts = [
      h.commit ? `Commit ${h.commit}` : "",
      h.describe || "",
      h.overallScore != null ? `${h.overallScore} / ${h.grade || ""}`.trim() : "",
      `${latestModel.total}/${latestModel.max}`,
      h.verdict || "",
    ].filter(Boolean);

    const subtabs = [
      ["overview", "全景健康体检"],
      ["abilities", "17 维明细与自举变化"],
      ["peers", "8 家同行对照矩阵"],
    ];

    let bodyHtml = "";
    if (qs.subtab === "abilities") bodyHtml = renderAbilities(model, qs);
    else if (qs.subtab === "peers") bodyHtml = renderPeers(latestModel, qs);
    else bodyHtml = renderOverview(latestModel, qs);

    const html = `<div class="page-head" style="display:flex;justify-content:space-between;align-items:flex-start;gap:12px;flex-wrap:wrap;margin-bottom:14px">
      <div>
        <h2 style="margin:0">健康与能力评估</h2>
        <div class="muted" style="font-size:13px;margin-top:4px">${esc(subtitleParts.join(" · "))}</div>
      </div>
      <button type="button" class="btn" id="qCopyReportBtn">复制评估报告</button>
    </div>
    <div class="subtabs" role="tablist" style="margin-bottom:14px">
      ${subtabs
        .map(
          ([k, label]) =>
            `<button type="button" role="tab" aria-selected="${qs.subtab === k}" class="subtab${qs.subtab === k ? " active" : ""}" data-q-subtab="${k}">${esc(label)}</button>`
        )
        .join("")}
    </div>
    <div id="qSubBody">${bodyHtml}</div>`;

    root.innerHTML = html;
    bindQualityEvents(root, latestModel);
  }

  function bindQualityEvents(root, latestModel) {
    const qs = getQState();

    root.querySelector("#qCopyReportBtn")?.addEventListener("click", () => {
      doCopy(buildReportText(latestModel), "已复制评估报告");
    });

    root.querySelectorAll("[data-q-subtab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        qs.subtab = btn.getAttribute("data-q-subtab") || "overview";
        renderQuality();
      });
    });

    root.querySelectorAll("[data-jump-subtab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        qs.subtab = btn.getAttribute("data-jump-subtab") || "overview";
        renderQuality();
      });
    });

    root.querySelectorAll("[data-radar-dim]").forEach((el) => {
      el.addEventListener("click", () => {
        qs.selectedDim = el.getAttribute("data-radar-dim") || "";
        renderQuality();
      });
    });

    root.querySelectorAll("[data-radar-layer]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const k = btn.getAttribute("data-radar-layer");
        if (k) qs.radarLayers[k] = !qs.radarLayers[k];
        renderQuality();
      });
    });

    root.querySelectorAll("[data-copy-action]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const idx = Number(btn.getAttribute("data-copy-action"));
        const cmd = APP.health?.actions?.[idx]?.cmd;
        if (cmd) doCopy(cmd, "已复制命令");
      });
    });

    root.querySelectorAll("[data-crate-sort]").forEach((th) => {
      th.addEventListener("click", () => {
        const key = th.getAttribute("data-crate-sort");
        if (!key) return;
        if (qs.crateSort.key === key) {
          qs.crateSort.dir = qs.crateSort.dir === "asc" ? "desc" : "asc";
        } else {
          qs.crateSort = { key, dir: key === "name" || key === "layer" || key === "hotspot" ? "asc" : "desc" };
        }
        renderQuality();
      });
    });

    root.querySelector("#qRunPick")?.addEventListener("change", (e) => {
      qs.runId = e.target.value || "latest";
      renderQuality();
    });

    root.querySelector("#qBasePick")?.addEventListener("change", (e) => {
      qs.baseline = e.target.value || "prev24";
      renderQuality();
    });

    root.querySelectorAll("[data-ab-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        qs.abFilter = btn.getAttribute("data-ab-filter") || "all";
        renderQuality();
      });
    });

    root.querySelector("#qOpenRatingBtn")?.addEventListener("click", openRatingModal);
    root.querySelector("#qExportBtn")?.addEventListener("click", exportLocalHistory);
    root.querySelector("#qImportBtn")?.addEventListener("click", () => {
      root.querySelector("#qImportFile")?.click();
    });
    root.querySelector("#qImportFile")?.addEventListener("change", (e) => {
      const file = e.target.files?.[0];
      if (file) importLocalHistory(file);
    });

    root.querySelectorAll("[data-peer-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        qs.peerFilter = btn.getAttribute("data-peer-filter") || "all";
        renderQuality();
      });
    });

    root.querySelector("#qPeerPick")?.addEventListener("change", (e) => {
      qs.peerPick = e.target.value;
      renderQuality();
    });

    root.querySelectorAll("[data-peer-cell]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const dimName = btn.getAttribute("data-peer-cell");
        const peerIdx = Number(btn.getAttribute("data-peer-idx"));
        openPeerCellModal(dimName, peerIdx, latestModel);
      });
    });

    root.querySelectorAll("[data-peer-head]").forEach((th) => {
      th.addEventListener("click", () => {
        openPeerInfoModal(Number(th.getAttribute("data-peer-head")));
      });
    });
  }

  registerTab("quality", renderQuality);
})();
