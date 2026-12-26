/* SOMA_HARNESS_MODULE_START */
(function () {
  "use strict";

  const SOMA_STORAGE_KEY = "axon_soma_harness_reviews_v1";
  const TONE_COLOR = {
    done: "var(--teal, #0b7a6c)",
    good: "var(--teal, #0b7a6c)",
    ok: "var(--teal, #0b7a6c)",
    doing: "var(--blue, #2457cf)",
    info: "var(--blue, #2457cf)",
    warn: "var(--amber, #9b5908)",
    bad: "var(--red, #b23240)",
    todo: "var(--muted, #5d728c)",
    muted: "var(--muted, #5d728c)",
  };

  function getSomaData() {
    return APP.somaHarness || null;
  }

  function getSState() {
    if (!state.soma) {
      state.soma = {
        subtab: "peers",
        selectedDim: "",
        radarLayers: { prev: true, peerRef: true, leaderRef: false, nextGate: false },
        crateSort: { key: "loc", dir: "desc" },
        dimFilter: "all",
        peerFilter: "all",
        peerPick: "",
      };
    }
    return state.soma;
  }

  function safeUrl(raw) {
    if (typeof raw !== "string") return "";
    const trimmed = raw.trim();
    return /^https?:\/\//i.test(trimmed) ? trimmed : "";
  }

  function scoreTone(score) {
    if (score >= 8) return "good";
    if (score >= 6) return "info";
    if (score >= 5) return "warn";
    return "bad";
  }

  function fmtDelta(delta) {
    if (delta === null || delta === undefined || Number.isNaN(delta)) return `<span class="muted">—</span>`;
    const r = Math.round(delta * 10) / 10;
    if (r > 0) return `<span class="tone-good" style="background:transparent">+${r}</span>`;
    if (r < 0) return `<span class="tone-bad" style="background:transparent">${r}</span>`;
    return `<span class="muted">0</span>`;
  }

  function loadSomaLocalHistory() {
    try {
      const raw = localStorage.getItem(SOMA_STORAGE_KEY);
      if (!raw) return [];
      const parsed = JSON.parse(raw);
      const list = Array.isArray(parsed)
        ? parsed
        : Array.isArray(parsed?.reviews)
          ? parsed.reviews
          : [];
      return list.filter((x) => x && typeof x === "object" && x.changes && typeof x.changes === "object");
    } catch {
      return [];
    }
  }

  function saveSomaLocalHistory(list) {
    try {
      localStorage.setItem(SOMA_STORAGE_KEY, JSON.stringify(list));
      return true;
    } catch {
      toast("无法写入 localStorage");
      return false;
    }
  }

  function computeSomaModel() {
    const data = getSomaData();
    if (!data) return { dims: [], byName: new Map(), total: 0, max: 0, localCount: 0, prevTotal: 0 };
    const baseDims = data.dims || [];
    const prevMap = data.prevScores || {};
    const local = loadSomaLocalHistory();
    const dims = baseDims.map((d, idx) => {
      const baseScore = Number(d.score) || 0;
      const prevScore = prevMap[d.name] != null ? Number(prevMap[d.name]) : null;
      return {
        idx: idx + 1,
        name: d.name,
        baseScore,
        prevScore,
        score: baseScore,
        evidence: d.evidence || "",
        next: d.next || "",
        nextGate: d.nextGate || "",
        source: "snapshot",
        changed: false,
      };
    });
    const byName = new Map(dims.map((d) => [d.name, d]));
    for (const rev of local) {
      for (const [k, ch] of Object.entries(rev.changes || {})) {
        const d = byName.get(k);
        if (!d || !ch || typeof ch !== "object") continue;
        if (ch.score !== undefined && ch.score !== null && !Number.isNaN(Number(ch.score))) {
          d.score = Math.max(0, Math.min(10, Number(ch.score)));
        }
        if (typeof ch.evidence === "string" && ch.evidence.trim()) d.evidence = ch.evidence.trim();
        d.source = "local";
        d.changed = d.score !== d.baseScore || d.evidence !== (baseDims[d.idx - 1]?.evidence || "");
      }
    }
    const total = Math.round(dims.reduce((a, d) => a + d.score, 0) * 10) / 10;
    const prevTotal = dims.reduce((a, d) => a + (d.prevScore != null ? d.prevScore : d.score), 0);
    return { dims, byName, total, max: dims.length * 10, localCount: local.length, prevTotal };
  }

  function classifyRel(somaScore, refScore) {
    if (refScore === null || refScore === undefined || Number.isNaN(refScore)) return "none";
    const diff = somaScore - refScore;
    if (diff > 0) return "ahead";
    if (diff < 0) return "behind";
    return "tie";
  }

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

  function buildSomaReport(model) {
    const data = getSomaData();
    const m = data.meta || {};
    const prevCommit = m.prevCommit || "上轮";
    const lines = [
      `# Axon Soma Harness 复盘与 HF 同行对照报告`,
      `- 仓库：${m.repoPath} | 分支：${m.branch} @ ${m.commit} (${m.commits} commits)`,
      `- 规模：${m.crateCount} Crate (+tests) / ${m.rsFiles} Rust 文件 / ${m.totalRsLoc} LOC（测试 ${m.testsPassed}/${m.testsPassed} 全绿，${m.unsafeCount} unsafe）`,
      `- 综合健康分：${m.overallScore} / ${m.grade} (vs ${prevCommit}: ${m.prevOverallScore ?? "—"}) | 14 维能力总分：${model.total}/${model.max} (vs ${prevCommit}: ${model.prevTotal})`,
      `- 结论：${m.verdict}`,
      ``,
      `## 14 维能力、本轮变化与 HF 同行中位对照`,
      ...model.dims.map((d) => {
        const ref = data.peerRef?.[d.name];
        const refVal = Array.isArray(ref) && ref[0] != null ? ref[0] : null;
        const delta = refVal != null ? Math.round((d.score - refVal) * 10) / 10 : null;
        const dTxt = delta == null ? "无参照" : delta > 0 ? `领先+${delta}` : delta < 0 ? `落后${delta}` : "同分";
        const pDiff = d.prevScore != null ? d.score - d.prevScore : 0;
        const pTxt = pDiff > 0 ? ` (本轮+${pDiff})` : pDiff < 0 ? ` (本轮${pDiff})` : "";
        return `- ${d.idx}. ${d.name}: Soma ${d.score}/10${pTxt} vs 同行中位 ${refVal ?? "—"} (${dTxt}) — ${d.evidence}`;
      }),
      ``,
      `## 优先改进动作`,
      ...(data.retrospective?.actions || []).map((a) => `- [${a.prio}] ${a.title}: ${a.detail}`),
    ];
    return lines.join("\n");
  }

  function copySomaText(text, label) {
    try {
      if (typeof copyText === "function") {
        copyText(text);
        toast(label || "已复制");
        return;
      }
    } catch {
      // fallback below
    }
    if (navigator.clipboard?.writeText) {
      navigator.clipboard.writeText(text).then(() => toast(label || "已复制")).catch(() => toast("复制失败"));
    }
  }

  // ---------- Peers Subtab ----------
  function renderSomaPeers(model, ss) {
    const data = getSomaData();
    const m = data.meta || {};
    const peers = data.peers || [];
    const peerScores = data.peerScores || {};
    const hfLinks = m.hfLinks || [];
    const pickedIdx = ss.peerPick !== "" ? Number(ss.peerPick) : -1;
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
        const pr = data.peerRef?.[d.name];
        if (Array.isArray(pr) && pr[0] != null) refScore = Number(pr[0]);
      }
      const rel = classifyRel(d.score, refScore);
      const diff = refScore != null ? Math.round((d.score - refScore) * 10) / 10 : null;
      const stepDelta = d.prevScore != null ? Math.round((d.score - d.prevScore) * 10) / 10 : 0;
      return { dim: d, cells, refScore, rel, diff, stepDelta };
    });

    const counts = { all: rows.length, behind: 0, ahead: 0, tie: 0, none: 0 };
    for (const r of rows) counts[r.rel]++;

    const biggestGap = rows
      .filter((r) => r.diff != null)
      .sort((a, b) => a.diff - b.diff)[0];
    const biggestLead = rows
      .filter((r) => r.diff != null)
      .sort((a, b) => b.diff - a.diff)[0];

    const netStep = Math.round((model.total - model.prevTotal) * 10) / 10;
    const netOverall = m.prevOverallScore != null ? Math.round((m.overallScore - m.prevOverallScore) * 10) / 10 : null;
    const filteredRows = rows.filter((r) => ss.peerFilter === "all" || r.rel === ss.peerFilter);

    const kpiBar = `<div class="grid-4 mb-16">
      <div class="kpi-card">
        <span class="muted">相对${pickedIdx >= 0 ? esc(peers[pickedIdx].short) : " 8 家中位"}</span>
        <strong class="num">${counts.ahead} 领先 · ${counts.tie} 同分 · ${counts.behind} 落后</strong>
        <span class="small muted">较 ${esc(m.prevCommit || "上轮")}（${esc(m.prevStandingLabel || "4 领 · 3 平 · 7 落")}）</span>
      </div>
      <div class="kpi-card">
        <span class="muted">最大差距项</span>
        <strong class="tone-bad num" style="background:transparent;align-self:flex-start">${biggestGap && biggestGap.diff < 0 ? `${biggestGap.diff}` : "0"}</strong>
        <span class="small ellipsis" title="${esc(biggestGap?.dim.name || "")}">${biggestGap ? `${esc(biggestGap.dim.name)} (${biggestGap.dim.score} vs ${biggestGap.refScore})` : "—"}</span>
      </div>
      <div class="kpi-card">
        <span class="muted">最大领先项</span>
        <strong class="tone-good num" style="background:transparent;align-self:flex-start">${biggestLead && biggestLead.diff > 0 ? `+${biggestLead.diff}` : "0"}</strong>
        <span class="small ellipsis" title="${esc(biggestLead?.dim.name || "")}">${biggestLead ? `${esc(biggestLead.dim.name)} (${biggestLead.dim.score} vs ${biggestLead.refScore})` : "—"}</span>
      </div>
      <div class="kpi-card">
        <span class="muted">14 维总分 &amp; 健康度</span>
        <strong class="num">${model.total}/${model.max} · ${esc(String(m.overallScore ?? "—"))}</strong>
        <span class="small muted">等级 ${esc(m.grade || "—")} · 较上轮 ${netStep > 0 ? `+${netStep}` : netStep} / ${netOverall != null ? (netOverall > 0 ? `+${netOverall}` : netOverall) : "—"} · ${m.testsPassed || 0}/${m.testsPassed || 0} 测</span>
      </div>
    </div>`;

    const filterDefs = [
      ["all", `全部 (${counts.all})`],
      ["behind", `落后 (${counts.behind})`],
      ["ahead", `领先 (${counts.ahead})`],
      ["tie", `同分 (${counts.tie})`],
      ["none", `无参照 (${counts.none})`],
    ];

    const peerOptions = [
      `<option value=""${ss.peerPick === "" ? " selected" : ""}>全部 ${peers.length} 家 HF 同行</option>`,
      ...peers.map(
        (p, i) =>
          `<option value="${i}"${String(ss.peerPick) === String(i) ? " selected" : ""}>${esc(p.short)} — ${esc(p.name)}</option>`
      ),
    ].join("");

    const hfStrip = hfLinks.length
      ? `<div class="chip-row" style="margin-bottom:12px">
          <span class="small muted" style="font-weight:600">Hugging Face 抱抱脸数据源：</span>
          ${hfLinks
            .map((lk) => {
              const u = safeUrl(lk.url);
              return u
                ? `<a class="chip up" href="${esc(u)}" target="_blank" rel="noopener noreferrer">${esc(lk.label)} ↗</a>`
                : "";
            })
            .join("")}
        </div>`
      : "";

    return `${kpiBar}<div class="card">
      ${hfStrip}
      <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:12px">
        <div class="chips" style="display:flex;gap:6px;flex-wrap:wrap">
          ${filterDefs
            .map(
              ([k, label]) =>
                `<button type="button" class="chip${ss.peerFilter === k ? " active" : ""}" data-soma-peer-filter="${k}">${esc(label)}</button>`
            )
            .join("")}
        </div>
        <div style="display:flex;gap:8px;align-items:center">
          <select id="somaPeerPick" class="select" style="width:auto;min-width:210px">${peerOptions}</select>
        </div>
      </div>

      <div class="table-wrap" style="overflow-x:auto">
        <table class="tbl peer-matrix">
          <thead>
            <tr>
              <th class="sticky-col-1" style="min-width:196px">Harness 维度</th>
              <th class="sticky-col-2" style="min-width:78px;text-align:center">Soma</th>
              ${visiblePeers
                .map(
                  ({ peer, idx }) =>
                    `<th style="min-width:96px;text-align:center;cursor:pointer" data-soma-peer-head="${idx}" title="${esc(`${peer.name} · ${peer.area || ""}`)}">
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
                    .map(({ dim, cells, refScore, diff, stepDelta }) => {
                      const refTxt =
                        pickedIdx >= 0
                          ? refScore != null
                            ? `差 ${diff > 0 ? `+${diff}` : diff === 0 ? "=" : diff}`
                            : ""
                          : refScore != null
                            ? `中位 ${refScore}`
                            : "";
                      const upTag = stepDelta > 0 ? `<span class="badge done" style="padding:0 5px;font-size:10px;margin-left:4px">+${stepDelta}</span>` : "";
                      return `<tr>
                        <td class="sticky-col-1"><strong>${dim.idx}. ${esc(dim.name)}</strong>${upTag}${refTxt ? `<span class="muted" style="font-size:11px;margin-left:5px">${esc(refTxt)}</span>` : ""}</td>
                        <td class="sticky-col-2" style="text-align:center"><strong class="tone-${scoreTone(dim.score)}" style="background:transparent">${dim.score}</strong></td>
                        ${visiblePeers
                          .map(({ idx }) => {
                            const entry = cells[idx];
                            if (!Array.isArray(entry) || entry[0] == null) {
                              return `<td class="muted" style="text-align:center">—</td>`;
                            }
                            const pScore = Number(entry[0]);
                            const d = Math.round((dim.score - pScore) * 10) / 10;
                            const tone = d > 0 ? "good" : d < 0 ? "bad" : "muted";
                            const diffTxt = d > 0 ? `+${d}` : d < 0 ? `${d}` : "=";
                            return `<td style="text-align:center">
                              <button type="button" class="btn btn-sm peer-cell tone-${tone}" data-soma-peer-cell="${esc(dim.name)}" data-soma-peer-idx="${idx}" style="min-width:64px">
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

      <div class="muted" style="margin-top:12px;font-size:12px;line-height:1.55;border-top:1px solid var(--line);padding-top:10px">
        免责声明：以上 8 家编码 Agent Harness 同行能力评分为基于 <strong>Hugging Face Harness Hub</strong>（Harness Leaderboard、Harness Lens）及 UC Berkeley/HF《HarnessTax》公开资料（截至 <strong>${esc(m.evaluatedAt || "2026-12-27")}</strong>）的结构化估算，仅供参考，不代表同题同模型正式跑分。Soma 当前快照对应 <strong>${esc(m.branch)} @ ${esc(m.commit)}</strong>（${m.testsPassed}/${m.testsPassed} 测试全绿，0 unsafe）；点击单元格查看评估依据与链接。
      </div>
    </div>`;
  }

  function openSomaPeerCellModal(dimName, peerIdx, model) {
    const data = getSomaData();
    const dim = model.byName.get(dimName);
    const peer = data?.peers?.[peerIdx];
    const entry = data?.peerScores?.[dimName]?.[peerIdx];
    if (!dim || !peer || !Array.isArray(entry)) return;
    const [pScore, note, linkIdx] = entry;
    const diff = Math.round((dim.score - Number(pScore)) * 10) / 10;
    const diffLabel = diff > 0 ? `Soma 领先 +${diff}` : diff < 0 ? `Soma 落后 ${diff}` : "双方同分";
    const stepDiff = dim.prevScore != null ? dim.score - dim.prevScore : 0;
    const links = Array.isArray(peer.links) ? peer.links : [];
    const linkItems = links
      .map((u, i) => {
        const url = safeUrl(u);
        if (!url) return "";
        const mark = i === linkIdx ? " <strong>(本维直接依据)</strong>" : "";
        return `<li><a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${esc(url)}</a>${mark}</li>`;
      })
      .filter(Boolean)
      .join("");
    const m = data.meta || {};
    const html = `<div style="display:flex;flex-direction:column;gap:10px;font-size:13px;line-height:1.55">
      <div style="display:flex;gap:12px;flex-wrap:wrap;align-items:center">
        <span>Axon Soma：<strong class="tone-${scoreTone(dim.score)}" style="background:transparent">${dim.score}/10</strong>${stepDiff > 0 ? ` <span class="badge done">vs ${esc(m.prevCommit)}: +${stepDiff}</span>` : ""}</span>
        <span>${esc(peer.name)}：<strong>${esc(String(pScore))}/10</strong></span>
        <span class="badge tone-${diff > 0 ? "good" : diff < 0 ? "bad" : "info"}">${esc(diffLabel)}</span>
      </div>
      <div><span class="muted">同行定位：</span>${esc(peer.area || "—")}</div>
      <div><span class="muted">同行评估说明（HF 公开资料估算）：</span><br/>${esc(note || "暂无说明")}</div>
      <div><span class="muted">Soma 实测依据（${esc(m.branch)} @ ${esc(m.commit)}）：</span><br/>${esc(dim.evidence || "暂无")}</div>
      ${dim.next ? `<div><span class="muted">Soma 追赶/演进动作：</span><br/>${esc(dim.next)}</div>` : ""}
      ${linkItems ? `<div><span class="muted">参考链接：</span><ul style="margin:4px 0 0 18px;padding:0">${linkItems}</ul></div>` : ""}
    </div>`;
    openModal(`${dim.name} · Soma vs ${peer.short}`, html);
  }

  function openSomaPeerInfoModal(peerIdx) {
    const peer = getSomaData()?.peers?.[peerIdx];
    if (!peer) return;
    const links = (peer.links || [])
      .map((u) => {
        const url = safeUrl(u);
        return url ? `<li><a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${esc(url)}</a></li>` : "";
      })
      .filter(Boolean)
      .join("");
    openModal(
      `HF 同行档案 · ${peer.short}`,
      `<div style="font-size:13px;line-height:1.6">
        <div><strong>${esc(peer.name)}</strong> (${esc(peer.short)})</div>
        <div class="muted" style="margin:4px 0 8px">领域定位：${esc(peer.area || "—")}</div>
        ${links ? `<div>参考链接：<ul style="margin:4px 0 0 18px;padding:0">${links}</ul></div>` : `<div class="muted">暂无外部链接</div>`}
      </div>`
    );
  }

  // ---------- Overview Subtab (Radar + Retrospective + Crates) ----------
  function renderSomaRadarSvg(model, ss) {
    const data = getSomaData();
    const dims = model.dims;
    const n = dims.length;
    if (!n) return `<div class="muted">暂无 14 维数据</div>`;
    const cx = 240;
    const cy = 220;
    const maxR = 146;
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
        const pts = dims.map((_, i) => pt(i, lv).map((v) => v.toFixed(1)).join(",")).join(" ");
        return `<polygon points="${pts}" fill="none" stroke="rgba(148,163,184,0.28)" stroke-width="${lv === 10 ? 1.2 : 0.8}"/>`;
      })
      .join("");

    const SHORT_RADAR_LABELS = {
      "核心工具与代码编辑": "核心工具",
      "协议与多模型适配": "协议多模型",
      "上下文压缩与缓存经济学": "压缩与缓存",
      "权限策略与审批门禁": "权限门禁",
      "OS级沙箱隔离": "OS沙箱",
      "会话持久化与时光机": "持久化回溯",
      "扩展、MCP与Skills生态": "MCP/Skills",
      "多智能体与算力池协同": "多代理协同",
      "交互体验与多端覆盖": "多端体验",
      "无头自动化与Bench适配": "无头Bench",
      "费用溯源与可观测账本": "费用溯源",
      "跨会话记忆与自进化": "记忆进化",
      "公开基准实证与HarnessTax": "基准实证",
      "分发成熟度与社区生态": "分发生态",
    };

    const selectedName = ss.selectedDim || dims[0].name;
    const spokes = dims
      .map((d, i) => {
        const [x2, y2] = pt(i, 10);
        const [lx, ly] = pt(i, 11.9);
        const active = d.name === selectedName;
        const anchor = Math.abs(lx - cx) < 12 ? "middle" : lx > cx ? "start" : "end";
        const shortLabel = `${d.idx}.${SHORT_RADAR_LABELS[d.name] || d.name.slice(0, 5)}`;
        return `<g class="radar-spoke${active ? " active" : ""}" data-soma-radar-dim="${esc(d.name)}" style="cursor:pointer">
          <line x1="${cx}" y1="${cy}" x2="${x2.toFixed(1)}" y2="${y2.toFixed(1)}" stroke="${active ? "var(--blue)" : "rgba(148,163,184,0.26)"}" stroke-width="${active ? 2 : 0.8}"/>
          <text x="${lx.toFixed(1)}" y="${(ly + 3.5).toFixed(1)}" text-anchor="${anchor}" font-size="10.5" fill="${active ? "var(--blue)" : "var(--muted)"}" font-weight="${active ? 700 : 500}">${esc(shortLabel)}</text>
        </g>`;
      })
      .join("");

    const layers = ss.radarLayers || {};
    const overlays = [];
    if (layers.prev && data.prevScores) {
      overlays.push(
        `<polygon points="${polyPts((d) => d.prevScore ?? d.score)}" fill="rgba(217,119,6,0.06)" stroke="#d97706" stroke-width="1.4" stroke-dasharray="5 3" opacity="0.88"/>`
      );
    }
    if (layers.peerRef && data.peerRef) {
      overlays.push(
        `<polygon points="${polyPts((d) => data.peerRef[d.name]?.[0] ?? 0)}" fill="rgba(168,85,247,0.05)" stroke="#9333ea" stroke-width="1.4" stroke-dasharray="3 2" opacity="0.88"/>`
      );
    }
    if (layers.leaderRef && data.leaderRef) {
      overlays.push(
        `<polygon points="${polyPts((d) => data.leaderRef[d.name] ?? 0)}" fill="none" stroke="#0891b2" stroke-width="1.2" stroke-dasharray="2 3" opacity="0.8"/>`
      );
    }
    if (layers.nextGate) {
      overlays.push(
        `<polygon points="${polyPts((d) => Math.min(10, d.score + (d.score <= 4 ? 3 : d.score <= 7 ? 2 : 1)))}" fill="none" stroke="#0b7a6c" stroke-width="1.2" stroke-dasharray="6 3" opacity="0.78"/>`
      );
    }

    const somaPoly = `<polygon points="${polyPts((d) => d.score)}" fill="rgba(36,87,207,0.18)" stroke="var(--blue)" stroke-width="2"/>`;
    const dots = dims
      .map((d, i) => {
        const [x, y] = pt(i, d.score);
        const active = d.name === selectedName;
        return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${active ? 5 : 3.3}" fill="${active ? "var(--blue)" : TONE_COLOR[scoreTone(d.score)]}" stroke="#fff" stroke-width="1.2" data-soma-radar-dim="${esc(d.name)}" style="cursor:pointer"><title>${esc(d.name)}: ${d.score}/10</title></circle>`;
      })
      .join("");

    return `<svg viewBox="-16 -8 512 456" width="100%" style="max-height:390px;display:block;overflow:visible" role="img" aria-label="Soma 14 维 Harness 能力雷达图">
      ${rings}${spokes}${overlays.join("")}${somaPoly}${dots}
    </svg>`;
  }

  function renderSomaOverview(model, ss) {
    const data = getSomaData();
    const m = data.meta || {};
    const indices = data.indices || [];
    const pillars = data.pillars || [];
    const retro = data.retrospective || {};
    const actions = retro.actions || [];
    const crates = [...(data.crates || [])];
    const selectedDim = model.byName.get(ss.selectedDim) || model.dims[0];

    const indexStrip = `<div class="grid-5">
      ${indices
        .map((idx) => {
          const pct = Math.max(0, Math.min(100, Number(idx.score) || 0));
          const tone = idx.tone || scoreTone(pct / 10);
          return `<div class="card idx-card">
            <div style="display:flex;justify-content:space-between;align-items:baseline;gap:6px">
              <span class="idx-name">${esc(idx.name)}</span>
              <span class="badge muted">${esc(String(idx.weight))}%</span>
            </div>
            <div class="idx-score tone-${esc(tone)}" style="font-size:26px;font-weight:700;margin:6px 0;background:transparent">${esc(String(idx.score))}</div>
            <div class="idx-bar"><div class="idx-bar-fill" style="width:${pct}%;background:${TONE_COLOR[tone] || TONE_COLOR.info}"></div></div>
            <div class="muted" style="font-size:12px;margin-top:6px;line-height:1.45">${esc(idx.summary || "")}</div>
          </div>`;
        })
        .join("")}
    </div>`;

    const layerDefs = [
      ["prev", `上轮基线 (${m.prevCommit || "8bdcc10"})`],
      ["peerRef", "HF 同行中位"],
      ["leaderRef", "同行最高分"],
      ["nextGate", "下阶段目标"],
    ];
    const layerBtns = layerDefs
      .map(([k, label]) => {
        const on = Boolean(ss.radarLayers?.[k]);
        return `<button type="button" class="chip${on ? " active" : ""}" data-soma-radar-layer="${k}">${esc(label)}</button>`;
      })
      .join("");

    const refInfo = selectedDim ? data.peerRef?.[selectedDim.name] : null;
    const refVal = Array.isArray(refInfo) ? refInfo[0] : null;
    const leaderVal = selectedDim ? data.leaderRef?.[selectedDim.name] : null;
    const prevVal = selectedDim?.prevScore;

    const inspector = selectedDim
      ? `<div class="spoke-inspector">
          <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
            <div>
              <strong>#${selectedDim.idx} ${esc(selectedDim.name)}</strong>
              <span class="badge tone-${scoreTone(selectedDim.score)}" style="margin-left:6px">${selectedDim.score}/10</span>
              ${prevVal != null && selectedDim.score !== prevVal ? `<span class="badge done" style="margin-left:4px">vs ${esc(m.prevCommit)}: +${selectedDim.score - prevVal}</span>` : ""}
            </div>
            <div style="display:flex;gap:10px;flex-wrap:wrap;font-size:12px">
              <span>上轮: <strong>${prevVal ?? "—"}</strong> ${prevVal != null ? fmtDelta(selectedDim.score - prevVal) : ""}</span>
              <span>HF 中位: <strong>${refVal ?? "—"}</strong> ${refVal != null ? fmtDelta(selectedDim.score - refVal) : ""}</span>
              <span>同行最高: <strong>${leaderVal ?? "—"}</strong></span>
            </div>
          </div>
          <div style="margin-top:8px;font-size:12.8px;line-height:1.55">
            <div><span class="muted">实测依据：</span>${esc(selectedDim.evidence)}</div>
            <div style="margin-top:4px"><span class="muted">下步提升：</span>${esc(selectedDim.next)}</div>
            <div style="margin-top:4px"><span class="muted">晋级门槛：</span>${esc(selectedDim.nextGate)}</div>
          </div>
          <div style="margin-top:8px;display:flex;gap:8px">
            <button type="button" class="btn btn-sm btn-line" data-soma-jump="peers">查看同行矩阵</button>
            <button type="button" class="btn btn-sm btn-line" data-soma-jump="dims">查看 14 维明细</button>
          </div>
        </div>`
      : "";

    const radarCard = `<div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:8px">
        <div>
          <h3 style="margin:0">Soma 14 维 Harness 演进雷达</h3>
          <div class="muted" style="font-size:12px">总分 ${model.total}/${model.max}（较 ${esc(m.prevCommit || "上轮")} +${model.total - model.prevTotal}）· 橙虚线=上轮基线，紫虚线=HF 中位</div>
        </div>
        <div class="chips" style="display:flex;gap:6px;flex-wrap:wrap">${layerBtns}</div>
      </div>
      ${renderSomaRadarSvg(model, ss)}
      ${inspector}
    </div>`;

    const pillarsCard = `<div class="card">
      <h3 style="margin:0 0 8px">五大 Harness 支柱</h3>
      <div style="display:flex;flex-direction:column;gap:8px">
        ${pillars
          .map((p) => {
            const pDims = (p.dims || []).map((dn) => model.byName.get(dn)).filter(Boolean);
            const pSum = pDims.reduce((a, d) => a + d.score, 0);
            const pMax = pDims.length * 10;
            return `<div class="pillar-item" style="padding:10px;border-radius:8px;border:1px solid var(--line);background:var(--surface-alt)">
              <div style="display:flex;justify-content:space-between;align-items:baseline;gap:8px">
                <strong>${esc(p.name)}</strong>
                <span class="muted num" style="font-size:12px">${pSum}/${pMax}</span>
              </div>
              <div class="muted" style="font-size:12px;margin:3px 0 7px">${esc(p.note || "")}</div>
              <div style="display:flex;flex-wrap:wrap;gap:6px">
                ${(p.dims || [])
                  .map((dn) => {
                    const d = model.byName.get(dn);
                    const tone = d ? scoreTone(d.score) : "muted";
                    const up = d && d.prevScore != null && d.score > d.prevScore ? ` (+${d.score - d.prevScore})` : "";
                    return `<button type="button" class="dim-chip tone-${tone}" data-soma-radar-dim="${esc(dn)}">${esc(dn)} <span>${d ? d.score : "—"}${up}</span></button>`;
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
                    (a, idx) => `<div style="padding:9px 11px;border-radius:8px;border:1px solid var(--line);font-size:12px">
                      <div style="display:flex;justify-content:space-between;gap:8px;align-items:center">
                        <div><span class="badge tone-${esc(a.tone || "info")}">${esc(a.prio)}</span> <strong style="margin-left:4px">${esc(a.title)}</strong></div>
                        ${a.cmd ? `<button type="button" class="btn btn-sm btn-line" data-soma-copy-action="${idx}">复制命令</button>` : ""}
                      </div>
                      <div class="muted" style="margin-top:4px">${esc(a.detail)}</div>
                    </div>`
                  )
                  .join("")}
              </div>
            </div>`
          : ""
      }
    </div>`;

    const winsAndGaps = `<div class="grid-2 mt-16">
      <div class="card">
        <div class="card-head">
          <h3>本轮合入亮点（@ ${esc(m.commit)}）</h3>
          <span class="badge done">${(retro.wins || []).length} 项</span>
        </div>
        <div class="stack">
          ${(retro.wins || [])
            .map(
              (w) => `<div class="purpose-card">
                <div style="display:flex;align-items:center;gap:6px;margin-bottom:3px"><span class="badge ok">${esc(w.tag)}</span><strong>${esc(w.title)}</strong></div>
                <p>${esc(w.detail)}</p>
              </div>`
            )
            .join("")}
        </div>
      </div>
      <div class="card">
        <div class="card-head">
          <h3>剩余差距 &amp; 架构取舍</h3>
          <span class="badge warn">${(retro.gaps || []).length} 个差距</span>
        </div>
        <div class="stack">
          ${(retro.gaps || [])
            .map(
              (g) => `<div class="purpose-card">
                <div style="display:flex;align-items:center;gap:6px;margin-bottom:3px"><span class="badge ${g.prio === "P0" ? "bad" : g.prio === "P1" ? "warn" : "doing"}">${esc(g.prio)}</span><strong>${esc(g.title)}</strong></div>
                <p>${esc(g.detail)}</p>
              </div>`
            )
            .join("")}
          <div class="grid-2" style="margin-top:4px">
            <div class="bound-box live">
              <strong style="font-size:12.5px">建议保留 &amp; 加码</strong>
              <ul style="margin:6px 0 0 16px;padding:0;font-size:12px;line-height:1.55">
                ${(retro.keepVsCut?.keep || []).map((x) => `<li>${esc(x)}</li>`).join("")}
              </ul>
            </div>
            <div class="bound-box paused">
              <strong style="font-size:12.5px">建议克制 / 暂缓 / 收口</strong>
              <ul style="margin:6px 0 0 16px;padding:0;font-size:12px;line-height:1.55">
                ${(retro.keepVsCut?.cut || []).map((x) => `<li>${esc(x)}</li>`).join("")}
              </ul>
            </div>
          </div>
        </div>
      </div>
    </div>`;

    const sortKey = ss.crateSort?.key || "loc";
    const sortDir = ss.crateSort?.dir === "asc" ? 1 : -1;
    crates.sort((a, b) => {
      const av = a[sortKey];
      const bv = b[sortKey];
      if (typeof av === "number" && typeof bv === "number") return (av - bv) * sortDir;
      return String(av ?? "").localeCompare(String(bv ?? ""), "zh-Hans-CN") * sortDir;
    });

    const cols = [
      ["name", "Workspace 成员"],
      ["layer", "层级与职责"],
      ["files", "文件"],
      ["loc", "Rust LOC"],
      ["tests", "单包测试"],
      ["unsafe", "Unsafe"],
      ["unwraps", "Unwrap"],
      ["hotspot", "热点文件"],
      ["health", "状态"],
    ];

    const crateTable = `<div class="card mt-16">
      <div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:8px;margin-bottom:8px">
        <h3 style="margin:0">Axon Soma 13+1 Workspace 健康表</h3>
        <span class="muted" style="font-size:12px">点击表头排序 · 合计 ${m.rsFiles} .rs / ${Number(m.totalRsLoc).toLocaleString()} LOC（另含 desktop UI ${m.uiFiles || 12} 文件 ${Number(m.uiLoc).toLocaleString()} 行 + packaging/tauri + benchmarks/）· cargo test --workspace 共 ${m.testsPassed}/${m.testsPassed} 项全绿</span>
      </div>
      <div class="table-wrap" style="overflow-x:auto">
        <table class="tbl">
          <thead>
            <tr>
              ${cols
                .map(([k, label]) => {
                  const arrow = sortKey === k ? (sortDir === 1 ? " ▲" : " ▼") : "";
                  return `<th data-soma-crate-sort="${k}" style="cursor:pointer;white-space:nowrap">${esc(label)}${arrow}</th>`;
                })
                .join("")}
            </tr>
          </thead>
          <tbody>
            ${crates
              .map(
                (c) => `<tr>
                  <td><strong>${esc(c.name)}</strong>${c.extraNote ? `<div class="sub-detail">${esc(c.extraNote)}</div>` : ""}</td>
                  <td><span class="badge muted">${esc(c.layer)}</span></td>
                  <td class="num">${c.files}</td>
                  <td class="num">${Number(c.loc).toLocaleString()}</td>
                  <td class="num">${c.tests}</td>
                  <td class="num muted">${c.unsafe}</td>
                  <td class="num">${esc(String(c.unwraps))}</td>
                  <td style="font-size:12px"><code>${esc(c.hotspot)}</code></td>
                  <td><span class="badge tone-${esc(c.tone || "info")}">${esc(c.health)}</span></td>
                </tr>`
              )
              .join("")}
          </tbody>
        </table>
      </div>
    </div>`;

    const realBenchHtml = renderSomaRealBenchmarks(data);
    return `${indexStrip}<div class="grid-main mt-16">${radarCard}${pillarsCard}</div>${realBenchHtml}${winsAndGaps}${crateTable}`;
  }

  function renderSomaRealBenchmarks(data) {
    const rb = data && data.realBenchmarks;
    if (!rb || typeof rb !== "object") return "";
    const renderTable = (rows) => {
      if (!Array.isArray(rows) || !rows.length) return "";
      return `<div class="table-wrap" style="overflow-x:auto"><table class="tbl">
        <thead><tr><th>Harness / 版本</th><th>通过</th><th>Pass@1</th><th>有效计费</th><th>估算费用</th><th>首轮 Prompt</th><th>轮次</th><th>耗时</th><th>工具错</th></tr></thead>
        <tbody>${rows.map((r) => {
          const cls = r[9] === "highlight" ? ' style="background:rgba(11,122,108,0.06)"' : r[9] === "muted" ? ' class="muted"' : "";
          return `<tr${cls}><td><strong>${esc(r[0])}</strong></td><td class="num">${esc(r[1])}</td><td class="num"><strong>${esc(r[2])}</strong></td><td class="num">${esc(r[3])}</td><td class="num">${esc(r[4])}</td><td class="num">${esc(r[5])}</td><td class="num">${esc(r[6])}</td><td class="num">${esc(r[7])}</td><td class="num">${esc(r[8])}</td></tr>`;
        }).join("")}</tbody>
      </table></div>`;
    };
    const v2 = rb.v2;
    const v3 = rb.v3;
    const splits = Array.isArray(v3?.splits) ? v3.splits : [];
    return `<section class="card mt-16">
      <div class="card-head">
        <div>
          <h3>真机多 Harness 盲测实证（${esc(rb.model || "deepseek-chat")} · ${esc(rb.tier || "REAL_MULTI_HARNESS")}）</h3>
          <p>${esc(rb.date || "")} · 合计 ${esc(rb.totalReceipts ?? 0)} 条真实回执 · ${esc(rb.secretScan || "")} · ${esc(rb.formula || "")}</p>
        </div>
        <span class="badge done">${esc(rb.totalReceipts ?? 0)} 真实回执</span>
      </div>
      ${v2 ? `<div style="margin-bottom:16px">
        <div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px;margin-bottom:6px">
          <strong style="font-size:13.5px">${esc(v2.title)}</strong>
        </div>
        ${renderTable(v2.rows)}
        <p class="small muted" style="margin-top:6px">${esc(v2.note || "")}</p>
      </div>` : ""}
      ${v3 ? `<div>
        <div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px;margin-bottom:6px">
          <strong style="font-size:13.5px">${esc(v3.title)}</strong>
        </div>
        ${renderTable(v3.rows)}
        ${splits.length ? `<div class="chips" style="margin-top:8px">${splits.map((s) => `<span class="chip">${esc(s[0])}: Soma ${esc(s[1])} vs Pi ${esc(s[2])}</span>`).join("")}</div>` : ""}
        <p class="small muted" style="margin-top:6px">${esc(v3.note || "")}</p>
      </div>` : ""}
    </section>`;
  }

  // ---------- 14-Dim Details & Local Rating Subtab ----------
  function renderSomaDims(model, ss) {
    const data = getSomaData();
    const m = data.meta || {};
    const enriched = model.dims.map((d) => {
      const ref = data.peerRef?.[d.name];
      const refVal = Array.isArray(ref) && ref[0] != null ? Number(ref[0]) : null;
      const diff = refVal != null ? Math.round((d.score - refVal) * 10) / 10 : null;
      const stepDiff = d.prevScore != null ? Math.round((d.score - d.prevScore) * 10) / 10 : 0;
      return { ...d, refVal, refCount: Array.isArray(ref) ? ref[1] : 0, diff, stepDiff };
    });

    const filtered = enriched.filter((d) => {
      if (ss.dimFilter === "changed") return d.stepDiff !== 0 || d.source === "local";
      if (ss.dimFilter === "weak") return d.score <= 5;
      if (ss.dimFilter === "behind") return d.diff != null && d.diff < 0;
      if (ss.dimFilter === "ahead") return d.diff != null && d.diff > 0;
      return true;
    });

    const chgCnt = enriched.filter((d) => d.stepDiff !== 0 || d.source === "local").length;
    const weakCnt = enriched.filter((d) => d.score <= 5).length;
    const behindCnt = enriched.filter((d) => d.diff != null && d.diff < 0).length;
    const aheadCnt = enriched.filter((d) => d.diff != null && d.diff > 0).length;

    const filterDefs = [
      ["all", `全部 (${enriched.length})`],
      ["changed", `本轮提升 (${chgCnt})`],
      ["weak", `短板 ≤5 (${weakCnt})`],
      ["behind", `落后同行 (${behindCnt})`],
      ["ahead", `领先同行 (${aheadCnt})`],
    ];

    return `<div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:12px">
        <div class="chips" style="display:flex;gap:6px;flex-wrap:wrap">
          ${filterDefs
            .map(
              ([k, label]) =>
                `<button type="button" class="chip${ss.dimFilter === k ? " active" : ""}" data-soma-dim-filter="${k}">${esc(label)}</button>`
            )
            .join("")}
        </div>
        <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">
          <span class="muted small">总分 <strong>${model.total}/${model.max}</strong>（vs ${esc(m.prevCommit || "上轮")} +${model.total - model.prevTotal}）· 本地记录 ${model.localCount} 条</span>
          <button type="button" class="btn btn-primary btn-sm" id="somaOpenRateBtn">记录评分</button>
          <button type="button" class="btn btn-line btn-sm" id="somaExportBtn">导出 JSON</button>
          <button type="button" class="btn btn-line btn-sm" id="somaImportBtn">导入 JSON</button>
          <input type="file" id="somaImportFile" accept=".json,application/json" style="display:none"/>
        </div>
      </div>

      <div class="table-wrap" style="overflow-x:auto">
        <table class="tbl">
          <thead>
            <tr>
              <th style="width:36px">#</th>
              <th style="min-width:165px">Harness 维度</th>
              <th style="min-width:150px">Soma 评分</th>
              <th style="width:94px">vs ${esc(m.prevCommit || "上轮")}</th>
              <th style="width:108px">vs HF 中位</th>
              <th>实测依据</th>
              <th style="min-width:190px">下步提升</th>
            </tr>
          </thead>
          <tbody>
            ${
              filtered.length
                ? filtered
                    .map(
                      (d) => `<tr>
                        <td class="muted">${d.idx}</td>
                        <td><strong>${esc(d.name)}</strong>${d.source === "local" ? `<span class="badge tone-info" style="margin-left:5px">本地</span>` : d.stepDiff > 0 ? `<span class="badge done" style="margin-left:5px">本轮</span>` : ""}</td>
                        <td>
                          <div style="display:flex;align-items:center;gap:8px">
                            <strong class="tone-${scoreTone(d.score)}" style="background:transparent">${d.score}</strong>
                            ${renderTicks(d.score)}
                          </div>
                        </td>
                        <td>${fmtDelta(d.stepDiff)}${d.prevScore != null ? `<div class="muted" style="font-size:11px">原分 ${d.prevScore}</div>` : ""}</td>
                        <td>${d.refVal != null ? `${fmtDelta(d.diff)}<div class="muted" style="font-size:11px">中位 ${d.refVal} (${d.refCount}家)</div>` : `<span class="muted">—</span>`}</td>
                        <td style="font-size:12.5px;line-height:1.5">${esc(d.evidence)}</td>
                        <td class="muted" style="font-size:12.5px;line-height:1.5">${esc(d.next)}</td>
                      </tr>`
                    )
                    .join("")
                : `<tr><td colspan="7" class="muted" style="text-align:center;padding:20px">当前筛选条件下无匹配维度</td></tr>`
            }
          </tbody>
        </table>
      </div>
    </div>`;
  }

  function openSomaRateModal() {
    let modal = $("#somaRateModal");
    if (!modal) {
      modal = document.createElement("div");
      modal.id = "somaRateModal";
      modal.style.cssText =
        "position:fixed;inset:0;background:rgba(16,38,68,0.52);display:none;align-items:center;justify-content:center;z-index:999;padding:16px";
      document.body.appendChild(modal);
    }
    const model = computeSomaModel();
    modal.innerHTML = `<div style="background:var(--surface);color:var(--ink);border:1px solid var(--line);border-radius:12px;max-width:780px;width:100%;max-height:86vh;display:flex;flex-direction:column;overflow:hidden;box-shadow:0 18px 48px rgba(16,38,68,.24)">
      <div style="display:flex;justify-content:space-between;align-items:center;padding:14px 16px;border-bottom:1px solid var(--line)">
        <div>
          <h3 style="margin:0">记录 Soma 14 维迭代评分</h3>
          <div class="muted small">仅保存变更项至 localStorage (${SOMA_STORAGE_KEY}) · 当前本地历史 ${model.localCount} 条</div>
        </div>
        <button type="button" class="btn btn-sm btn-line" data-sr-close aria-label="关闭">✕</button>
      </div>
      <div style="padding:12px 16px;overflow-y:auto;flex:1">
        <div style="display:grid;grid-template-columns:1fr 2fr;gap:8px;margin-bottom:12px">
          <input id="srRunId" class="input" type="text" placeholder="版本/Commit（可选）"/>
          <input id="srNote" class="input" type="text" placeholder="本轮实测备注（可选）"/>
        </div>
        <table class="tbl">
          <thead><tr><th>维度</th><th style="width:70px">当前</th><th style="width:86px">新分</th><th>新实证依据（可选）</th></tr></thead>
          <tbody>
            ${model.dims
              .map(
                (d) => `<tr data-sr-dim="${esc(d.name)}" data-sr-cur="${d.score}">
                  <td><strong>${d.idx}. ${esc(d.name)}</strong></td>
                  <td class="muted">${d.score}/10</td>
                  <td><input type="number" class="input sr-score" min="0" max="10" step="1" value="${d.score}" style="width:68px"/></td>
                  <td><input type="text" class="input sr-ev" placeholder="${esc(d.evidence.slice(0, 42))}"/></td>
                </tr>`
              )
              .join("")}
          </tbody>
        </table>
      </div>
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:12px 16px;border-top:1px solid var(--line);background:var(--surface-alt)">
        <button type="button" class="btn btn-sm btn-line" id="srUndoBtn"${model.localCount ? "" : " disabled"}>撤销上次记录 (${model.localCount})</button>
        <div style="display:flex;gap:8px">
          <button type="button" class="btn btn-sm btn-line" data-sr-close>取消</button>
          <button type="button" class="btn btn-sm btn-primary" id="srSaveBtn">保存评分</button>
        </div>
      </div>
    </div>`;

    const close = () => { modal.style.display = "none"; };
    modal.querySelectorAll("[data-sr-close]").forEach((b) => b.addEventListener("click", close));
    modal.onclick = (e) => { if (e.target === modal) close(); };
    modal.querySelector("#srSaveBtn")?.addEventListener("click", () => {
      const changes = {};
      modal.querySelectorAll("tr[data-sr-dim]").forEach((tr) => {
        const name = tr.getAttribute("data-sr-dim");
        const cur = Number(tr.getAttribute("data-sr-cur"));
        const nextScore = Math.max(0, Math.min(10, Math.round(Number(tr.querySelector(".sr-score")?.value))));
        const ev = (tr.querySelector(".sr-ev")?.value || "").trim();
        if (Number.isNaN(nextScore)) return;
        if (nextScore !== cur || ev) {
          changes[name] = { score: nextScore };
          if (ev) changes[name].evidence = ev;
        }
      });
      if (!Object.keys(changes).length) { toast("未检测到变更"); return; }
      const history = loadSomaLocalHistory();
      const now = new Date().toISOString();
      history.push({
        id: `soma-${Date.now()}`,
        ts: now,
        runId: (modal.querySelector("#srRunId")?.value || "").trim() || now.slice(0, 10),
        note: (modal.querySelector("#srNote")?.value || "").trim(),
        changes,
      });
      if (saveSomaLocalHistory(history)) {
        toast(`已保存 ${Object.keys(changes).length} 维 Soma 评分`);
        close();
        renderSoma();
      }
    });
    modal.querySelector("#srUndoBtn")?.addEventListener("click", () => {
      const history = loadSomaLocalHistory();
      if (!history.length) return;
      history.pop();
      if (saveSomaLocalHistory(history)) {
        toast("已撤销最近一次 Soma 评分记录");
        close();
        renderSoma();
      }
    });
    modal.style.display = "flex";
  }

  function renderSoma(requestedSub) {
    const root = $("#tab-soma");
    if (!root) return;
    const data = getSomaData();
    if (!data) {
      root.innerHTML = `<div class="card empty-state">未找到 Soma Harness 数据</div>`;
      return;
    }

    const ss = getSState();
    if (typeof requestedSub === "string" && ["peers", "overview", "dims"].includes(requestedSub)) {
      ss.subtab = requestedSub;
    }
    const model = computeSomaModel();
    if (!ss.selectedDim && model.dims.length) ss.selectedDim = model.dims[0].name;

    const m = data.meta || {};
    const subtabs = [
      ["peers", "HF 同行对照矩阵（8 家）"],
      ["overview", "Soma 复盘与 14 维雷达"],
      ["dims", "14 维明细与迭代记录"],
    ];

    let bodyHtml = "";
    if (ss.subtab === "overview") bodyHtml = renderSomaOverview(model, ss);
    else if (ss.subtab === "dims") bodyHtml = renderSomaDims(model, ss);
    else bodyHtml = renderSomaPeers(model, ss);

    root.innerHTML = `<div class="page-head">
      <div style="flex:1;min-width:260px">
        <h1>客户端 · Soma Harness 14 维评测与同行对比</h1>
        <p>${esc(`${m.branch} @ ${m.commit} · ${m.overallScore} / ${m.grade} (vs ${m.prevCommit}: +${Math.round((m.overallScore - m.prevOverallScore) * 10) / 10}) · 14 维 ${model.total}/${model.max} (+${model.total - model.prevTotal}) · ${m.testsPassed}/${m.testsPassed} 测试全绿`)}</p>
      </div>
      <div class="page-actions">
        <button type="button" class="btn sm ghost" data-route="client/arch">客户端架构 →</button>
        <button type="button" class="btn sm" id="somaCopyReportBtn">复制 Soma 复盘报告</button>
      </div>
    </div>
    <div class="subtabs" role="tablist" style="margin-bottom:14px">
      ${subtabs
        .map(
          ([k, label]) =>
            `<button type="button" role="tab" aria-selected="${ss.subtab === k}" class="subtab${ss.subtab === k ? " active" : ""}" data-soma-subtab="${k}">${esc(label)}</button>`
        )
        .join("")}
    </div>
    <div id="somaSubBody">${bodyHtml}</div>`;

    root.querySelector("#somaCopyReportBtn")?.addEventListener("click", () => {
      copySomaText(buildSomaReport(model), "已复制 Soma 复盘报告");
    });
    root.querySelectorAll("[data-soma-subtab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        ss.subtab = btn.getAttribute("data-soma-subtab") || "peers";
        renderSoma();
      });
    });
    root.querySelectorAll("[data-soma-jump]").forEach((btn) => {
      btn.addEventListener("click", () => {
        ss.subtab = btn.getAttribute("data-soma-jump") || "peers";
        renderSoma();
      });
    });
    root.querySelectorAll("[data-soma-peer-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        ss.peerFilter = btn.getAttribute("data-soma-peer-filter") || "all";
        renderSoma();
      });
    });
    root.querySelector("#somaPeerPick")?.addEventListener("change", (e) => {
      ss.peerPick = e.target.value;
      renderSoma();
    });
    root.querySelectorAll("[data-soma-peer-cell]").forEach((btn) => {
      btn.addEventListener("click", () => {
        openSomaPeerCellModal(btn.getAttribute("data-soma-peer-cell"), Number(btn.getAttribute("data-soma-peer-idx")), model);
      });
    });
    root.querySelectorAll("[data-soma-peer-head]").forEach((th) => {
      th.addEventListener("click", () => {
        openSomaPeerInfoModal(Number(th.getAttribute("data-soma-peer-head")));
      });
    });
    root.querySelectorAll("[data-soma-radar-dim]").forEach((el) => {
      el.addEventListener("click", () => {
        ss.selectedDim = el.getAttribute("data-soma-radar-dim") || "";
        renderSoma();
      });
    });
    root.querySelectorAll("[data-soma-radar-layer]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const k = btn.getAttribute("data-soma-radar-layer");
        if (k) ss.radarLayers[k] = !ss.radarLayers[k];
        renderSoma();
      });
    });
    root.querySelectorAll("[data-soma-copy-action]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const cmd = data.retrospective?.actions?.[Number(btn.getAttribute("data-soma-copy-action"))]?.cmd;
        if (cmd) copySomaText(cmd, "已复制命令");
      });
    });
    root.querySelectorAll("[data-soma-crate-sort]").forEach((th) => {
      th.addEventListener("click", () => {
        const key = th.getAttribute("data-soma-crate-sort");
        if (!key) return;
        if (ss.crateSort.key === key) ss.crateSort.dir = ss.crateSort.dir === "asc" ? "desc" : "asc";
        else ss.crateSort = { key, dir: key === "name" || key === "layer" || key === "hotspot" ? "asc" : "desc" };
        renderSoma();
      });
    });
    root.querySelectorAll("[data-soma-dim-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        ss.dimFilter = btn.getAttribute("data-soma-dim-filter") || "all";
        renderSoma();
      });
    });
    root.querySelector("#somaOpenRateBtn")?.addEventListener("click", openSomaRateModal);
    root.querySelector("#somaExportBtn")?.addEventListener("click", () => {
      const payload = JSON.stringify({ version: 1, key: SOMA_STORAGE_KEY, exportedAt: new Date().toISOString(), reviews: loadSomaLocalHistory() }, null, 2);
      try {
        const blob = new Blob([payload], { type: "application/json" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = `soma-harness-reviews-${new Date().toISOString().slice(0, 10)}.json`;
        document.body.appendChild(a);
        a.click();
        a.remove();
        URL.revokeObjectURL(url);
        toast("已导出 Soma 评分记录");
      } catch {
        copySomaText(payload, "已复制评分 JSON");
      }
    });
    root.querySelector("#somaImportBtn")?.addEventListener("click", () => {
      root.querySelector("#somaImportFile")?.click();
    });
    root.querySelector("#somaImportFile")?.addEventListener("change", (e) => {
      const file = e.target.files?.[0];
      if (!file) return;
      const reader = new FileReader();
      reader.onload = () => {
        try {
          const parsed = JSON.parse(String(reader.result || ""));
          const list = Array.isArray(parsed) ? parsed : Array.isArray(parsed?.reviews) ? parsed.reviews : null;
          if (!list) { toast("JSON 格式无效"); return; }
          const valid = list.filter((x) => x && typeof x === "object" && x.changes && typeof x.changes === "object");
          if (saveSomaLocalHistory(valid)) {
            toast(`已导入 ${valid.length} 条记录`);
            renderSoma();
          }
        } catch {
          toast("无法解析 JSON");
        }
      };
      reader.readAsText(file);
    });
  }

  registerTab("soma", renderSoma);
})();
/* SOMA_HARNESS_MODULE_END */
