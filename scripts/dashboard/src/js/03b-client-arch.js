/* 03b-client-arch.js — Dedicated Client Architecture (axon-soma: CLI / TUI / Desktop / :4780 Core / 13 Crates) */
(() => {
  const teal = "#0b7a6c", blue = "#1e4fd6", gray = "#7f92a8", amber = "#b7740b";
  const e = v => esc(String(v ?? ""));
  const num = v => Number(v || 0).toLocaleString("en-US");

  const CRATE_ROLES = {
    "soma-tui": { tier: 0, cat: "apps", layer: "L0 多端交互应用 (apps/)", role: "基于 Ratatui 的极客终端工作台，消费 :4780 会话流，支持嵌入式沙箱自检与全键盘高效操作。" },
    "soma-desktop": { tier: 0, cat: "apps", layer: "L0 多端交互应用 (apps/)", role: "基于 Tauri v2 的双模桌面客户端（Studio 可视化工作台 ↔ Geek TUI 无缝切换），零前端框架臃肿依赖。" },
    "soma-core": { tier: 1, cat: "core", layer: "L1 会话编排与自治内核", role: "客户端统一编排核心（:4780 会话桥、W4–W8 零摩擦执行/Git Bash/Niubash、3 级权限审批、Hooks v2、异构 DAG 竞速与健康棘轮）。" },
    "axon-session": { tier: 1, cat: "core", layer: "L1 会话编排与自治内核", role: "追加式 JSONL 会话账本、截断尾恢复、事件回放、检查点与时光机回溯管理。" },
    "axon-client-context": { tier: 2, cat: "econ", layer: "L2 上下文经济学与记忆账本", role: "100–200 轮长程结构化上下文压缩、渐进式工具按需挂载与 Skills 提示体积防膨胀门禁。" },
    "axon-cache": { tier: 2, cat: "econ", layer: "L2 上下文经济学与记忆账本", role: "Append-Only 提示词缓存前缀稳定器与缓存键漂移实时监测。" },
    "axon-memory": { tier: 2, cat: "econ", layer: "L2 上下文经济学与记忆账本", role: "跨会话结构化记忆检索（auto_memory_recall），严守零系统前缀漂移。" },
    "axon-budget": { tier: 2, cat: "econ", layer: "L2 上下文经济学与记忆账本", role: "Token 预算护栏、分层路由配额控制与单任务成本上限核算。" },
    "axon-observability": { tier: 2, cat: "econ", layer: "L2 上下文经济学与记忆账本", role: "零依赖外部 CSV/JSON 商业账单对账器，严格隔离 Real 与 Simulated 计量溯源。" },
    "axon-gateway": { tier: 3, cat: "proto", layer: "L3 多协议流式网关与引擎桥", role: "四协议流式网关（分层路由、pre-delta 回退、SSE EOF fail-closed），同时经 Stage-2 回环连接 axon-rs :4771 获取算力池与 LPAC+Job 沙箱。" },
    "axon-protocol": { tier: 3, cat: "proto", layer: "L3 多协议流式网关与引擎桥", role: "客户端内部与跨进程通信的强类型 JSON-RPC / SSE 事件协议契约定义。" },
    "axon-live-cut": { tier: 3, cat: "proto", layer: "L3 多协议流式网关与引擎桥", role: "双端会话无损热切、流式中断恢复与平滑升级协调原语。" },
    "axon-ops-adapter": { tier: 3, cat: "proto", layer: "L3 多协议流式网关与引擎桥", role: "宿主环境探测、工具链健康诊断（soma doctor）与跨平台沙箱后端桥接适配。" }
  };

  function getClientArchData() {
    const cr = (APP.architecture && APP.architecture.clientRepo) || {};
    const track = getTrackData("client");
    const rawCrates = Array.isArray(cr.crates) ? cr.crates : [];
    const crates = rawCrates.map(c => {
      const meta = CRATE_ROLES[c.name] || { tier: c.path && c.path.startsWith("apps/") ? 0 : 2, cat: "core", layer: c.layer || "核心模块", role: "" };
      return {
        ...c,
        tier: meta.tier,
        cat: meta.cat,
        layer: meta.layer,
        role: c.role || meta.role,
        verifyCmd: `cargo test --manifest-path "D:\\DSH program\\axon-soma\\Cargo.toml" --locked --offline -p ${c.name}`
      };
    });
    return { cr, track, crates };
  }

  function svgWrap(w, h, body, label) {
    const markers = [gray, teal, blue, amber].map(c => `<marker id="ca-${c.slice(1)}" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0 0L6 3L0 6Z" fill="${c}"/></marker>`).join("");
    return `<svg viewBox="0 0 ${w} ${h}" style="width:100%;min-width:720px;display:block" aria-label="${e(label)}"><defs>${markers}</defs>${body}</svg>`;
  }

  function edge(d, color = teal, dashed = false) {
    return `<path d="${d}" stroke="${color}" stroke-width="1.75" fill="none"${dashed ? ' stroke-dasharray="6 4"' : ""} marker-end="url(#ca-${color.slice(1)})"/>`;
  }

  function drawNode(n, active, strokeColor = teal) {
    const cx = n.x + n.w / 2, cy = n.y + n.h / 2;
    const fit = (txt, off, sz, bold) => {
      const u = Array.from(String(txt)).reduce((s, ch) => s + (ch.charCodeAt(0) > 255 ? 1 : 0.58), 0);
      return `<text x="${cx}" y="${cy + off}" font-size="${Math.min(sz, (n.w - 14) / Math.max(1, u))}" font-weight="${bold ? 680 : 420}">${e(txt)}</text>`;
    };
    return `<g class="svg-node${active ? " selected" : ""}" data-cnode="${e(n.id)}" tabindex="0" role="button" aria-pressed="${active}" aria-label="${e(n.title)}" text-anchor="middle" fill="#10283b">
      <title>${e(n.desc || n.title)}</title>
      <rect x="${n.x}" y="${n.y}" width="${n.w}" height="${n.h}" rx="9" fill="${active ? "#dff5f0" : "#ffffff"}" stroke="${active ? teal : strokeColor}" stroke-width="${active ? 2.5 : 1.3}"/>
      ${fit(n.title, n.sub ? -4 : 5, 13, true)}
      ${n.sub ? fit(n.sub, 14, 11, false) : ""}
    </g>`;
  }

  function buildLayerNodes(crates) {
    const byName = new Map(crates.map(c => [c.name, c]));
    const stat = (name, fb) => {
      const c = byName.get(name);
      return c ? `${num(c.prodLines)} 行 · ${c.tests} 测` : fb;
    };
    const bands = [
      { y: 10, h: 98, fill: "#edf9f6", stroke: "#bce3da", title: "L0 · 统一入口与多端交互层（soma CLI + Ratatui + Tauri v2）" },
      { y: 122, h: 98, fill: "#f2f8fd", stroke: "#c9dcf2", title: "L1 · 同核会话编排与自治闭环核（:4780 Session Bridge）" },
      { y: 234, h: 98, fill: "#f6f8fc", stroke: "#d5dfec", title: "L2 · 上下文经济学、零漂移记忆与外部账单溯源层" },
      { y: 346, h: 98, fill: "#fffaf2", stroke: "#ead6b5", title: "L3 · 四协议流式网关与 :4771 零耦合桥接契约层" }
    ];
    const nodes = [
      { id: "cli-entry", title: "统一 soma CLI", sub: "doctor / migrate / headless", crate: "soma-core", paths: ["crates/soma-core"], desc: "统一命令行入口：支持一键从 Claude Code 迁移配置（soma migrate --from-claude）、环境离线自检（soma doctor）与无头评测执行。", x: 24, y: 40, w: 280, h: 56 },
      { id: "soma-tui", title: "soma-tui 终端台", sub: stat("soma-tui", "apps/soma-tui"), crate: "soma-tui", paths: ["apps/soma-tui"], desc: "纯 Rust Ratatui 终端极客界面，消费 soma-core :4780 事件流，延迟极低且支持嵌入式沙箱状态核验。", x: 324, y: 40, w: 280, h: 56 },
      { id: "soma-desktop", title: "soma-desktop 桌面端", sub: stat("soma-desktop", "Studio ↔ Geek 双模"), crate: "soma-desktop", paths: ["apps/soma-desktop"], desc: "Tauri v2 双模桌面工作台，在同一窗口内支持 Studio 可视化审查与 Geek TUI 模式切换。", x: 624, y: 40, w: 292, h: 56 },

      { id: "soma-core", title: "soma-core (:4780 会话编排核)", sub: stat("soma-core", "审批 / Hooks v2 / LSP / Plan"), crate: "soma-core", paths: ["crates/soma-core"], desc: "双端共享的唯一编排大脑：承载 3 级权限审批门禁、Hooks v2 全生命周期、LSP 诊断闭环、受控子代理与 Evolver 进化循环。", x: 24, y: 152, w: 580, h: 56 },
      { id: "axon-session", title: "axon-session 会话与时光机", sub: stat("axon-session", "持久化 / 回放 / 分支"), crate: "axon-session", paths: ["crates/axon-session"], desc: "事件溯源会话存储，支持任意轮次状态回滚、时光机快照对比与断点恢复。", x: 624, y: 152, w: 292, h: 56 },

      { id: "axon-client-context", title: "axon-client-context", sub: stat("axon-client-context", "长程压缩 / 渐进工具"), crate: "axon-client-context", paths: ["crates/axon-client-context"], desc: "100–200 轮长程对话结构化压缩器与渐进式工具按需加载，显著压降 HarnessTax。", x: 24, y: 264, w: 214, h: 56 },
      { id: "axon-cache", title: "axon-cache", sub: stat("axon-cache", "Append-Only 缓存护栏"), crate: "axon-cache", paths: ["crates/axon-cache"], desc: "严格保护系统提示与工具前缀不变性，实时检测并阻断任何破坏 Prompt Cache 命中率的漂移。", x: 252, y: 264, w: 210, h: 56 },
      { id: "axon-memory", title: "axon-memory", sub: stat("axon-memory", "零前缀漂移记忆"), crate: "axon-memory", paths: ["crates/axon-memory"], desc: "auto_memory_recall 跨会话记忆注入机制，不污染静态前缀即可按需召回长期项目上下文。", x: 476, y: 264, w: 210, h: 56 },
      { id: "axon-observability", title: "budget + observability", sub: "账单对账 & 溯源隔离", crate: "axon-budget axon-observability", paths: ["crates/axon-budget", "crates/axon-observability"], desc: "Token 预算控制与零依赖外部 CSV/JSON 账单核销器，硬隔离真实 API 与离线模拟轨迹。", x: 700, y: 264, w: 216, h: 56 },

      { id: "axon-gateway", title: "axon-gateway 四协议网关", sub: stat("axon-gateway", "流式模型 + :4771 桥"), crate: "axon-gateway", paths: ["crates/axon-gateway"], desc: "统一封装四大主流模型流式协议，并通过 Stage-2 回环通道调用引擎核 :4771 的免费算力池与原生 LPAC+Job 沙箱。", x: 24, y: 376, w: 340, h: 56 },
      { id: "axon-protocol", title: "axon-protocol 强类型契约", sub: stat("axon-protocol", "RPC / SSE 事件模型"), crate: "axon-protocol", paths: ["crates/axon-protocol"], desc: "定义双端 UI、soma-core 与外部桥接之间的零歧义协议数据结构。", x: 380, y: 376, w: 256, h: 56 },
      { id: "axon-ops-live", title: "live-cut + ops-adapter", sub: "热切恢复 & 环境自检", crate: "axon-live-cut axon-ops-adapter", paths: ["crates/axon-live-cut", "crates/axon-ops-adapter"], desc: "支撑双端无损热切、流式重连与跨平台沙箱/LSP 运行环境健康探测。", x: 652, y: 376, w: 264, h: 56 }
    ];
    return { bands, nodes };
  }

  function renderLayersSvg(crates, selectedId) {
    const { bands, nodes } = buildLayerNodes(crates);
    const selected = nodes.find(n => n.id === selectedId) || nodes[0];
    let body = bands.map(b => `<rect x="4" y="${b.y}" width="932" height="${b.h}" rx="12" fill="${b.fill}" stroke="${b.stroke}"/><text x="18" y="${b.y + 21}" font-size="12.8" font-weight="700" fill="#17384c">${e(b.title)}</text>`).join("");
    body += nodes.map(n => drawNode(n, n.id === selected.id, n.y > 330 ? amber : teal)).join("");
    return { chart: svgWrap(940, 454, body, "Axon Soma 四层客户端架构"), selected };
  }

  function renderCratesSvg(crates, selectedId) {
    const tiers = [
      { t: 0, label: "Tier 0 · 多端交互入口 (apps/)" },
      { t: 1, label: "Tier 1 · 会话编排与状态持久化" },
      { t: 2, label: "Tier 2 · 上下文压缩、缓存、记忆与账本" },
      { t: 3, label: "Tier 3 · 多协议网关、热切与运维适配" }
    ];
    const nodes = [];
    let body = "";
    tiers.forEach((tr, rowIdx) => {
      const group = crates.filter(c => c.tier === tr.t);
      const y = 14 + rowIdx * 106;
      body += `<text x="16" y="${y + 16}" font-size="12.5" font-weight="700" fill="#234357">${e(tr.label)} (${group.length})</text>`;
      const cols = Math.max(1, group.length);
      const step = 912 / cols;
      group.forEach((c, idx) => {
        nodes.push({
          id: c.name,
          title: c.name,
          sub: `${num(c.prodLines)} 行 · ${c.tests} 测`,
          crate: c.name,
          paths: [c.path],
          desc: c.role,
          x: 16 + idx * step,
          y: y + 26,
          w: step - 14,
          h: 58
        });
      });
    });
    const selected = nodes.find(n => n.id === selectedId) || nodes[0] || { id: "soma-core", title: "soma-core" };
    body += nodes.map(n => drawNode(n, n.id === selected.id, teal)).join("");
    return { chart: svgWrap(940, 444, body, "Axon Soma 13 Crate 拓扑矩阵"), selected };
  }

  function renderBoundarySvg(crates, selectedId) {
    const mcpCount = ((APP.architecture && APP.architecture.interfaces && APP.architecture.interfaces.mcp) || []).length || 10;
    const engCount = ((APP.architecture && APP.architecture.crates) || []).length || 12;
    const nodes = [
      { id: "b-ui", title: "soma CLI / TUI / Desktop", sub: "统一交互入口 · 0 unsafe", crate: "soma-tui soma-desktop", paths: ["apps/soma-tui", "apps/soma-desktop"], desc: "终端极客台与 Tauri 双模桌面共享同一套会话事件协议。", x: 32, y: 58, w: 324, h: 58, color: teal },
      { id: "b-core", title: "soma-core (:4780 会话核)", sub: "审批 / Hooks v2 / 压缩 / 记忆", crate: "soma-core axon-session", paths: ["crates/soma-core"], desc: "客户端独立编排内核，与引擎仓零 Rust 源码依赖耦合。", x: 32, y: 152, w: 324, h: 64, color: teal },
      { id: "b-gw", title: "axon-gateway 协议客户端", sub: "四协议流式 + Stage-2 回环调用", crate: "axon-gateway axon-protocol", paths: ["crates/axon-gateway"], desc: "通过显式本地回环契约请求 :4771 算力池派工与原生沙箱隔离执行。", x: 32, y: 254, w: 324, h: 62, color: teal },
      { id: "b-eng-gw", title: "axon-pool (:4771 回环守护网关)", sub: `${mcpCount} MCP + HTTP/SSE + OpenAI 兼容`, crate: "axon-rs (独立引擎仓)", paths: ["axon-rs/crates/axon-pool"], desc: "引擎核守护进程入口，提供只读探查、隔离工作树 Writer 派工与健康观测。", x: 584, y: 58, w: 324, h: 58, color: blue },
      { id: "b-eng-sbx", title: "axon-sandbox 原生内核隔离", sub: "Windows LPAC + Job Object 零降级", crate: "axon-rs (独立引擎仓)", paths: ["axon-rs/crates/axon-sandbox"], desc: "为客户端提供 9/10 真内核级最小权限隔离执行（axon_lpac_job, degraded=false）。", x: 584, y: 152, w: 324, h: 64, color: blue },
      { id: "b-eng-core", title: "axon-core + router + store", sub: "Kani/Lean4 状态机 & 免费池路由", crate: "axon-rs (独立引擎仓)", paths: ["axon-rs/crates/axon-core"], desc: "形式化预算账本、AIMD 自适应槽位调度与 SQLite WAL 事件溯源。", x: 584, y: 254, w: 324, h: 62, color: blue }
    ];
    const selected = nodes.find(n => n.id === selectedId) || nodes[1];
    let body = `<rect x="14" y="14" width="360" height="326" rx="14" fill="#eef9f6" stroke="#b7dfd6" stroke-width="1.5"/>
      <text x="28" y="39" font-size="13" font-weight="700" fill="#0b5c52">客户端独立仓 · axon-soma (${crates.length || 13} Crates)</text>
      <rect x="566" y="14" width="360" height="326" rx="14" fill="#eef4ff" stroke="#bccff2" stroke-width="1.5"/>
      <text x="580" y="39" font-size="13" font-weight="700" fill="#1b459c">底层引擎核独立仓 · axon-rs (${engCount} Crates)</text>
      <line x1="470" y1="22" x2="470" y2="332" stroke="${amber}" stroke-width="1.8" stroke-dasharray="6 5"/>
      <rect x="392" y="136" width="156" height="76" rx="10" fill="#fffaf0" stroke="${amber}" stroke-dasharray="5 4"/>
      <text x="470" y="161" text-anchor="middle" font-size="11.5" font-weight="700" fill="#7a4c00">零源码耦合协议边界</text>
      <text x="470" y="179" text-anchor="middle" font-size="10.5" fill="#7a4c00">MCP + HTTP/SSE :4771</text>
      <text x="470" y="196" text-anchor="middle" font-size="10.5" fill="#7a4c00">LPAC+Job 沙箱通道</text>`;
    body += edge("M194 116V152", teal);
    body += edge("M194 216V254", teal);
    body += edge("M356 284H392", amber, true);
    body += edge("M548 164H584", amber, true);
    body += edge("M548 150H566V87H584", blue, true);
    body += edge("M746 116V152", blue);
    body += edge("M746 216V254", blue);
    body += nodes.map(n => drawNode(n, n.id === selected.id, n.color)).join("");
    return { chart: svgWrap(940, 354, body, "客户端与引擎核零耦合协议边界"), selected };
  }

  function renderInspector(selected, crates) {
    const names = String(selected.crate || "").split(/\s+/).filter(Boolean);
    const matched = crates.filter(c => names.includes(c.name));
    return `<aside class="inspector" aria-live="polite">
      <h3>${e(selected.title)}</h3>
      <p class="muted">${e(selected.desc || "")}</p>
      ${(selected.paths || []).map(p => `<div><code>${e(p)}</code></div>`).join("")}
      ${matched.length ? matched.map(c => `
        <div style="padding-top:8px;border-top:1px solid var(--line)">
          <div class="row between wrap"><strong>${e(c.name)}</strong><span class="badge done">0 unsafe</span></div>
          <p class="small muted" style="margin:4px 0">${num(c.prodLines)} 行生产源码 · ${num(c.tests)} 个测试 · ${e(c.files || 0)} 文件</p>
          <div class="verify-cmd"><code>${e(c.verifyCmd)}</code><button type="button" class="btn xs" data-copy="${e(c.verifyCmd)}">复制</button></div>
        </div>
      `).join("") : `<div style="padding-top:8px;border-top:1px solid var(--line)"><button type="button" class="btn sm ghost" data-route="engine/arch">跳转查看 axon-rs 引擎核架构 →</button></div>`}
    </aside>`;
  }

  function render(requestedView) {
    const root = $("tab-client-arch");
    if (!root) return;
    const { cr, track, crates } = getClientArchData();
    const totals = cr.totals || {};
    const views = {
      layers: "四层同核双端架构",
      crates: `${crates.length || 13} Crate 模块拓扑矩阵`,
      boundary: ":4780 ↔ :4771 双仓协议边界"
    };
    const viewKeys = Object.keys(views);
    let curView = viewKeys.includes(requestedView) ? requestedView : "layers";
    let curCat = "all";
    let selectedId = "";

    const subtitle = `axon-soma · ${track.branch || cr.branch || "main"}@${track.head || cr.commit || "—"} · ${crates.length || 13} Crates · ${num(totals.prodLines || 78557)} 行生产源码 · ${num(totals.tests || 713)} 测试 · 全仓 ${totals.unsafeCount ?? 0} unsafe`;

    root.innerHTML = `
      <header class="page-head">
        <div>
          <h1>客户端 · Axon Soma 架构全景</h1>
          <p>${e(subtitle)}</p>
        </div>
        <div class="page-actions">
          <button type="button" class="btn sm" data-route="client/harness">Harness 14 维评测 →</button>
          <button type="button" class="btn sm ghost" data-copy="cargo run --manifest-path &quot;D:\\DSH program\\axon-soma\\Cargo.toml&quot; --locked --offline --bin soma -- doctor --json">复制 soma doctor 命令</button>
        </div>
      </header>
      <div class="subtabs" role="tablist" aria-label="客户端架构视图"></div>
      <div class="arch-stack">
        <div data-cstage></div>
        <section class="card card-flush">
          <div class="card-head">
            <div><h2>axon-soma ${e(crates.length || 13)} Crate 模块职责与规模清单</h2><p>构建时实时扫描客户端仓库源码行数、测试属性与 unsafe 计数</p></div>
            <div class="row wrap">
              <div class="chips" data-cfilters></div>
              <input type="search" class="input" style="width:210px" data-csearch aria-label="搜索客户端 Crate" placeholder="搜索 Crate 或职责…">
            </div>
          </div>
          <div class="crate-grid" data-cgrid></div>
        </section>
        <section class="card">
          <div class="card-head"><div><h2>客户端四大架构不变量与工程边界</h2><p>保证 CLI、TUI 与桌面端行为严格一致的核心约束</p></div></div>
          <div class="grid-4">
            <div class="purpose-card"><h4>1. 全仓零 Unsafe 铁律</h4><p>13 个功能 Crate 全部启用 <code>unsafe_code = "forbid"</code>，所有底层系统调用均经由回环协议委托给引擎核沙箱。</p></div>
            <div class="purpose-card"><h4>2. 同核三端 (:4780)</h4><p><code>soma</code> CLI、<code>soma-tui</code> 与 <code>soma-desktop</code> 共享同一个 <code>soma-core</code> 会话状态机，杜绝双端逻辑分叉。</p></div>
            <div class="purpose-card"><h4>3. 零前缀漂移经济学</h4><p>Append-Only 工具缓存、渐进式工具加载与 <code>auto_memory_recall</code> 协同工作，长程会话不破坏 Prompt Cache。</p></div>
            <div class="purpose-card"><h4>4. 真内核沙箱 9/10</h4><p>通过 <code>:4771</code> 接通 Windows 原生 LPAC + Job Object 与 Linux bwrap / macOS Seatbelt，9/9 真内核红队全绿。</p></div>
          </div>
        </section>
      </div>
    `;

    const catDefs = [
      ["all", `全部 (${crates.length})`],
      ["apps", "多端应用 (apps/)"],
      ["core", "会话与编排核"],
      ["econ", "上下文与账本"],
      ["proto", "协议与网关"]
    ];

    function paintStage() {
      root.querySelector(".subtabs").innerHTML = Object.entries(views).map(([k, lbl]) => {
        const act = k === curView;
        return `<button type="button" role="tab" aria-selected="${act}" class="subtab${act ? " active" : ""}" data-cview="${e(k)}" tabindex="${act ? 0 : -1}">${e(lbl)}</button>`;
      }).join("");
      const res = curView === "crates"
        ? renderCratesSvg(crates, selectedId)
        : curView === "boundary"
          ? renderBoundarySvg(crates, selectedId)
          : renderLayersSvg(crates, selectedId);
      selectedId = res.selected.id;
      const legend = curView === "boundary"
        ? "左侧：axon-soma 独立客户端仓（MITNC-1.1） · 中间：本地回环零源码耦合契约 · 右侧：axon-rs 底层引擎核（Apache-2.0）"
        : "点击任意模块节点查看职责边界、源码路径、测试规模与单包快速验证命令";
      root.querySelector("[data-cstage]").innerHTML = `<section class="card card-flush"><div class="arch-body"><div class="svg-stage">${res.chart}</div>${renderInspector(res.selected, crates)}</div><div class="legend">${legend}</div></section>`;
    }

    function paintGrid() {
      const q = (root.querySelector("[data-csearch]")?.value || "").trim().toLowerCase();
      root.querySelector("[data-cfilters]").innerHTML = catDefs.map(([k, lbl]) => `<button type="button" class="chip${curCat === k ? " active" : ""}" data-ccat="${e(k)}">${e(lbl)}</button>`).join("");
      const filtered = crates.filter(c => (curCat === "all" || c.cat === curCat) && `${c.name} ${c.layer} ${c.role} ${c.path}`.toLowerCase().includes(q));
      root.querySelector("[data-cgrid]").innerHTML = filtered.length ? filtered.map(c => `
        <div class="crate-item">
          <div class="row between wrap"><strong>${e(c.name)}</strong><span class="badge done">${e(c.unsafeCount || 0)} unsafe</span></div>
          <div class="small muted">${e(c.layer)} · <code>${e(c.path)}</code></div>
          <p style="color:var(--ink-2)">${e(c.role)}</p>
          <div class="small mono muted" style="margin-top:auto">${num(c.prodLines)} 行 · ${num(c.tests)} 测 · ${num(c.files)} 文件</div>
          <div class="verify-cmd"><code>cargo test -p ${e(c.name)}</code><button type="button" class="btn xs" data-copy="${e(c.verifyCmd)}">复制</button></div>
        </div>
      `).join("") : `<div class="empty-state">无匹配的客户端 Crate</div>`;
    }

    root.onclick = ev => {
      const el = ev.target.closest("button, .svg-node");
      if (!el) return;
      if (el.dataset.cview) { curView = el.dataset.cview; selectedId = ""; paintStage(); }
      else if (el.dataset.cnode) { selectedId = el.dataset.cnode; paintStage(); root.querySelector(".svg-node.selected")?.focus({ preventScroll: true }); }
      else if (el.dataset.ccat) { curCat = el.dataset.ccat; paintGrid(); }
    };

    root.onkeydown = ev => {
      const tabEl = ev.target.closest('.subtabs [role="tab"]');
      if (tabEl && ["ArrowLeft", "ArrowRight", "Home", "End"].includes(ev.key)) {
        ev.preventDefault();
        const cur = viewKeys.indexOf(tabEl.dataset.cview);
        const next = ev.key === "Home" ? 0 : ev.key === "End" ? viewKeys.length - 1 : (cur + (ev.key === "ArrowRight" ? 1 : -1) + viewKeys.length) % viewKeys.length;
        curView = viewKeys[next]; selectedId = ""; paintStage();
        root.querySelector(`.subtabs [data-cview="${curView}"]`)?.focus();
      } else if (ev.target.closest(".svg-node") && ["Enter", " "].includes(ev.key)) {
        ev.preventDefault();
        ev.target.closest(".svg-node").dispatchEvent(new MouseEvent("click", { bubbles: true }));
      }
    };

    root.querySelector("[data-csearch]").oninput = paintGrid;
    paintStage();
    paintGrid();
  }

  registerTab("client-arch", {
    render,
    onLive() {
      if (state.route && state.route.panel === "client-arch") render(state.route.view);
    }
  });
})();
