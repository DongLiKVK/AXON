/* 03c-site-arch.js — Dedicated Official Website Architecture (axonsoma.com / axon-soma-site) */
(() => {
  const indigo = "#5236cc", teal = "#0b7a6c", amber = "#b7740b", gray = "#7f92a8";
  const e = v => esc(String(v ?? ""));

  function svgWrap(w, h, body, label) {
    const markers = [indigo, teal, amber, gray].map(c => `<marker id="sa-${c.slice(1)}" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0 0L6 3L0 6Z" fill="${c}"/></marker>`).join("");
    return `<svg viewBox="0 0 ${w} ${h}" style="width:100%;min-width:720px;display:block" aria-label="${e(label)}"><defs>${markers}</defs>${body}</svg>`;
  }

  function edge(d, color = indigo, dashed = false) {
    return `<path d="${d}" stroke="${color}" stroke-width="1.8" fill="none"${dashed ? ' stroke-dasharray="6 4"' : ""} marker-end="url(#sa-${color.slice(1)})"/>`;
  }

  function drawNode(n, active, stroke = indigo) {
    const cx = n.x + n.w / 2, cy = n.y + n.h / 2;
    const fit = (txt, off, sz, bold) => {
      const u = Array.from(String(txt)).reduce((s, ch) => s + (ch.charCodeAt(0) > 255 ? 1 : 0.58), 0);
      return `<text x="${cx}" y="${cy + off}" font-size="${Math.min(sz, (n.w - 14) / Math.max(1, u))}" font-weight="${bold ? 680 : 420}">${e(txt)}</text>`;
    };
    return `<g class="svg-node${active ? " selected" : ""}" data-snode="${e(n.id)}" tabindex="0" role="button" aria-pressed="${active}" aria-label="${e(n.title)}" text-anchor="middle" fill="#1b163b">
      <title>${e(n.desc || n.title)}</title>
      <rect x="${n.x}" y="${n.y}" width="${n.w}" height="${n.h}" rx="9" fill="${active ? "#efeaff" : "#ffffff"}" stroke="${active ? indigo : stroke}" stroke-width="${active ? 2.5 : 1.3}"/>
      ${fit(n.title, n.sub ? -4 : 5, 13, true)}
      ${n.sub ? fit(n.sub, 14, 11, false) : ""}
    </g>`;
  }

  function renderSiteLayersSvg(siteTrack, selectedId) {
    const m = siteTrack.metrics || {};
    const lb = m.leaderboard || {};
    const bands = [
      { y: 10, h: 96, fill: "#f3f0ff", stroke: "#d2c8fa", title: "L0 · 全球边缘 TLS 与严格安全源站网关层（deploy/）" },
      { y: 120, h: 96, fill: "#f5f8ff", stroke: "#cddbf5", title: "L1 · 零构建纯静态双语无注入视图层（public/ · 0 CDN · 0 innerHTML）" },
      { y: 230, h: 96, fill: "#eef9f6", stroke: "#bde2d9", title: "L2 · 透明分层静态数据契约与脱敏轨迹层（public/data/）" },
      { y: 340, h: 96, fill: "#fffaf2", stroke: "#ebd6b3", title: "L3 · 纯 Python 标准库脱敏发布器与 20 项门禁审计层（scripts/ & tests/）" }
    ];
    const nodes = [
      { id: "cf-edge", title: "Cloudflare Full (strict)", sub: "Origin TLS · TDM-Reservation: 1", paths: ["docs/DEPLOY-KR-CLOUDFLARE.md"], cmd: "", desc: "全球边缘缓存加速与双向严格 Origin 证书校验，声明 TDM-Reservation: 1 保护评测资产。", x: 24, y: 38, w: 430, h: 56, color: indigo },
      { id: "kr-nginx", title: "韩国源站 Nginx 安全网关", sub: "script-src 'self'; style-src 'self'", paths: ["deploy/nginx-soma.conf"], cmd: "", desc: "生产级强化响应头配置：严格 CSP 阻断一切内联脚本与外部域加载，静态 JSON 与轨迹强校验。", x: 476, y: 38, w: 440, h: 56, color: indigo },

      { id: "pub-shell", title: "index.html + styles.css", sub: `${m.publicFiles || 38} 静态文件 · 明暗主题`, paths: ["public/index.html", "public/styles.css"], cmd: 'python -I -B -X utf8 -m http.server --directory "D:\\DSH program\\axon-soma-site\\public" 8080', desc: "零打包器纯手工语义化 HTML 与响应式 CSS 变量系统，原生支持系统/浅色/深色模式与 Sticky 表格。", x: 24, y: 148, w: 214, h: 56, color: indigo },
      { id: "pub-i18n", title: "i18n.js 中英双语引擎", sub: "zh-CN / en 键值 100% 对称", paths: ["public/i18n.js"], cmd: "", desc: "内置中英双语词典与即时切换器，由 test_site_publish.py 自动审计中英文键集合完全一致。", x: 252, y: 148, w: 212, h: 56, color: indigo },
      { id: "pub-app", title: "app.js 纯 DOM 渲染与 Diff", sub: "0 innerHTML / 0 eval / 双栏轨迹", paths: ["public/app.js"], cmd: "", desc: "全量采用 createElement / textContent 构建 UI，彻底免疫 DOM XSS，支持 Soma vs Claude Code 配对轨迹并排过滤比对。", x: 478, y: 148, w: 222, h: 56, color: indigo },
      { id: "pub-charts", title: "charts.js + og-card.png", sub: "原生 SVG 图表 · 1200×630 封面", paths: ["public/charts.js", "public/og-card.png"], cmd: 'python -I -B -X utf8 "D:\\DSH program\\axon-soma-site\\scripts\\generate_og_image.py"', desc: "零图表库纯原生 SVG 绘制历史演进曲线；社交分享封面由纯标准库脚本确定性生成。", x: 714, y: 148, w: 202, h: 56, color: indigo },

      { id: "data-lb", title: "leaderboard.v1.json", sub: `SHA ${lb.suiteSha || "—"} · 分层溯源`, paths: ["public/data/leaderboard.v1.json"], cmd: "", desc: "携带 execution_tier（OFFLINE_MOCK_SMOKE vs REAL_VERIFIED）、dev/holdout 拆分与 Commit-Reveal SHA-256 指纹。", x: 24, y: 258, w: 300, h: 56, color: teal },
      { id: "data-traj", title: `trajectories/ (${lb.trajectories || 30} 条轨迹)`, sub: "单条 <= 128 KiB · 多重脱敏", paths: ["public/data/trajectories/"], cmd: "", desc: "配对保存 H2H 每一步工具调用与耗时，发布前经过主机路径、密钥与环境变量全量清洗。", x: 340, y: 258, w: 284, h: 56, color: teal },
      { id: "data-rel", title: "releases.json + site_config", sub: "四端二进制 SHA-256 & 镜像清单", paths: ["public/data/releases.json", "public/data/site_config.json"], cmd: "", desc: "诚实声明四平台（Win / macOS ARM / macOS Intel / Linux）安装包状态，未发版前严守 source_only。", x: 640, y: 258, w: 276, h: 56, color: teal },

      { id: "py-pub", title: "publish_site_data.py", sub: "脱敏 / Commit-Reveal / 历史追加", paths: ["scripts/publish_site_data.py"], cmd: 'python -I -B -X utf8 "D:\\DSH program\\axon-soma-site\\scripts\\publish_site_data.py" --help', desc: "66 KB 纯标准库数据发布内核：执行敏感信息擦除、题集哈希锁定、过拟合告警判定与历史序列维护。", x: 24, y: 368, w: 310, h: 56, color: amber },
      { id: "py-test", title: `test_site_publish.py (${m.pyTests || 20} 测)`, sub: "Schema / 隐私 / CSP / 双语门禁", paths: ["tests/test_site_publish.py"], cmd: 'python -I -B -X utf8 -m unittest discover -s "D:\\DSH program\\axon-soma-site\\tests" -p "test_*.py" -v', desc: "20 项自动化回归审计，扫描任何残留本地路径、API Key、禁用 DOM API 或双语漏翻。", x: 350, y: 368, w: 290, h: 56, color: amber },
      { id: "ps-deploy", title: "deploy_site.ps1 原子上线", sub: "无密钥预检 + Staging 目录切换", paths: ["scripts/deploy_site.ps1"], cmd: "", desc: "先跑通全套单测与隐私扫描门禁，再执行原子化静态目录切换，杜绝半成品上线。", x: 656, y: 368, w: 260, h: 56, color: amber }
    ];
    const selected = nodes.find(n => n.id === selectedId) || nodes[2];
    let body = bands.map(b => `<rect x="4" y="${b.y}" width="932" height="${b.h}" rx="12" fill="${b.fill}" stroke="${b.stroke}"/><text x="18" y="${b.y + 21}" font-size="12.8" font-weight="700" fill="#231c4f">${e(b.title)}</text>`).join("");
    body += nodes.map(n => drawNode(n, n.id === selected.id, n.color)).join("");
    return { chart: svgWrap(940, 448, body, "官网零构建静态门户四层架构"), selected };
  }

  function renderPipelineSvg(siteTrack, selectedId) {
    const lb = (siteTrack.metrics && siteTrack.metrics.leaderboard) || {};
    const nodes = [
      { id: "p1", title: "① eval_suite_v1 题集锁定", sub: "8 dev + 7 holdout_blind", paths: ["axon-soma/benchmarks/eval_suite_v1"], cmd: "", desc: "客户端评测题集按公开开发集与盲测集严格物理隔离，计算确定性 suite_sha256 指纹。", x: 26, y: 48, w: 270, h: 64, color: teal },
      { id: "p2", title: "② Soma vs Claude H2H 实跑", sub: "head_to_head.py 原始轨迹", paths: ["axon-soma/benchmarks/head_to_head.py"], cmd: 'python -I -B -X utf8 "D:\\DSH program\\axon-soma\\benchmarks\\head_to_head.py" --mode real-head-to-head --tasks-dir "D:\\DSH program\\axon-soma\\benchmarks\\eval_suite_v1" --output-dir ./real-h2h-out', desc: "同模型、同题集、同预算约束下采集配对轨迹、Pass@1、Prompt Cache 命中率与 P50 延迟。", x: 334, y: 48, w: 272, h: 64, color: teal },
      { id: "p3", title: "③ 凭据与隐私多重脱敏", sub: "路径泛化 · Token 擦除 · <=128KiB", paths: ["scripts/publish_site_data.py"], cmd: "", desc: "自动剥离本机用户名、绝对路径、Bearer/sk- 密钥并裁剪超长输出，生成安全公开轨迹。", x: 644, y: 48, w: 270, h: 64, color: amber },
      { id: "p4", title: "④ Commit-Reveal 过拟合审计", sub: `suite_sha256 (${lb.suiteSha || "已锁定"})`, paths: ["public/data/leaderboard.v1.json"], cmd: "", desc: "比对 dev 与 holdout_blind 通过率偏差，自动计算 overfitting_alert 并标记 REAL_VERIFIED 或 OFFLINE_MOCK。", x: 26, y: 186, w: 270, h: 64, color: indigo },
      { id: "p5", title: "⑤ 20 项单测与 CSP 静态门禁", sub: "test_site_publish.py 全绿放行", paths: ["tests/test_site_publish.py"], cmd: 'python -I -B -X utf8 -m unittest discover -s "D:\\DSH program\\axon-soma-site\\tests" -p "test_*.py" -v', desc: "强制校验 JSON Schema、0 innerHTML/eval、双语键值一致与脱敏彻底性，任一失败立即阻断发布。", x: 334, y: 186, w: 272, h: 64, color: indigo },
      { id: "p6", title: "⑥ 韩国 Nginx + CF 原子发布", sub: "https://axonsoma.com 上线", paths: ["scripts/deploy_site.ps1", "deploy/nginx-soma.conf"], cmd: "", desc: "通过 staging 目录原子切换发布至韩国源站，经 Cloudflare Full(strict) 向全球提供毫秒级静态访问。", x: 644, y: 186, w: 270, h: 64, color: indigo }
    ];
    const selected = nodes.find(n => n.id === selectedId) || nodes[0];
    let body = `<text x="26" y="28" font-size="12.8" font-weight="700" fill="#231c4f">阶段一：跨仓基准采集与脱敏清洗（axon-soma → publish_site_data.py）</text>
      <text x="26" y="166" font-size="12.8" font-weight="700" fill="#231c4f">阶段二：防刷榜校验、安全门禁与全球边缘分发（axon-soma-site → axonsoma.com）</text>`;
    body += edge("M296 80H334", teal);
    body += edge("M606 80H644", amber);
    body += edge("M779 112V138H161V186", indigo);
    body += edge("M296 218H334", indigo);
    body += edge("M606 218H644", indigo);
    body += nodes.map(n => drawNode(n, n.id === selected.id, n.color)).join("");
    return { chart: svgWrap(940, 274, body, "官网脱敏与 Commit-Reveal 发布流水线"), selected };
  }

  function renderInspector(selected) {
    return `<aside class="inspector" aria-live="polite">
      <h3>${e(selected.title)}</h3>
      <p class="muted">${e(selected.desc || "")}</p>
      ${(selected.paths || []).map(p => `<div><code>${e(p)}</code></div>`).join("")}
      ${selected.cmd ? `<div class="verify-cmd"><code>${e(selected.cmd)}</code><button type="button" class="btn xs" data-copy="${e(selected.cmd)}">复制</button></div>` : ""}
      <div style="padding-top:8px;border-top:1px solid var(--line)">
        <button type="button" class="btn sm ghost" data-route="site/data">查看实时榜单与四端分发数据 →</button>
      </div>
    </aside>`;
  }

  function render(requestedView) {
    const root = $("tab-site-arch");
    if (!root) return;
    const siteTrack = getTrackData("site");
    const m = siteTrack.metrics || {};
    const modules = Array.isArray(siteTrack.modules) ? siteTrack.modules : [];
    const views = {
      layers: "零构建静态门户四层架构",
      pipeline: "评测脱敏与 Commit-Reveal 发布链路"
    };
    const viewKeys = Object.keys(views);
    let curView = viewKeys.includes(requestedView) ? requestedView : "layers";
    let selectedId = "";

    const subtitle = `axon-soma-site · ${siteTrack.branch || "main"}@${siteTrack.head || "—"} · ${siteTrack.domain || "https://axonsoma.com"} · ${m.publicFiles || 38} 静态产物 · ${m.pyTests || 20} Python 单测 · 0 CDN / 0 innerHTML`;

    root.innerHTML = `
      <header class="page-head">
        <div>
          <h1>官网 · axonsoma.com 架构全景</h1>
          <p>${e(subtitle)}</p>
        </div>
        <div class="page-actions">
          <button type="button" class="btn sm" data-route="site/data">榜单与四平台分发 →</button>
          <button type="button" class="btn sm ghost" data-copy="python -I -B -X utf8 -m unittest discover -s &quot;D:\\DSH program\\axon-soma-site\\tests&quot; -p &quot;test_*.py&quot; -v">复制 20 项门禁测试命令</button>
        </div>
      </header>
      <div class="subtabs" role="tablist" aria-label="官网架构视图"></div>
      <div class="arch-stack">
        <div data-sstage></div>
        <section class="card">
          <div class="card-head"><div><h2>官网目录模块与职责契约</h2><p>全部构建、生图与测试工具仅使用 Python 3 标准库，前端零打包开箱即用</p></div></div>
          <div class="grid-3">
            ${modules.map(mod => `<div class="purpose-card"><h4 class="mono">${e(mod.path)}</h4><p>${e(mod.role)}</p></div>`).join("")}
          </div>
        </section>
        <section class="card">
          <div class="card-head"><div><h2>官网四大安全与诚实性架构红线</h2><p>面向公网暴露门户的不可妥协安全与防造假护栏</p></div></div>
          <div class="grid-4">
            <div class="purpose-card"><h4>1. 零构建 &amp; 零外部 CDN</h4><p>不引入 npm 构建链、第三方字体或外链脚本，消除供应链投毒面并确保全球独立可用。</p></div>
            <div class="purpose-card"><h4>2. 严格 CSP &amp; 零 innerHTML</h4><p>全站兼容 <code>script-src 'self'; style-src 'self'</code>，JS 严禁 <code>innerHTML</code> / <code>eval</code>，由单测静态扫描强制拦截。</p></div>
            <div class="purpose-card"><h4>3. Commit-Reveal 防刷榜</h4><p>锁定题集 SHA-256 并拆分公开 dev 与盲测 holdout，自动监测过拟合偏差并公开原始脱敏轨迹。</p></div>
            <div class="purpose-card"><h4>4. 诚实溯源口径分级</h4><p>未接入真机 API 实测前强制标示 <code>OFFLINE_MOCK_SMOKE</code>，未打正式 tag 前分发矩阵严守 <code>source_only</code>。</p></div>
          </div>
        </section>
      </div>
    `;

    function paintStage() {
      root.querySelector(".subtabs").innerHTML = Object.entries(views).map(([k, lbl]) => {
        const act = k === curView;
        return `<button type="button" role="tab" aria-selected="${act}" class="subtab${act ? " active" : ""}" data-sview="${e(k)}" tabindex="${act ? 0 : -1}">${e(lbl)}</button>`;
      }).join("");
      const res = curView === "pipeline"
        ? renderPipelineSvg(siteTrack, selectedId)
        : renderSiteLayersSvg(siteTrack, selectedId);
      selectedId = res.selected.id;
      const legend = curView === "pipeline"
        ? "从客户端基准实跑到脱敏、Commit-Reveal 哈希核验、20 项门禁测试直至韩国源站 + Cloudflare 原子上线"
        : "点击任意层级模块查看安全策略、文件路径与本地验证命令";
      root.querySelector("[data-sstage]").innerHTML = `<section class="card card-flush"><div class="arch-body"><div class="svg-stage">${res.chart}</div>${renderInspector(res.selected)}</div><div class="legend">${legend}</div></section>`;
    }

    root.onclick = ev => {
      const el = ev.target.closest("button, .svg-node");
      if (!el) return;
      if (el.dataset.sview) { curView = el.dataset.sview; selectedId = ""; paintStage(); }
      else if (el.dataset.snode) { selectedId = el.dataset.snode; paintStage(); root.querySelector(".svg-node.selected")?.focus({ preventScroll: true }); }
    };

    root.onkeydown = ev => {
      const tabEl = ev.target.closest('.subtabs [role="tab"]');
      if (tabEl && ["ArrowLeft", "ArrowRight", "Home", "End"].includes(ev.key)) {
        ev.preventDefault();
        const cur = viewKeys.indexOf(tabEl.dataset.sview);
        const next = ev.key === "Home" ? 0 : ev.key === "End" ? viewKeys.length - 1 : (cur + (ev.key === "ArrowRight" ? 1 : -1) + viewKeys.length) % viewKeys.length;
        curView = viewKeys[next]; selectedId = ""; paintStage();
        root.querySelector(`.subtabs [data-sview="${curView}"]`)?.focus();
      } else if (ev.target.closest(".svg-node") && ["Enter", " "].includes(ev.key)) {
        ev.preventDefault();
        ev.target.closest(".svg-node").dispatchEvent(new MouseEvent("click", { bubbles: true }));
      }
    };

    paintStage();
  }

  registerTab("site-arch", {
    render,
    onLive() {
      if (state.route && state.route.panel === "site-arch") render(state.route.view);
    }
  });
})();
