(() => {
  const ARCHIVE_SUBTABS = [
    { id: "rounds", label: "四轮独立验收" },
    { id: "versions", label: "版本历程" },
    { id: "records", label: "交接与原始记录" },
  ];

  function archiveData() {
    return (APP && APP.archive) || {};
  }

  function getRounds() {
    const a = archiveData();
    return Array.isArray(a.rounds) ? a.rounds : [];
  }

  function getVersions() {
    const a = archiveData();
    if (Array.isArray(a.versions)) return a.versions;
    if (Array.isArray(a.releases)) return a.releases;
    return [];
  }

  function getFixes() {
    const a = archiveData();
    return Array.isArray(a.fixes) ? a.fixes : [];
  }

  function safeStamp(val) {
    if (val == null || val === "") return "";
    let input = val;
    if (typeof val === "number") {
      input = val < 1e12 ? val * 1000 : val;
    } else if (typeof val === "string" && /^\d{10,13}$/.test(val.trim())) {
      const n = Number(val.trim());
      input = n < 1e12 ? n * 1000 : n;
    }
    if (typeof fmtStamp === "function") {
      try {
        const formatted = fmtStamp(input);
        if (formatted) return formatted;
      } catch (_) {
        // Fallback below
      }
    }
    const d = new Date(input);
    if (!Number.isNaN(d.getTime())) {
      return d.toISOString().replace("T", " ").slice(0, 16);
    }
    return String(val);
  }

  function normalizeVersion(v, idx) {
    const hash = String(v.hash || v.commit || v.sha || v.id || `m${idx + 1}`);
    const name = String(v.name || v.title || v.version || v.tag || hash);
    const summary = String(v.summary || v.desc || v.description || "");
    const items = Array.isArray(v.items)
      ? v.items
      : Array.isArray(v.changes)
        ? v.changes
        : [];
    const commits = Array.isArray(v.commits) ? v.commits : [];
    const date = safeStamp(v.date ?? v.time ?? v.timestamp ?? v.ts ?? "");
    const roundRef = v.round ?? v.qaRound ?? v.qa_round ?? null;
    return { raw: v, hash, name, summary, items, commits, date, roundRef };
  }

  function findLinkedRoundIndex(ver, rounds) {
    if (!rounds.length) return -1;
    if (ver.roundRef != null && ver.roundRef !== "") {
      const num = Number(String(ver.roundRef).replace(/[^\d]/g, ""));
      const byNum = rounds.findIndex(
        (r, i) => Number(r.number ?? r.id ?? i + 1) === num
      );
      if (byNum >= 0) return byNum;
    }
    const hashLow = ver.hash.toLowerCase();
    const nameLow = ver.name.toLowerCase();
    return rounds.findIndex((r) => {
      const base = String(r.base || "").toLowerCase();
      const rv = String(r.version || "").toLowerCase();
      if (base && hashLow && (base.includes(hashLow) || hashLow.includes(base))) {
        return true;
      }
      if (rv && nameLow && (nameLow.includes(rv) || rv.includes(nameLow))) {
        return true;
      }
      return false;
    });
  }

  function renderFindingItem(item) {
    if (Array.isArray(item)) {
      const title = item[0] || "";
      const issue = item[1] || "";
      const fix = item[2] || "";
      return `
        <li class="finding-item">
          <div class="finding-row">
            <span class="finding-issue"><strong>${esc(title)}</strong>${issue ? ` — ${esc(issue)}` : ""}</span>
            <span aria-hidden="true" style="color:var(--muted);text-align:center">→</span>
            <span class="finding-fix">${fix ? esc(fix) : "—"}</span>
          </div>
        </li>
      `;
    }
    if (typeof item === "string") {
      return `<li class="finding-item"><span class="finding-issue">${esc(item)}</span></li>`;
    }
    const issue = item.finding || item.issue || item.problem || item.title || "";
    const fix = item.fix || item.resolution || item.action || item.remediation || "";
    const tag = item.severity || item.level || item.id || "";
    return `
      <li class="finding-item">
        <div class="finding-row">
          ${tag ? `<span class="badge">${esc(tag)}</span>` : ""}
          <span class="finding-issue"><strong>发现：</strong>${esc(issue)}</span>
        </div>
        ${fix ? `<div class="finding-fix"><strong>修复：</strong>${esc(fix)}</div>` : ""}
      </li>
    `;
  }

  function renderRoundsView(rounds) {
    if (!rounds.length) {
      return `<div class="card empty-state">暂无独立验收记录。</div>`;
    }
    const activeIdx = Math.min(
      Math.max(Number(state.archiveRound ?? 0) || 0, 0),
      rounds.length - 1
    );
    state.archiveRound = activeIdx;
    const r = rounds[activeIdx];

    const selectorHtml = rounds
      .map((item, idx) => {
        const num = item.number ?? item.id ?? idx + 1;
        const nav = item.nav || item.label || `第 ${num} 轮`;
        const version = item.version || "";
        const base = item.base || "";
        const outcome = item.outcome || item.verdict || "";
        const isActive = idx === activeIdx;
        return `
          <button
            type="button"
            class="round-card${isActive ? " is-active active" : ""}"
            data-round-idx="${idx}"
            aria-pressed="${isActive ? "true" : "false"}"
          >
            <div class="round-card-head">
              <span class="round-num">#${esc(String(num))}</span>
              <span class="round-nav">${esc(nav)}</span>
            </div>
            <div class="round-card-meta">
              ${version ? `<span class="mono">${esc(version)}</span>` : ""}
              ${base ? `<span class="mono muted">${esc(base)}</span>` : ""}
            </div>
            ${outcome ? `<div class="round-card-outcome">${esc(outcome)}</div>` : ""}
          </button>
        `;
      })
      .join("");

    const title = r.title || r.nav || `第 ${r.number ?? activeIdx + 1} 轮独立验收`;
    const verdict = r.verdict || r.outcome || "";
    const intro = r.intro || r.summary || "";
    const observations = Array.isArray(r.observations) ? r.observations : [];
    const findings = Array.isArray(r.findings) ? r.findings : [];
    const followUp = r.followUp || r.followup || r.follow_up || r.note || "";
    const hasReport = Boolean(r.report);

    return `
      <div class="round-grid" role="tablist" aria-label="独立验收轮次">
        ${selectorHtml}
      </div>
      <section class="card round-detail">
        <div class="card-head">
          <div>
            <h3>${esc(title)}</h3>
            <div class="meta-line muted">
              ${r.version ? `<span>版本：<code class="mono">${esc(r.version)}</code></span>` : ""}
              ${r.base ? `<span>基线：<code class="mono">${esc(r.base)}</code></span>` : ""}
              ${r.date ? `<span>时间：${esc(safeStamp(r.date))}</span>` : ""}
            </div>
          </div>
          <div class="card-actions">
            ${verdict ? `<span class="badge verdict-badge">${esc(verdict)}</span>` : ""}
            <button
              type="button"
              class="btn btn-sm"
              data-action="open-round-report"
              data-round-idx="${activeIdx}"
              ${hasReport ? "" : "disabled"}
            >查看验收原文</button>
          </div>
        </div>
        ${intro ? `<p class="round-intro">${esc(intro)}</p>` : ""}
        ${
          observations.length
            ? `
              <div class="round-section">
                <h4>关键观察</h4>
                <ul class="bullet-list">
                  ${observations.map((obs) => `<li>${esc(typeof obs === "string" ? obs : Array.isArray(obs) ? `${obs[0]}：${obs[1]}` : (obs.text || obs.summary || JSON.stringify(obs)))}</li>`).join("")}
                </ul>
              </div>
            `
            : ""
        }
        ${
          findings.length
            ? `
              <div class="round-section">
                <h4>发现与修复</h4>
                <ul class="finding-list">
                  ${findings.map(renderFindingItem).join("")}
                </ul>
              </div>
            `
            : ""
        }
        ${
          followUp
            ? `<div class="round-followup muted"><strong>后续跟进：</strong>${esc(followUp)}</div>`
            : ""
        }
      </section>
    `;
  }

  function filterVersions(versions, query) {
    const q = (query || "").trim().toLowerCase();
    if (!q) return versions;
    return versions.filter((v) => {
      const hay = [
        v.hash,
        v.name,
        v.summary,
        v.date,
        ...v.items.map((x) => (typeof x === "string" ? x : JSON.stringify(x))),
        ...v.commits.map((c) => (typeof c === "string" ? c : `${c.hash || ""} ${c.subject || c.message || ""}`)),
      ]
        .join(" ")
        .toLowerCase();
      return hay.includes(q);
    });
  }

  function renderVersionItems(normalizedVersions, rounds, query, expandAll) {
    const filtered = filterVersions(normalizedVersions, query);
    if (!filtered.length) {
      return {
        count: 0,
        html: `<div class="card empty-state">未找到匹配 “${esc(query)}” 的里程碑记录。</div>`,
      };
    }
    const html = filtered
      .map((v) => {
        const roundIdx = findLinkedRoundIndex(v, rounds);
        const linkedRound = roundIdx >= 0 ? rounds[roundIdx] : null;
        const roundNum = linkedRound ? (linkedRound.number ?? linkedRound.id ?? roundIdx + 1) : null;
        const safeId = v.hash.replace(/[^a-zA-Z0-9_-]/g, "");
        return `
          <details class="release-item" id="milestone-${esc(safeId)}"${expandAll ? " open" : ""}>
            <summary class="release-summary">
              <span class="release-hash mono">${esc(v.hash.slice(0, 10))}</span>
              <span class="release-name">${esc(v.name)}</span>
              ${v.date ? `<span class="release-date muted">${esc(v.date)}</span>` : ""}
              ${
                linkedRound
                  ? `<button type="button" class="btn-link round-jump" data-jump-round="${roundIdx}">关联第 ${esc(String(roundNum))} 轮验收</button>`
                  : ""
              }
            </summary>
            <div class="release-body">
              ${v.summary ? `<p class="release-desc">${esc(v.summary)}</p>` : ""}
              ${
                v.items.length
                  ? `
                    <ul class="bullet-list">
                      ${v.items
                        .map((it) => `<li>${esc(typeof it === "string" ? it : it.text || it.title || it.summary || JSON.stringify(it))}</li>`)
                        .join("")}
                    </ul>
                  `
                  : ""
              }
              ${
                v.commits.length
                  ? `
                    <div class="release-commits">
                      <div class="muted small">包含提交 (${v.commits.length})</div>
                      <ul class="commit-list">
                        ${v.commits
                          .map((c) => {
                            if (typeof c === "string") {
                              return `<li class="mono">${esc(c)}</li>`;
                            }
                            const ch = c.hash || c.sha || "";
                            const msg = c.subject || c.message || c.title || "";
                            const dt = safeStamp(c.date ?? c.time ?? c.timestamp ?? "");
                            return `<li>${ch ? `<code class="mono">${esc(ch.slice(0, 10))}</code> ` : ""}${esc(msg)}${dt ? ` <span class="muted small">(${esc(dt)})</span>` : ""}</li>`;
                          })
                          .join("")}
                      </ul>
                    </div>
                  `
                  : ""
              }
            </div>
          </details>
        `;
      })
      .join("");
    return { count: filtered.length, html };
  }

  function renderVersionsView(versions, rounds) {
    const normalized = versions.map(normalizeVersion);
    const query = state.archiveSearch || "";
    const expandAll = Boolean(state.archiveExpandAll);
    const rendered = renderVersionItems(normalized, rounds, query, expandAll);
    return `
      <div class="toolbar version-toolbar">
        <input
          type="search"
          id="aVerSearch"
          class="input"
          placeholder="筛选提交号、版本名、摘要或改动内容…"
          value="${esc(query)}"
          autocomplete="off"
        />
        <button type="button" class="btn btn-sm" id="aVerToggleAll">
          ${expandAll ? "全部收起" : "全部展开"}
        </button>
        <span class="muted small" id="aVerCount">显示 ${rendered.count} / ${normalized.length} 个里程碑</span>
      </div>
      <div class="release-list" id="aVerList">
        ${rendered.html}
      </div>
    `;
  }

  function renderCollapsibleSnapshot(title, content) {
    if (content == null || content === "") {
      return `
        <details class="record-details">
          <summary>${esc(title)} <span class="muted small">(暂无)</span></summary>
          <div class="muted small">当前快照为空。</div>
        </details>
      `;
    }
    const text = typeof content === "string" ? content : JSON.stringify(content, null, 2);
    return `
      <details class="record-details">
        <summary>${esc(title)}</summary>
        <pre class="mono-pre">${esc(text)}</pre>
      </details>
    `;
  }

  function renderRecordsView() {
    const live = (state && state.live) || {};
    const fixes = getFixes();
    const handoff = typeof handoffText === "function" ? handoffText() : "";
    const gitList = Array.isArray(live.git)
      ? live.git
      : Array.isArray(APP && APP.meta && APP.meta.recentCommits)
        ? APP.meta.recentCommits
        : [];
    const runList = Array.isArray(live.runs) ? live.runs : [];
    const fileList = Array.isArray(live.files) ? live.files : [];

    const fixesHtml = fixes.length
      ? `<ul class="bullet-list">${fixes
          .map((fx) => {
            if (typeof fx === "string") return `<li>${esc(fx)}</li>`;
            const head = fx.title || fx.id || fx.area || "";
            const body = fx.summary || fx.fix || fx.detail || fx.desc || "";
            const badge = fx.round || fx.status || "";
            return `<li>${badge ? `<span class="badge">${esc(String(badge))}</span> ` : ""}${head ? `<strong>${esc(head)}</strong>` : ""}${head && body ? " — " : ""}${esc(body)}</li>`;
          })
          .join("")}</ul>`
      : `<div class="muted small">暂无历史修复摘要。</div>`;

    const gitHtml = gitList.length
      ? `<ul class="record-list">${gitList
          .map((c) => {
            if (typeof c === "string") return `<li class="mono">${esc(c)}</li>`;
            const h = c.hash || c.sha || c.commit || "";
            const s = c.subject || c.message || c.title || "";
            const t = safeStamp(c.timestamp ?? c.time ?? c.date ?? "");
            return `<li>${h ? `<code class="mono">${esc(String(h).slice(0, 10))}</code> ` : ""}<span>${esc(s)}</span>${t ? ` <span class="muted small">${esc(t)}</span>` : ""}</li>`;
          })
          .join("")}</ul>`
      : `<div class="muted small">暂无最近提交记录。</div>`;

    const runsHtml = runList.length
      ? `<ul class="record-list">${runList
          .map((r) => {
            if (typeof r === "string") return `<li class="mono">${esc(r)}</li>`;
            const id = r.id || r.run || r.name || r.path || "";
            const info = r.summary || r.status || r.ref || "";
            const t = safeStamp(r.time ?? r.date ?? "");
            return `<li><code class="mono">${esc(id)}</code>${info ? ` — ${esc(info)}` : ""}${t ? ` <span class="muted small">${esc(t)}</span>` : ""}</li>`;
          })
          .join("")}</ul>`
      : `<div class="muted small">暂无证据文件记录。</div>`;

    const filesHtml = fileList.length
      ? `<ul class="record-list">${fileList
          .map((f) => {
            if (typeof f === "string") return `<li class="mono">${esc(f)}</li>`;
            const p = f.path || f.file || f.name || "";
            const info = f.change || f.status || f.summary || "";
            const t = safeStamp(f.time ?? f.date ?? "");
            return `<li><code class="mono">${esc(p)}</code>${info ? ` — ${esc(info)}` : ""}${t ? ` <span class="muted small">${esc(t)}</span>` : ""}</li>`;
          })
          .join("")}</ul>`
      : `<div class="muted small">暂无源码写入记录。</div>`;

    return `
      <div class="grid-2">
        <div class="col-stack">
          <section class="card">
            <div class="card-head">
              <h3>续开发交接指令</h3>
              <button type="button" class="btn btn-sm" data-action="copy-handoff-pre">复制指令</button>
            </div>
            <pre class="mono-pre" id="archiveHandoffPre">${esc(handoff || "暂无交接指令")}</pre>
          </section>
          <section class="card">
            <h3>关键修复汇总</h3>
            ${fixesHtml}
          </section>
          <section class="card">
            <h3>原始运行快照</h3>
            ${renderCollapsibleSnapshot("验收报告快照 (report)", live.report)}
            ${renderCollapsibleSnapshot("阶段进度快照 (progress)", live.progress)}
            ${renderCollapsibleSnapshot("晨间简报快照 (morning)", live.morning)}
          </section>
        </div>
        <div class="col-stack">
          <section class="card">
            <h3>最近提交 (${gitList.length})</h3>
            ${gitHtml}
          </section>
          <section class="card">
            <h3>证据文件 (${runList.length})</h3>
            ${runsHtml}
          </section>
          <section class="card">
            <h3>源码写入记录 (${fileList.length})</h3>
            ${filesHtml}
          </section>
        </div>
      </div>
    `;
  }

  function renderArchive(requestedSub) {
    const root = $("#tab-archive");
    if (!root) return;

    const rounds = getRounds();
    const versions = getVersions();
    if (typeof requestedSub === "string" && ["rounds", "versions", "records"].includes(requestedSub)) {
      state.archiveSub = requestedSub;
    }
    const activeSub = state.archiveSub || "rounds";
    state.archiveSub = activeSub;

    const subtabsHtml = ARCHIVE_SUBTABS.map((t) => {
      const label =
        t.id === "versions" ? `版本历程 (${versions.length || 28})` : t.label;
      const active = t.id === activeSub;
      return `
        <button
          type="button"
          class="subtab${active ? " is-active active" : ""}"
          data-subtab="${t.id}"
          aria-selected="${active ? "true" : "false"}"
        >${esc(label)}</button>
      `;
    }).join("");

    let bodyHtml = "";
    if (activeSub === "rounds") {
      bodyHtml = renderRoundsView(rounds);
    } else if (activeSub === "versions") {
      bodyHtml = renderVersionsView(versions, rounds);
    } else {
      bodyHtml = renderRecordsView();
    }

    const html = `
      <div class="page-head">
        <div>
          <h1>引擎核 · 四轮独立验收与版本档案</h1>
          <p class="subtitle">axon-rs 四轮独立验收、${versions.length || 28} 个里程碑提交、交接快照与原始报告</p>
        </div>
        <div class="page-actions">
          <button type="button" class="btn sm" data-action="export">导出交接 Markdown</button>
          <button type="button" class="btn sm primary" data-action="handoff">复制续开发指令</button>
        </div>
      </div>
      <div class="subtabs" role="tablist" aria-label="历史档案子视图">
        ${subtabsHtml}
      </div>
      <div class="archive-body">
        ${bodyHtml}
      </div>
    `;

    root.innerHTML = html;
    wireArchiveEvents(root, rounds, versions);
  }

  function wireArchiveEvents(root, rounds, versions) {
    const exportBtn = root.querySelector('[data-action="export"]');
    if (exportBtn) {
      exportBtn.addEventListener("click", (e) => {
        e.stopPropagation();
        if (typeof saveMarkdownExport === "function") {
          saveMarkdownExport();
        }
      });
    }

    const handoffBtn = root.querySelector('[data-action="handoff"]');
    if (handoffBtn) {
      handoffBtn.addEventListener("click", (e) => {
        e.stopPropagation();
        if (typeof copyText === "function" && typeof handoffText === "function") {
          copyText(handoffText(), handoffBtn);
        }
      });
    }

    root.querySelectorAll("[data-subtab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const next = btn.getAttribute("data-subtab");
        if (next && next !== state.archiveSub) {
          state.archiveSub = next;
          renderArchive();
        }
      });
    });

    root.querySelectorAll("[data-round-idx]").forEach((btn) => {
      if (btn.getAttribute("data-action") === "open-round-report") return;
      btn.addEventListener("click", () => {
        state.archiveRound = Number(btn.getAttribute("data-round-idx")) || 0;
        renderArchive();
      });
    });

    const reportBtn = root.querySelector('[data-action="open-round-report"]');
    if (reportBtn) {
      reportBtn.addEventListener("click", () => {
        const idx = Number(reportBtn.getAttribute("data-round-idx")) || 0;
        const r = rounds[idx];
        if (!r || typeof openModal !== "function") return;
        const modalTitle = r.title || r.nav || `第 ${r.number ?? idx + 1} 轮验收原文`;
        openModal(modalTitle, `<pre class="mono-pre">${esc(r.report || "暂无验收原文")}</pre>`);
      });
    }

    const searchInput = root.querySelector("#aVerSearch");
    const toggleAllBtn = root.querySelector("#aVerToggleAll");
    const listEl = root.querySelector("#aVerList");
    const countEl = root.querySelector("#aVerCount");
    const normalizedVersions = versions.map(normalizeVersion);

    const bindRoundJump = (scope) => {
      scope.querySelectorAll("[data-jump-round]").forEach((btn) => {
        btn.addEventListener("click", (e) => {
          e.preventDefault();
          e.stopPropagation();
          state.archiveRound = Number(btn.getAttribute("data-jump-round")) || 0;
          state.archiveSub = "rounds";
          renderArchive();
        });
      });
    };

    if (listEl) {
      bindRoundJump(listEl);
    }

    if (searchInput && listEl && countEl) {
      searchInput.addEventListener("input", () => {
        state.archiveSearch = searchInput.value;
        const rendered = renderVersionItems(
          normalizedVersions,
          rounds,
          state.archiveSearch,
          Boolean(state.archiveExpandAll)
        );
        listEl.innerHTML = rendered.html;
        countEl.textContent = `显示 ${rendered.count} / ${normalizedVersions.length} 个里程碑`;
        bindRoundJump(listEl);
      });
    }

    if (toggleAllBtn && listEl) {
      toggleAllBtn.addEventListener("click", () => {
        state.archiveExpandAll = !state.archiveExpandAll;
        toggleAllBtn.textContent = state.archiveExpandAll ? "全部收起" : "全部展开";
        listEl.querySelectorAll("details.release-item").forEach((el) => {
          el.open = Boolean(state.archiveExpandAll);
        });
      });
    }

    const copyPreBtn = root.querySelector('[data-action="copy-handoff-pre"]');
    if (copyPreBtn) {
      copyPreBtn.addEventListener("click", () => {
        if (typeof copyText === "function" && typeof handoffText === "function") {
          copyText(handoffText(), copyPreBtn);
        }
      });
    }
  }

  registerTab("archive", renderArchive);
})();

boot();
