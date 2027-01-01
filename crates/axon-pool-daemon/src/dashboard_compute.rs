//! CSS, static HTML markup, and unit tests for the Chinese AECP compute resource
//! management center embedded in the local Axon pool dashboard.
//!
//! Kept in dedicated modules so `dashboard.rs` stays well below its 1200-line ceiling.
//! Strictly offline-only: zero external URLs, zero raw HTML injection sinks, and all
//! mutating calls require `X-Axon-Ui-Token` plus explicit two-step confirmation.

#[path = "dashboard_compute_js.rs"]
mod js;

pub(crate) use js::COMPUTE_JS;

pub(crate) const COMPUTE_CSS: &str = r####"
.cp-tabs{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:14px;padding:8px 10px;background:var(--card);border:1px solid var(--bdr);border-radius:12px}
.cp-tabs button{padding:7px 14px;font-size:13px;font-weight:600;border-radius:9px}
.cp-tabs button.active{color:var(--bl);border-color:var(--bl);background:var(--bl-bg)}
.cp-tabs .cp-tab-meta{margin-left:auto;display:flex;flex-wrap:wrap;align-items:center;gap:6px}
.cp-hidden{display:none!important}
.cp-root{display:flex;flex-direction:column;gap:18px;margin-bottom:18px}
.cp-notice{padding:10px 13px;border-radius:10px;background:var(--am-bg);border:1px solid var(--am);color:var(--am);font-size:12px;line-height:1.45;display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px}
.cp-notice.info{background:var(--bl-bg);border-color:var(--bl);color:var(--bl)}
.cp-notice.err{background:var(--rd-bg);border-color:var(--rd);color:var(--rd)}
.cp-notice.ok{background:var(--em-bg);border-color:var(--em);color:var(--em)}
.cp-kpis{display:grid;grid-template-columns:repeat(auto-fill,minmax(168px,1fr));gap:10px}
.cp-kpi{background:var(--card);border:1px solid var(--bdr);border-radius:11px;padding:11px 12px;display:flex;flex-direction:column;gap:3px;min-width:0}
.cp-kpi-lbl{font-size:11px;color:var(--mut);display:flex;align-items:center;justify-content:space-between;gap:4px}
.cp-kpi-val{font-size:19px;font-weight:700;font-family:var(--mono);line-height:1.25;word-break:break-word}
.cp-kpi-sub{font-size:11px;color:var(--mut);line-height:1.35}
.cp-kpi.warn .cp-kpi-val{color:var(--am)}
.cp-kpi.err .cp-kpi-val{color:var(--rd)}
.cp-kpi.ok .cp-kpi-val{color:var(--em)}
.cp-kpi.bl .cp-kpi-val{color:var(--bl)}
.cp-kpi.na .cp-kpi-val{font-size:14px;color:var(--mut)}
.cp-node-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(380px,1fr));gap:12px}
.cp-node-card{background:var(--card);border:1px solid var(--bdr);border-radius:12px;padding:13px 14px;display:flex;flex-direction:column;gap:10px;min-width:0}
.cp-node-hd{display:flex;flex-wrap:wrap;align-items:flex-start;justify-content:space-between;gap:8px;padding-bottom:8px;border-bottom:1px solid var(--bdr)}
.cp-node-title{display:flex;flex-direction:column;gap:2px;min-width:0}
.cp-node-name{font-size:14px;font-weight:700;word-break:break-word}
.cp-gpu-box{background:var(--elev);border:1px solid var(--bdr);border-radius:10px;padding:10px 11px;display:flex;flex-direction:column;gap:7px}
.cp-gpu-hd{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:6px}
.cp-kv-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:6px 10px;font-size:12px}
.cp-kv{display:flex;flex-direction:column;gap:1px;min-width:0}
.cp-kv-k{font-size:11px;color:var(--mut)}
.cp-kv-v{font-family:var(--mono);font-size:12px;color:var(--txt);word-break:break-word}
.cp-kv-v.na{color:var(--mut);font-family:var(--sans)}
.cp-bar-lbl{display:flex;justify-content:space-between;gap:6px;font-size:11px;color:var(--mut);font-family:var(--mono)}
.cp-model-strip{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
.cp-mcard{background:var(--card);border:1px solid var(--bdr);border-radius:9px;padding:7px 10px;display:flex;flex-wrap:wrap;align-items:center;gap:6px;font-size:12px}
.cp-filters{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:10px;padding:9px 12px;background:var(--card);border:1px solid var(--bdr);border-radius:10px}
.cp-filters label{display:inline-flex;align-items:center;gap:5px;font-size:12px;color:var(--mut)}
.cp-filters select{font:12px/1.3 var(--sans);color:var(--txt);background:var(--bg);border:1px solid var(--bdr);border-radius:7px;padding:4px 8px}
.cp-qwrap{background:var(--card);border:1px solid var(--bdr);border-radius:12px;overflow:auto}
.cp-table{width:100%;border-collapse:collapse;font-size:12px}
.cp-table th,.cp-table td{padding:8px 10px;text-align:left;border-bottom:1px solid var(--bdr);vertical-align:top;white-space:nowrap}
.cp-table th{background:var(--elev);color:var(--mut);font-weight:600;font-size:11px}
.cp-table tr:last-child td{border-bottom:none}
.cp-table td.wrap-cell{white-space:normal;min-width:140px;max-width:260px;word-break:break-word}
.cp-prio{display:inline-flex;align-items:center;padding:2px 6px;border-radius:5px;font:700 11px/1.2 var(--mono);background:var(--elev);border:1px solid var(--bdr);color:var(--txt)}
.cp-prio.p0{color:var(--rd);border-color:var(--rd);background:var(--rd-bg)}
.cp-prio.p1{color:var(--am);border-color:var(--am);background:var(--am-bg)}
.cp-prio.p2{color:var(--bl);border-color:var(--bl);background:var(--bl-bg)}
.cp-prio.p3{color:var(--vi);border-color:var(--vi);background:var(--vi-bg)}
.cp-prio.p4,.cp-prio.p5{color:var(--mut)}
.cp-hist-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:12px;margin-top:10px}
.cp-panel{background:var(--card);border:1px solid var(--bdr);border-radius:12px;padding:12px 14px;display:flex;flex-direction:column;gap:9px}
.cp-panel h3{margin:0;font-size:13px;font-weight:600}
.cp-bar-row{display:grid;grid-template-columns:minmax(90px,130px) 1fr 56px;gap:8px;align-items:center;font-size:12px}
.cp-bar-row .cp-br-name{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-family:var(--mono);font-size:11px}
.cp-bar-row .cp-br-val{text-align:right;font-family:var(--mono);font-size:11px;color:var(--mut)}
.cp-admin{background:var(--card);border:1px solid var(--bdr);border-radius:12px;padding:10px 14px}
.cp-admin>summary{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px;font-size:14px;font-weight:600;padding:4px 0;margin:0;list-style:none}
.cp-admin>summary::-webkit-details-marker{display:none}
.cp-admin-body{margin-top:12px;padding-top:12px;border-top:1px solid var(--bdr);display:flex;flex-direction:column;gap:14px}
.cp-ctrl-group{background:var(--elev);border:1px solid var(--bdr);border-radius:10px;padding:10px 12px;display:flex;flex-direction:column;gap:8px}
.cp-ctrl-title{font-size:12px;font-weight:600;color:var(--txt)}
.cp-node-ctrl{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px;padding:7px 9px;border-radius:8px;background:var(--card);border:1px solid var(--bdr);font-size:12px}
.cp-adv-list{display:flex;flex-direction:column;gap:7px}
.cp-adv-item{padding:8px 10px;border-radius:8px;background:var(--card);border:1px solid var(--bdr);display:flex;flex-direction:column;gap:3px;font-size:12px}
.cp-confirm-row{display:inline-flex;flex-wrap:wrap;align-items:center;gap:5px}
.cp-state-muted{color:var(--mut);font-size:12px}
@media (max-width:720px){.cp-node-grid{grid-template-columns:1fr}.cp-tabs .cp-tab-meta{margin-left:0}}
"####;

pub(crate) const COMPUTE_HTML: &str = r####"
  <nav id="cpMainTabs" class="cp-tabs" aria-label="视图切换">
    <button id="tabPoolBtn" class="active" type="button">算力池总览</button>
    <button id="tabComputeBtn" type="button">算力资源管理中心</button>
    <div class="cp-tab-meta">
      <span id="cpStatusPill" class="pill">算力中心 · 待加载</span>
      <span id="cpSourcePill" class="pill cp-hidden"></span>
    </div>
  </nav>
  <div id="computeCenterRoot" class="cp-root cp-hidden" data-view="compute-center">
    <div id="cpBanner" class="cp-notice info cp-hidden"></div>
    <section id="cpOverviewSec">
      <div class="sec-hd">
        <h2>全局算力总览 KPI</h2>
        <div class="chips">
          <span class="pill vi">分布式物理显存，非单卡连续</span>
          <span id="cpOverviewUpdated" class="meta"></span>
          <button id="cpRefreshTopBtn" type="button">刷新算力数据</button>
        </div>
      </div>
      <div id="cpOverviewHost" class="cp-kpis"></div>
    </section>
    <section id="cpGpusSec">
      <div class="sec-hd">
        <h2>GPU 资源卡片视图</h2>
        <div class="chips">
          <span id="cpGpuSummary" class="meta"></span>
          <span class="pill">缺失监控字段显式标注不可用</span>
        </div>
      </div>
      <div id="cpNodesHost"></div>
      <div id="cpModelsHost"></div>
    </section>
    <section id="cpQueueSec">
      <div class="sec-hd">
        <h2>任务队列与等待原因</h2>
        <span id="cpQueueCount" class="meta"></span>
      </div>
      <div id="cpQueueFilters" class="cp-filters"></div>
      <div id="cpQueueHost"></div>
    </section>
    <section id="cpHistorySec">
      <div class="sec-hd">
        <h2>历史统计</h2>
        <div class="ctrl-row">
          <div id="cpHistoryTabs" class="chips"></div>
          <span id="cpHistoryBadge" class="pill">尚无历史样本</span>
        </div>
      </div>
      <div id="cpHistoryHost"></div>
    </section>
    <section id="cpAdminSec">
      <details id="cpAdminDetails" class="cp-admin">
        <summary>
          <span>管理员控制面板（默认折叠 · 受控二次确认）</span>
          <span id="cpAdminSummary" class="chips"></span>
        </summary>
        <div id="cpAdminBody" class="cp-admin-body">
          <div id="cpAdminMsg" class="cp-notice info cp-hidden"></div>
          <div class="cp-ctrl-group">
            <div class="row">
              <span class="cp-ctrl-title">调度模式切换（6 种策略 · 需二次确认）</span>
              <div class="chips">
                <span id="cpPolicyModePill" class="pill bl">当前模式：暂不可用</span>
                <button id="cpAdminRefreshBtn" type="button">立即刷新</button>
              </div>
            </div>
            <div id="cpModeBtns" class="chips"></div>
          </div>
          <div class="cp-ctrl-group">
            <span class="cp-ctrl-title">全局调度开关与后台计算控制（需二次确认）</span>
            <div id="cpSwitchBtns" class="chips"></div>
          </div>
          <div class="cp-ctrl-group">
            <span class="cp-ctrl-title">节点状态控制（启用 / 禁用 / 维护模式 / 排空节点 · 需二次确认）</span>
            <div id="cpNodeCtrlHost"></div>
          </div>
          <div class="cp-ctrl-group">
            <div class="row">
              <span class="cp-ctrl-title">只读电源建议</span>
              <span class="pill am">建议模式，不会自动关机</span>
            </div>
            <div class="warnbox">说明：以下电源建议仅作人工参考，遵循建议模式，不会自动关机；如需执行真实电源动作，请通过受控电源入口二次确认。</div>
            <div id="cpPowerAdvHost"></div>
          </div>
        </div>
      </details>
    </section>
  </div>
"####;

#[cfg(test)]
mod tests {
    use crate::dashboard::render_dashboard_html;

    #[test]
    fn renders_all_five_compute_center_sections_in_chinese() {
        let html = render_dashboard_html(4771, "tok-compute");
        assert!(html.contains("算力资源管理中心"));
        assert!(html.contains("id=\"cpOverviewSec\""));
        assert!(html.contains("全局算力总览 KPI"));
        assert!(html.contains("分布式物理显存，非单卡连续"));
        assert!(html.contains("id=\"cpGpusSec\""));
        assert!(html.contains("GPU 资源卡片视图"));
        assert!(html.contains("id=\"cpQueueSec\""));
        assert!(html.contains("任务队列与等待原因"));
        assert!(html.contains("id=\"cpHistorySec\""));
        assert!(html.contains("历史统计"));
        assert!(html.contains("id=\"cpAdminSec\""));
        assert!(html.contains("id=\"cpAdminDetails\""));
        assert!(!html.contains("id=\"cpAdminDetails\" class=\"cp-admin\" open"));
        assert!(html.contains("管理员控制面板"));
        assert!(html.contains("建议模式，不会自动关机"));
    }

    #[test]
    fn renders_all_compute_endpoints_states_modes_and_wait_reasons() {
        let html = render_dashboard_html(4771, "tok-compute");
        for path in [
            "/v1/compute/overview",
            "/v1/compute/nodes",
            "/v1/compute/gpus",
            "/v1/compute/queue",
            "/v1/compute/models",
            "/v1/compute/history?window=",
            "/v1/compute/advisories/power",
            "/v1/compute/policy",
            "/v1/compute/nodes/",
        ] {
            assert!(html.contains(path), "missing endpoint path: {path}");
        }
        for label in [
            "离线", "未知", "已发现", "初始化中", "空闲", "已预约", "加载中", "运行中",
            "排空中", "抢占中", "冷却中", "维护中", "异常", "已隔离", "已禁用",
        ] {
            assert!(html.contains(label), "missing resource state label: {label}");
        }
        for reason in [
            "显存不足", "无兼容GPU", "模型未加载", "节点不可用",
            "资源已预约", "优先级较低", "权限不足", "存储不足",
        ] {
            assert!(html.contains(reason), "missing wait reason: {reason}");
        }
        for mode in [
            "自动均衡", "开发优先", "训练优先", "知识库建设", "节能", "手动预约",
        ] {
            assert!(html.contains(mode), "missing scheduling mode: {mode}");
        }
        for win in ["1小时", "24小时", "7天", "30天"] {
            assert!(html.contains(win), "missing history window: {win}");
        }
        assert!(html.contains("暂不可用"));
        assert!(html.contains("尚无历史样本"));
        assert!(html.contains("模拟数据"));
        assert!(html.contains("uiHeaders(true)"));
    }

    #[test]
    fn compute_center_has_no_external_urls_or_html_injection_sinks() {
        let html = render_dashboard_html(4771, "tok-safe");
        assert!(!html.contains("http://"));
        assert!(!html.contains("https://"));
        assert!(!html.contains("//cdn"));
        assert!(!html.contains("innerHTML"));
        assert!(!html.contains("outerHTML"));
        assert!(!html.contains("insertAdjacentHTML"));
        assert!(!html.contains("document.write"));
    }
}
