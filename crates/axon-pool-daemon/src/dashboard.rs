//! Self-contained, offline-only HTML dashboard for the local Axon pool daemon.
//!
//! Serves a single-document dark/light Chinese observability UI compatible with a
//! strict CSP (`default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline';
//! connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none';
//! frame-ancestors 'none'`).

use std::fmt::Write as _;

#[path = "dashboard_power.rs"]
mod dashboard_power;
#[path = "dashboard_compute.rs"]
mod dashboard_compute;

/// Escape an arbitrary string for safe embedding inside a JS double-quoted string
/// literal within a `<script>` block.
fn json_script_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

/// Render the standalone loopback dashboard HTML bound to `port` and authenticated
/// with `ui_token` for mutating UI actions.
pub fn render_dashboard_html(port: u16, ui_token: &str) -> String {
    let escaped_token = json_script_escape(ui_token);
    DASHBOARD_TEMPLATE
        .replace("__AXON_PORT__", &port.to_string())
        .replace("__AXON_UI_TOKEN__", &escaped_token)
        .replace("__AXON_POWER_CSS__", dashboard_power::POWER_CSS)
        .replace("__AXON_POWER_JS__", dashboard_power::POWER_JS)
        .replace("__AXON_COMPUTE_CSS__", dashboard_compute::COMPUTE_CSS)
        .replace("__AXON_COMPUTE_HTML__", dashboard_compute::COMPUTE_HTML)
        .replace("__AXON_COMPUTE_JS__", dashboard_compute::COMPUTE_JS)
}

const DASHBOARD_TEMPLATE: &str = r####"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>AXON 算力池看板</title>
<style>
:root{
  --bg:#0c121b;--card:#121b28;--elev:#192435;--bdr:#253449;--txt:#e6eef8;--mut:#8ea3be;
  --em:#34d399;--bl:#60a5fa;--am:#fbbf24;--vi:#a78bfa;--rd:#f87171;
  --em-bg:rgba(52,211,153,.14);--bl-bg:rgba(96,165,250,.14);--am-bg:rgba(251,191,36,.15);
  --vi-bg:rgba(167,139,250,.15);--rd-bg:rgba(248,113,113,.15);
  --mono:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;
  --sans:system-ui,-apple-system,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
}
@media (prefers-color-scheme:light){
  :root:not([data-theme="dark"]){
    --bg:#f4f7fb;--card:#ffffff;--elev:#edf2f8;--bdr:#d5e0ee;--txt:#0f172a;--mut:#52657d;
    --em:#059669;--bl:#2563eb;--am:#d97706;--vi:#7c3aed;--rd:#dc2626;
    --em-bg:rgba(5,150,105,.12);--bl-bg:rgba(37,99,235,.12);--am-bg:rgba(217,119,6,.13);
    --vi-bg:rgba(124,58,237,.12);--rd-bg:rgba(220,38,38,.12);
  }
}
:root[data-theme="light"]{
  --bg:#f4f7fb;--card:#ffffff;--elev:#edf2f8;--bdr:#d5e0ee;--txt:#0f172a;--mut:#52657d;
  --em:#059669;--bl:#2563eb;--am:#d97706;--vi:#7c3aed;--rd:#dc2626;
  --em-bg:rgba(5,150,105,.12);--bl-bg:rgba(37,99,235,.12);--am-bg:rgba(217,119,6,.13);
  --vi-bg:rgba(124,58,237,.12);--rd-bg:rgba(220,38,38,.12);
}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--txt);font:14px/1.5 var(--sans);font-variant-numeric:tabular-nums}
.wrap{max-width:1280px;margin:0 auto;padding:16px 20px 34px}
.topbar{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;padding:12px 16px;background:var(--card);border:1px solid var(--bdr);border-radius:12px;margin-bottom:16px}
.brand-row,.ctrl-row,.chips{display:flex;flex-wrap:wrap;align-items:center;gap:6px}
.brand-row,.ctrl-row{gap:8px}
.brand{font-weight:700;font-size:15px;letter-spacing:.3px}
.pill{display:inline-flex;align-items:center;gap:6px;padding:3px 10px;border-radius:999px;font-size:12px;background:var(--elev);border:1px solid var(--bdr);color:var(--mut)}
.pill.ok{color:var(--em);background:var(--em-bg);border-color:transparent}
.pill.bl{color:var(--bl);background:var(--bl-bg);border-color:transparent}
.pill.am{color:var(--am);background:var(--am-bg);border-color:transparent}
.pill.vi{color:var(--vi);background:var(--vi-bg);border-color:transparent}
.pill.rd{color:var(--rd);background:var(--rd-bg);border-color:transparent}
.dot{width:8px;height:8px;border-radius:50%;background:currentColor;flex:none}
.dot.pulse{animation:pulse 1.6s ease-in-out infinite}
@keyframes pulse{0%,100%{opacity:1;transform:scale(1)}50%{opacity:.35;transform:scale(.75)}}
button{font:12px/1.2 var(--sans);color:var(--txt);background:var(--elev);border:1px solid var(--bdr);border-radius:8px;padding:6px 10px;cursor:pointer}
button:hover{border-color:var(--bl)}
button.danger{color:var(--rd);border-color:var(--rd);background:var(--rd-bg)}
button.active{color:var(--bl);border-color:var(--bl);background:var(--bl-bg)}
.banner{display:none;margin-bottom:14px;padding:10px 14px;border-radius:10px;background:var(--rd-bg);border:1px solid var(--rd);color:var(--rd);font-size:13px}
.banner.show{display:block}
section{margin-bottom:20px}
.sec-hd,.row{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px}
.sec-hd{margin:0 0 10px}
.sec-hd h2{margin:0;font-size:15px;font-weight:600}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(350px,1fr));gap:12px}
.slot-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:10px}
.card{background:var(--card);border:1px solid var(--bdr);border-radius:12px;padding:13px 14px;display:flex;flex-direction:column;gap:8px}
.chip{font-size:11px;padding:2px 7px;border-radius:6px;background:var(--elev);border:1px solid var(--bdr);color:var(--mut);font-family:var(--mono);max-width:220px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.title{font-size:14px;font-weight:600;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;word-break:break-word}
.meta{font-size:12px;color:var(--mut)}
.bar{height:6px;border-radius:999px;background:var(--elev);overflow:hidden;border:1px solid var(--bdr)}
.bar>i{display:block;height:100%;background:var(--em)}
.bar>i.warn{background:var(--am)}
.bar>i.low{background:var(--rd)}
.empty{padding:22px;text-align:center;color:var(--mut);background:var(--card);border:1px dashed var(--bdr);border-radius:12px}
.tbl{background:var(--card);border:1px solid var(--bdr);border-radius:12px;overflow:hidden}
.trow{border-bottom:1px solid var(--bdr)}
.trow:last-child{border-bottom:none}
.trow-hd{display:grid;grid-template-columns:92px 88px 1fr auto auto;gap:10px;align-items:center;padding:10px 14px;cursor:pointer}
.trow-hd:hover{background:var(--elev)}
.drawer{padding:12px 14px 14px;background:var(--elev);border-top:1px solid var(--bdr);display:flex;flex-direction:column;gap:10px}
.pre{margin:0;padding:10px 12px;background:var(--bg);border:1px solid var(--bdr);border-radius:8px;font:12px/1.45 var(--mono);white-space:pre-wrap;word-break:break-word;max-height:320px;overflow:auto}
.diff-line{display:block;padding:0 4px}
.diff-add{color:var(--em);background:var(--em-bg)}
.diff-del{color:var(--rd);background:var(--rd-bg)}
.diff-hunk{color:var(--bl)}
.errbox{padding:9px 11px;border-radius:8px;background:var(--rd-bg);border:1px solid var(--rd);color:var(--rd);font:12px/1.4 var(--mono);white-space:pre-wrap;word-break:break-word}
.okbox{padding:9px 11px;border-radius:8px;background:var(--em-bg);border:1px solid var(--em);color:var(--em);font:12px/1.4 var(--sans);white-space:pre-wrap;word-break:break-word}
.warnbox{padding:8px 10px;border-radius:8px;background:var(--am-bg);border:1px solid var(--am);color:var(--am);font:12px/1.4 var(--sans)}
.ep-editor{background:var(--card);border:1px solid var(--bl);border-radius:12px;padding:15px 16px;margin-bottom:14px;display:flex;flex-direction:column;gap:12px}
.ep-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px}
.field{display:flex;flex-direction:column;gap:4px;min-width:0}
.field label{font-size:12px;color:var(--mut);font-weight:500}
.field input[type="text"],.field input[type="password"],.field input[type="number"],.field select{width:100%;font:13px/1.4 var(--sans);color:var(--txt);background:var(--bg);border:1px solid var(--bdr);border-radius:8px;padding:7px 10px;outline:none}
.field input:focus,.field select:focus{border-color:var(--bl)}
.field input[readonly]{opacity:.72;cursor:not-allowed}
.inp-row{display:flex;gap:6px;align-items:center}
.inp-row>input{flex:1;min-width:0}
.chk-row{display:flex;flex-wrap:wrap;gap:14px;align-items:center;font-size:12px;color:var(--txt)}
.chk-row label{display:inline-flex;align-items:center;gap:6px;cursor:pointer}
.model-box{background:var(--elev);border:1px solid var(--bdr);border-radius:10px;padding:10px 12px;display:flex;flex-direction:column;gap:8px}
.model-list{display:flex;flex-wrap:wrap;gap:6px;max-height:210px;overflow:auto;padding:2px 0}
.mitem{display:inline-flex;align-items:center;gap:4px;padding:3px 8px;border-radius:7px;font:12px/1.3 var(--mono);background:var(--card);border:1px solid var(--bdr);color:var(--txt);max-width:100%}
.mitem.primary{border-color:var(--em);background:var(--em-bg);color:var(--em)}
.mitem.allowed:not(.primary){border-color:var(--bl);background:var(--bl-bg);color:var(--bl)}
.mitem button{padding:1px 5px;font-size:11px;border-radius:5px;border:none;background:transparent;color:inherit;cursor:pointer}
.mitem button:hover{background:rgba(128,128,128,.18)}
.mitem input[type="checkbox"]{margin:0;cursor:pointer}
.card-actions{display:flex;flex-wrap:wrap;gap:6px;align-items:center;padding-top:4px;border-top:1px solid var(--bdr);margin-top:auto}
.card-actions button{padding:4px 8px;font-size:11px}
.card.clickable{cursor:pointer;transition:border-color .15s}
.card.clickable:hover{border-color:var(--bl)}
.card.selected{border-color:var(--bl);box-shadow:0 0 0 1px var(--bl)}
.usage-box{padding:6px 8px;border-radius:8px;background:var(--elev);border:1px solid var(--bdr);display:flex;flex-direction:column;gap:2px;font-size:11px}
.usage-main{font-weight:600;color:var(--txt);font-family:var(--mono)}
.usage-sub{color:var(--mut);font-family:var(--mono)}
.ledger-panel{background:var(--card);border:1px solid var(--bl);border-radius:12px;padding:14px 16px;margin-bottom:14px;display:flex;flex-direction:column;gap:10px}
.kpi-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:8px}
.kpi{background:var(--elev);border:1px solid var(--bdr);border-radius:8px;padding:8px 10px}
.kpi-lbl{font-size:11px;color:var(--mut)}
.kpi-val{font-size:14px;font-weight:700;font-family:var(--mono);margin-top:2px}
.kpi-sub{font-size:11px;color:var(--mut);font-family:var(--mono);margin-top:1px}
.lrow-hd{display:grid;grid-template-columns:72px 76px 108px 1fr auto auto;gap:8px;align-items:center;padding:8px 12px;cursor:pointer;font-size:12px}
.lrow-hd:hover{background:var(--elev)}
button:disabled{opacity:.55;cursor:wait}
details{font-size:12px;color:var(--mut)}
details summary{cursor:pointer;color:var(--txt);margin-bottom:6px}
footer{margin-top:26px;padding-top:14px;border-top:1px solid var(--bdr);text-align:center;font-size:12px;color:var(--mut)}
@media (max-width:720px){.trow-hd,.lrow-hd{grid-template-columns:1fr auto}}
__AXON_POWER_CSS__
__AXON_COMPUTE_CSS__
</style>
</head>
<body>
<div class="wrap">
  <header class="topbar">
    <div class="brand-row">
      <span class="brand">AXON 算力池看板</span>
      <span class="pill">127.0.0.1:__AXON_PORT__</span>
      <span id="connPill" class="pill ok"><span class="dot pulse"></span><span>已连接 · 实时刷新</span></span>
      <span id="sumPill" class="pill">空闲 · 0 槽位就绪</span>
      <span id="tokPill" class="pill" style="display:none"></span>
      <span id="hgPill" class="pill" style="display:none"></span>
    </div>
    <div class="ctrl-row">
      <button id="pauseBtn" type="button">暂停自动刷新</button>
      <button id="refreshBtn" type="button">立即刷新</button>
      <button id="themeBtn" type="button">浅色</button>
    </div>
  </header>
  <div id="errBanner" class="banner"></div>
__AXON_COMPUTE_HTML__
  <section><div class="sec-hd"><h2>任务编排 (Missions)</h2><div class="chips"><span id="missionSsePill" class="pill">SSE 连接中</span><span id="missionCount" class="meta"></span></div></div><div id="missionHost"></div></section>
  <section><div class="sec-hd"><h2>正在执行与排队中的子代理</h2><span id="activeCount" class="meta"></span></div><div id="activeHost"></div></section>
  <section><div class="sec-hd"><h2>算力池槽位状态</h2><div class="ctrl-row"><div id="usageWinTabs" class="chips"></div><span id="slotMeta" class="meta"></span><button id="addEpBtn" class="active" type="button">+ 添加中转站 API</button></div></div><div id="epEditorHost"></div><div id="slotLedgerHost"></div><div id="slotHost"></div></section>
  <section><div class="sec-hd"><h2>最近交付记录</h2><div id="filterTabs" class="chips"></div></div><div id="recentHost"></div></section>
  <footer>AXON / 本地仅回环展示 · 自动刷新 1.5s · 不包含完整提示词或凭据</footer>
</div>
<script>
(function(){
"use strict";
const CFG={port:__AXON_PORT__,token:"__AXON_UI_TOKEN__"};
const STAGES={queued:"排队中",creating_worktree:"创建隔离工作树",probing_slots:"探测可用槽位",models:"读取模型列表",usage:"检查账号额度",prefill:"首字预填充",running_model:"模型执行中",running:"模型执行中",thinking:"思考中",tool:"调用工具",text:"生成输出",verifying:"运行验证命令",quota_after:"收尾额度采样",inspecting_changes:"核查工作树改动",cancelling:"终止中",completed:"已完成",failed:"失败",cancelled:"已取消"};
const FILTERS=[["all","全部"],["writer","写入"],["readonly","只读"],["failed","失败/取消"]];
const expandedIds=new Set(),ledgerExpandedIds=new Set(),loadedOutputs=new Map(),loadedDiffs=new Map(),cancelArmed=new Map(),deleteArmed=new Map();
const USAGE_WINS=[["today","今日"],["7d","7天"],["all","累计"]];
let usageWindow="all",selectedSlotId=null,slotLedgerData=null,slotLedgerLoading=false,slotLedgerError=null;
let showAllEndpoints=false,activeFilter="all",paused=false,pollTimer=null,lastData=null,clockSkewMs=0;
let globalMaxCostTier="free_pool",epEditorState=null;
const missionsMap=new Map();
let missionOrder=[],missionEs=null,missionSseOk=false;

const $=id=>document.getElementById(id);
const el=(tag,cls,txt)=>{const n=document.createElement(tag);if(cls)n.className=cls;if(txt!==undefined&&txt!==null)n.textContent=String(txt);return n;};
const fmtSec=s=>{const v=Math.max(0,Math.floor(s||0));if(v<60)return v+"s";const m=Math.floor(v/60),r=v%60;return m<60?(m+"m "+r+"s"):(Math.floor(m/60)+"h "+(m%60)+"m");};
const fmtTok=n=>{if(n==null||!Number.isFinite(Number(n)))return "-";const v=Number(n);if(v>=1e6)return (v/1e6).toFixed(2)+"M";if(v>=1e3)return (v/1e3).toFixed(1)+"k";return String(Math.round(v));};
const pad2=n=>String(n).padStart(2,"0");
const fmtTs=ms=>{if(!ms)return "-";const d=new Date(Number(ms));return pad2(d.getMonth()+1)+"-"+pad2(d.getDate())+" "+pad2(d.getHours())+":"+pad2(d.getMinutes())+":"+pad2(d.getSeconds());};
const localTodayStartMs=()=>{const d=new Date();return new Date(d.getFullYear(),d.getMonth(),d.getDate()).getTime();};
const windowSinceMs=w=>w==="today"?localTodayStartMs():w==="7d"?(localTodayStartMs()-6*86400000):null;
const pickWinStats=(map,id)=>{const u=map&&map[id];return !u?null:usageWindow==="today"?u.today:usageWindow==="7d"?u.last7d:u.allTime;};
const stageZh=s=>STAGES[s]||s||"执行中";
const roleZh=r=>r==="writer"?"工作树写入":"只读调研";
const nowServerMs=()=>Date.now()+clockSkewMs;

function getTheme(){try{return localStorage.getItem("axon_dash_theme")||"";}catch(_){return "";}}
function applyTheme(t){
  if(t==="dark"||t==="light")document.documentElement.setAttribute("data-theme",t);
  else document.documentElement.removeAttribute("data-theme");
  const isLight=t==="light"||(!t&&window.matchMedia&&window.matchMedia("(prefers-color-scheme:light)").matches);
  $("themeBtn").textContent=isLight?"深色":"浅色";
}
function toggleTheme(){
  const cur=document.documentElement.getAttribute("data-theme");
  const isLight=cur==="light"||(!cur&&window.matchMedia&&window.matchMedia("(prefers-color-scheme:light)").matches);
  const next=isLight?"dark":"light";
  try{localStorage.setItem("axon_dash_theme",next);}catch(_){}
  applyTheme(next);
}

function setConn(ok,msg){
  const p=$("connPill"),b=$("errBanner");p.replaceChildren();
  if(ok){
    p.className="pill ok";p.append(el("span","dot pulse"),el("span","","已连接 · 实时刷新"));
    b.className="banner";b.textContent="";
  }else{
    p.className="pill rd";p.append(el("span","dot"),el("span","","连接异常 · 重试中"));
    b.className="banner show";b.textContent="无法连接本地守护进程 (127.0.0.1:"+CFG.port+")："+(msg||"请求失败")+"，将自动重连。";
  }
}

function renderTop(d){
  const dm=d.daemon||{},run=dm.runningJobs||0,q=dm.queuedJobs||0,sp=$("sumPill");
  if(run>0||q>0){sp.className="pill bl";sp.textContent=run+" 运行中 · "+q+" 排队中";}
  else{
    const sl=d.slots||{};
    const ready=(sl.cliAccounts||[]).filter(a=>a.enabled!==false&&a.driverState!=="unavailable").length+(sl.endpoints||[]).filter(e=>e.enabled&&e.eligibleUnderPolicy).length;
    sp.className="pill ok";sp.textContent="空闲 · "+ready+" 槽位就绪";
  }
  const hg=d.hostGuard,hp=$("hgPill");
  if(hg&&hg.enabled!==false){
    hp.style.display="inline-flex";
    hp.className="pill"+(hg.state==="paused"?" rd":hg.state==="throttled"?" am":"");
    hp.textContent="CPU "+(hg.cpuUsedPercent!=null?hg.cpuUsedPercent+"%":"-")+" · 内存 "+(hg.memoryUsedPercent!=null?hg.memoryUsedPercent+"%":"-")+" · 上限 "+(hg.effectiveGlobalConcurrency!=null?hg.effectiveGlobalConcurrency:"-");
    hp.title=hg.reason||"主机负载保护";
  }else hp.style.display="none";
  const tp=$("tokPill"),tot=d.ledger&&d.ledger.totalTokens;
  if(tp){if(tot>0){tp.style.display="inline-flex";tp.textContent="累计 "+fmtTok(tot)+" tok";}else tp.style.display="none";}
}

function activityPill(j,now){
  const p=el("span","pill");
  if(j.blockingState==="needs_human"){p.className="pill am";p.title=j.blockingReason||"needs_human";p.append(el("span","dot"),el("span","","需人工介入"));return p;}
  if(j.blockingState==="stopped"){p.className="pill rd";p.title=j.blockingReason||"stopped";p.append(el("span","dot"),el("span","","已停止"));return p;}
  const st=j.activityState||j.activity||(j.status==="cancelling"?"cancelling":j.status==="queued"?"queued":"working");
  const age=Math.max(0,Math.floor((now-(j.lastActivityAtMs||j.lastHeartbeatAtMs||j.lastEventAtMs||j.startedAtMs||j.createdAtMs||now))/1000));
  if(st==="active"){p.className="pill ok";p.append(el("span","dot pulse"),el("span","","活跃 · "+age+"s 前有心跳"));}
  else if(st==="starting"){p.className="pill bl";p.append(el("span","dot pulse"),el("span","","启动中"));}
  else if(st==="queued"){p.className="pill";p.append(el("span","dot"),el("span","","排队等待中"));}
  else if(st==="possibly_stalled"){p.className="pill am";p.append(el("span","dot"),el("span","","疑似卡住 · "+age+"s 无新动作"));}
  else if(st==="cancelling"){p.className="pill vi";p.append(el("span","dot pulse"),el("span","","正在终止..."));}
  else{p.className="pill bl";p.append(el("span","dot pulse"),el("span","","执行中"));}
  return p;
}

function updateTickEl(node,now){
  const sec=Math.max(0,Math.floor((now-Number(node.dataset.tickBase||now))/1000));
  if(node.dataset.tickKind==="wait"){
    const pos=node.dataset.qpos;
    node.textContent=(pos?"排队第 #"+pos+" 位 · ":"")+"已等待 "+fmtSec(sec);
  }else node.textContent="已运行 "+fmtSec(sec);
}

async function doCancel(jobId){
  const t=cancelArmed.get(jobId);if(t){clearTimeout(t);cancelArmed.delete(jobId);}
  try{
    const r=await fetch("/api/jobs/"+encodeURIComponent(jobId)+"/cancel",{method:"POST",headers:{"X-Axon-Ui-Token":CFG.token,"Content-Type":"application/json"},body:"{}"});
    if(!r.ok)throw new Error("HTTP "+r.status);
  }catch(e){setConn(false,"取消任务失败: "+e.message);}
  pollNow();
}

function renderActive(d){
  const host=$("activeHost");host.replaceChildren();
  const list=d.active||[];
  $("activeCount").textContent=list.length?("共 "+list.length+" 项"):"当前空闲";
  if(!list.length){host.append(el("div","empty","当前没有正在执行或排队中的子代理任务。"));return;}
  const now=nowServerMs(),grid=el("div","grid");
  for(const j of list){
    const c=el("div","card"),isQ=j.status==="queued",top=el("div","row"),left=el("div","chips");
    left.append(el("span","pill "+(j.role==="writer"?"vi":"bl"),roleZh(j.role)),el("span","chip",j.slotDisplayName||j.slotId||"等待分配槽位"));
    if(j.model)left.append(el("span","chip",j.model));
    top.append(left,activityPill(j,now));c.append(top);
    const ttl=el("div","title",j.title||j.jobId);ttl.title=j.title||j.jobId;c.append(ttl);
    const mid=el("div","row meta"),tm=el("span","");
    tm.dataset.tickBase=String(isQ?(j.enqueuedAtMs||j.queuedAtMs||j.createdAtMs||now):(j.startedAtMs||j.createdAtMs||now));
    tm.dataset.tickKind=isQ?"wait":"run";tm.dataset.qpos=j.queuePosition!=null?String(j.queuePosition):"";
    updateTickEl(tm,now);mid.append(tm,el("span","","阶段："+stageZh(j.stage||j.status)));c.append(mid);

    const ev=el("div","chips"),tc=j.toolCalls??j.toolCallCount??0;
    if(j.prefillElapsedMs!=null){const sec=(j.prefillElapsedMs/1000).toFixed(1);const tok=j.estimatedContextTokens!=null?(" · ~"+j.estimatedContextTokens+" tok"):"";ev.append(el("span","chip","预填充 "+sec+"s"+tok));}
    if(j.blockingState&&j.blockingReason)ev.append(el("span","chip",j.blockingReason));
    if(tc>0||j.lastToolName)ev.append(el("span","chip","工具调用 "+tc+" 次"+(j.lastToolName?" · "+j.lastToolName:"")));
    if(j.streamBytes>0)ev.append(el("span","chip",(j.streamBytes/1024).toFixed(1)+" KB"));
    if(Array.isArray(j.touchedFiles)&&j.touchedFiles.length)ev.append(el("span","chip",j.touchedFiles.length+" 个文件"));
    if(j.heartbeatCount>0)ev.append(el("span","chip","心跳 "+j.heartbeatCount));
    if(j.lastEvent)ev.append(el("span","chip",j.lastEvent));
    if(ev.childNodes.length)c.append(ev);

    if(j.role==="writer"&&Array.isArray(j.ownedFiles)&&j.ownedFiles.length){
      const oc=el("div","chips");
      j.ownedFiles.slice(0,4).forEach(f=>oc.append(el("span","chip",f)));
      if(j.ownedFiles.length>4)oc.append(el("span","chip","+"+(j.ownedFiles.length-4)));
      c.append(oc);
    }
    if(j.status!=="cancelling"){
      const foot=el("div","row"),act=el("div","chips");foot.append(el("span","meta",j.jobId));
      if(cancelArmed.has(j.jobId)){
        const okb=el("button","danger","确认取消?"),keep=el("button","","保留");
        okb.onclick=()=>doCancel(j.jobId);
        keep.onclick=()=>{const t=cancelArmed.get(j.jobId);if(t)clearTimeout(t);cancelArmed.delete(j.jobId);if(lastData)renderActive(lastData);};
        act.append(okb,keep);
      }else{
        const cb=el("button","","取消任务");
        cb.onclick=()=>{cancelArmed.set(j.jobId,setTimeout(()=>{cancelArmed.delete(j.jobId);if(lastData)renderActive(lastData);},4000));if(lastData)renderActive(lastData);};
        act.append(cb);
      }
      foot.append(act);c.append(foot);
    }
    grid.append(c);
  }
  host.append(grid);
}

function fmtReset(raw){
  if(!raw)return "";
  const ts=Date.parse(raw);
  if(Number.isFinite(ts)){
    const diff=Math.floor((ts-nowServerMs())/1000);
    return diff>0?(fmtSec(diff)+"后重置"):"即将重置";
  }
  return String(raw).trim().slice(0,24)+" 重置";
}

function appendQuotaRow(card,label,rawFrac,resetRaw,extraTag){
  const v=Number(rawFrac),pct=Math.max(0,Math.min(100,Math.round(v<=1?v*100:v)));
  const br=el("div","bar"),fill=el("i",pct<15?"low":pct<35?"warn":"");
  fill.style.width=pct+"%";br.append(fill);
  const rstText=fmtReset(resetRaw);
  const txt=label+" "+pct+"%"+(rstText?" · "+rstText:"")+(extraTag?" · "+extraTag:"");
  card.append(el("div","meta",txt),br);
}

function appendUsageBox(card,st){
  const box=el("div","usage-box");
  if(st&&st.tokenKnownCalls>0){
    const hit=st.promptTokens>0?Math.round(st.cachedPromptTokens*100/st.promptTokens):0;
    box.append(el("div","usage-main","总计 "+fmtTok(st.totalTokens)+" tok · "+st.calls+" 次"));
    box.append(el("div","usage-sub","入 "+fmtTok(st.promptTokens)+" · 缓 "+fmtTok(st.cachedPromptTokens)+" ("+hit+"%) · 出 "+fmtTok(st.completionTokens)));
  }else if(st&&st.calls>0){
    box.append(el("div","usage-main","调用 "+st.calls+" 次 · 订阅制无明细"));
    box.append(el("div","usage-sub","成功 "+st.completed+" · 失败 "+st.failed+(st.avgLatencyMs?" · 均耗时 "+fmtSec(st.avgLatencyMs/1000):"")));
  }else{
    box.append(el("div","usage-sub","本时段暂无调用"));
  }
  card.append(box);
}

function tokTip(u){
  if(!u)return "";
  const p=u.promptTokens??u.prompt_tokens,c=u.cachedPromptTokens??u.cached_prompt_tokens,o=u.completionTokens??u.completion_tokens;
  return "入 "+fmtTok(p)+" · 缓 "+fmtTok(c)+" · 出 "+fmtTok(o);
}

function makeTokChip(u){
  const tot=u&&(u.totalTokens??u.total_tokens);
  const p=u&&(u.promptTokens??u.prompt_tokens),o=u&&(u.completionTokens??u.completion_tokens);
  const val=tot!=null?tot:(p!=null||o!=null?(Number(p||0)+Number(o||0)):null);
  if(val==null||val===0)return el("span","chip","订阅制无明细");
  const ch=el("span","chip",fmtTok(val)+" tok");ch.title=tokTip(u);return ch;
}

function renderUsageWinTabs(){
  const host=$("usageWinTabs");if(!host)return;host.replaceChildren();
  for(const [k,lbl] of USAGE_WINS){
    const b=el("button",usageWindow===k?"active":"",lbl);b.type="button";
    b.onclick=()=>{if(usageWindow===k)return;usageWindow=k;renderUsageWinTabs();if(lastData)renderSlots(lastData);if(selectedSlotId)loadSlotLedger(selectedSlotId,false);};
    host.append(b);
  }
}

async function loadSlotLedger(slotId,shouldScroll){
  selectedSlotId=slotId;slotLedgerLoading=true;slotLedgerError=null;
  renderSlotLedger();if(lastData)renderSlots(lastData);
  const since=windowSinceMs(usageWindow);
  const qs="window="+encodeURIComponent(usageWindow)+"&limit=50"+(since!=null?("&sinceMs="+since):"");
  try{
    const r=await fetch("/api/slots/"+encodeURIComponent(slotId)+"/ledger?"+qs,{cache:"no-store"});
    const d=await r.json().catch(()=>({}));
    if(!r.ok||!d.ok)throw new Error(d.error||("HTTP "+r.status));
    if(selectedSlotId===slotId)slotLedgerData=d;
  }catch(e){if(selectedSlotId===slotId)slotLedgerError=e.message;}
  finally{if(selectedSlotId===slotId){slotLedgerLoading=false;renderSlotLedger();}}
  if(shouldScroll){const h=$("slotLedgerHost");if(h&&h.scrollIntoView)h.scrollIntoView({behavior:"smooth",block:"nearest"});}
}

function toggleSlotLedger(slotId,forceOpen){
  if(!forceOpen&&selectedSlotId===slotId){selectedSlotId=null;slotLedgerData=null;slotLedgerError=null;renderSlotLedger();if(lastData)renderSlots(lastData);return;}
  loadSlotLedger(slotId,true);
}

function renderSlotLedger(){
  const host=$("slotLedgerHost");if(!host)return;host.replaceChildren();
  if(!selectedSlotId)return;
  const panel=el("div","ledger-panel"),hd=el("div","sec-hd"),left=el("div","chips"),right=el("div","ctrl-row");
  const d=slotLedgerData&&slotLedgerData.slotId===selectedSlotId?slotLedgerData:null;
  left.append(el("strong","",d?(d.displayName||d.slotId):selectedSlotId),el("span","chip",selectedSlotId));
  if(d&&d.model)left.append(el("span","chip",d.model));
  if(d&&d.costTier)left.append(el("span","chip",d.costTier));
  for(const [k,lbl] of USAGE_WINS){
    const b=el("button",usageWindow===k?"active":"",lbl);b.type="button";
    b.onclick=()=>{if(usageWindow===k)return;usageWindow=k;renderUsageWinTabs();if(lastData)renderSlots(lastData);loadSlotLedger(selectedSlotId,false);};
    right.append(b);
  }
  const rb=el("button","","刷新");rb.type="button";rb.onclick=()=>loadSlotLedger(selectedSlotId,false);
  const cb=el("button","","关闭");cb.type="button";cb.onclick=()=>{selectedSlotId=null;slotLedgerData=null;slotLedgerError=null;renderSlotLedger();if(lastData)renderSlots(lastData);};
  right.append(rb,cb);hd.append(left,right);panel.append(hd);
  if(slotLedgerError)panel.append(el("div","errbox","加载槽位账本失败："+slotLedgerError));
  if(slotLedgerLoading&&!d)panel.append(el("div","meta","正在加载槽位调用账本..."));
  if(d){
    const s=d.summary||{},kg=el("div","kpi-grid");
    const addKpi=(lbl,val,sub)=>{const k=el("div","kpi");k.append(el("div","kpi-lbl",lbl),el("div","kpi-val",val));if(sub)k.append(el("div","kpi-sub",sub));kg.append(k);};
    const hit=s.promptTokens>0?Math.round(s.cachedPromptTokens*100/s.promptTokens):0;
    addKpi("调用次数",String(s.calls||0),"成功 "+(s.completed||0)+" · 失败 "+(s.failed||0));
    addKpi("总 Token",s.tokenKnownCalls>0?fmtTok(s.totalTokens):"订阅制无明细",s.tokenKnownCalls>0?(s.tokenKnownCalls+" 次含明细"):"");
    addKpi("输入 / 缓存命中",s.tokenKnownCalls>0?fmtTok(s.promptTokens):"-",s.tokenKnownCalls>0?("缓 "+fmtTok(s.cachedPromptTokens)+" ("+hit+"%)"):"");
    addKpi("输出 Token",s.tokenKnownCalls>0?fmtTok(s.completionTokens):"-","");
    addKpi("平均耗时",s.avgLatencyMs?fmtSec(s.avgLatencyMs/1000):"-",s.lastUsedAtMs?("最近 "+fmtTs(s.lastUsedAtMs)):"");
    panel.append(kg);
    const list=d.entries||[];
    if(!list.length)panel.append(el("div","empty","该槽位在当前时段暂无调用记录。"));
    else{
      const tbl=el("div","tbl");
      for(const j of list){
        const row=el("div","trow"),rh=el("div","lrow-hd");
        rh.append(
          el("span","pill "+(j.status==="completed"?"ok":j.status==="failed"?"rd":"am"),j.stageLabel||stageZh(j.status)),
          el("span","pill "+(j.role==="writer"?"vi":"bl"),roleZh(j.role)),
          el("span","meta",fmtTs(j.finishedAtMs||j.createdAtMs)),
          el("span","title",j.title||j.jobId),
          makeTokChip(j.usage),
          el("span","meta",j.latencyMs!=null?fmtSec(j.latencyMs/1000):"-")
        );
        rh.onclick=()=>{if(ledgerExpandedIds.has(j.jobId))ledgerExpandedIds.delete(j.jobId);else ledgerExpandedIds.add(j.jobId);renderSlotLedger();};
        row.append(rh);
        if(ledgerExpandedIds.has(j.jobId)){
          const dr=el("div","drawer"),os=loadedOutputs.get(j.jobId);
          if(j.error)dr.append(el("div","errbox",j.error));
          if(j.summaryPreview)dr.append(el("pre","pre",j.summaryPreview));
          if(j.hasOutput||os){
            const ob=el("button","",os?(os.hasMore?"加载更多输出":"重新加载输出"):"加载完整输出");ob.type="button";
            ob.onclick=()=>loadOutput(j.jobId,Boolean(os&&os.hasMore));dr.append(el("div","chips",ob));
          }
          if(os)dr.append(el("pre","pre",os.text||"(空输出)"));
          const det=el("details","");
          det.append(el("summary","","技术元数据"),el("pre","pre",JSON.stringify({jobId:j.jobId,model:j.model,usage:j.usage,timings:j.timings,routingReason:j.routingReason,changedFiles:j.changedFiles},null,2)));
          dr.append(det);row.append(dr);
        }
        tbl.append(row);
      }
      panel.append(tbl);
    }
  }
  host.append(panel);
}

function renderSlots(d){
  const host=$("slotHost");host.replaceChildren();
  const sl=d.slots||{},clis=(sl.cliAccounts||[]).filter(a=>a.enabled!==false),eps=sl.endpoints||[],usageMap=sl.slotUsage||{};
  if(sl.maxCostTier)globalMaxCostTier=sl.maxCostTier;
  const priEps=eps.filter(e=>e.enabled&&(e.eligibleUnderPolicy||e.inFlight>0)),hidEps=eps.filter(e=>!e.enabled||(!e.eligibleUnderPolicy&&!e.inFlight));
  $("slotMeta").textContent="并发 "+(sl.globalInFlight||0)+"/"+(sl.maxGlobalConcurrency||"-")+" · 成本上限 "+globalMaxCostTier;
  const grid=el("div","slot-grid");
  for(const a of clis){
    const sid="cli:"+a.account,c=el("div","card clickable"+(selectedSlotId===sid?" selected":""),""),r1=el("div","row"),ch=el("div","chips");
    c.onclick=ev=>{if(ev.target.closest("button,input,select,a"))return;toggleSlotLedger(sid,false);};
    r1.append(el("strong","",a.displayName||a.account),el("span","pill "+(a.inFlight>0?"bl":"ok"),(a.inFlight||0)+"/"+(a.maxConcurrency||1)));
    if(a.model)ch.append(el("span","chip",a.model));
    ch.append(el("span","chip",a.writerCapable?"写入/只读":"只读"));
    const p50=a.profile&&(a.profile.p50LatencyMs??a.profile.latencyP50Ms);
    if(p50!=null)ch.append(el("span","chip","P50 "+Math.round(p50)+"ms"));
    c.append(r1,ch);
    const rem=a.remaining||{},rst=a.resetAt||{};
    const lowerModel=String(a.model||"").toLowerCase();
    const is3p=lowerModel.startsWith("claude-")||lowerModel.startsWith("gpt-");
    const k5=is3p?(rem["3p-5h"]!=null?"3p-5h":(rem["gemini-5h"]!=null?"gemini-5h":null)):(rem["gemini-5h"]!=null?"gemini-5h":(rem["3p-5h"]!=null?"3p-5h":null));
    const kw=is3p?(rem["3p-weekly"]!=null?"3p-weekly":(rem["gemini-weekly"]!=null?"gemini-weekly":null)):(rem["gemini-weekly"]!=null?"gemini-weekly":(rem["3p-weekly"]!=null?"3p-weekly":null));
    if(k5!=null||kw!=null){
      if(k5!=null)appendQuotaRow(c,"5h 额度",rem[k5],rst[k5],kw==null?a.budgetState:"");
      if(kw!=null)appendQuotaRow(c,"周额度",rem[kw],rst[kw],a.budgetState);
    }else if(a.minRemaining!=null){
      const rawRem=Number(a.minRemaining);const pct=Math.max(0,Math.min(100,Math.round(rawRem<=1?rawRem*100:rawRem))),br=el("div","bar"),fill=el("i",pct<15?"low":pct<35?"warn":"");
      fill.style.width=pct+"%";br.append(fill);
      c.append(br,el("div","meta","剩余额度 "+pct+"%"+(a.budgetState?" · "+a.budgetState:"")));
    }else if(a.budgetState)c.append(el("div","meta","额度状态："+a.budgetState));
    appendUsageBox(c,pickWinStats(usageMap,sid));
    const act=el("div","card-actions"),lb=el("button",selectedSlotId===sid?"active":"","查看账本");
    lb.type="button";lb.onclick=()=>toggleSlotLedger(sid,true);act.append(lb);c.append(act);
    grid.append(c);
  }
  for(const e of (showAllEndpoints?priEps.concat(hidEps):priEps)){
    const c=el("div","card clickable"+(selectedSlotId===e.id?" selected":""),""),r1=el("div","row"),ch=el("div","chips");
    c.onclick=ev=>{if(ev.target.closest("button,input,select,a"))return;toggleSlotLedger(e.id,false);};
    const stCls=!e.enabled||!e.eligibleUnderPolicy?"":(e.inFlight>0?"bl":"ok");
    r1.append(el("strong","",e.displayName||e.id),el("span","pill "+stCls,(e.inFlight||0)+"/"+(e.maxConcurrency||1)));
    if(e.model)ch.append(el("span","chip",e.model));
    if(e.costTier)ch.append(el("span","chip",e.costTier));
    ch.append(el("span","chip",e.keyPresent===false?"缺密钥":"密钥已就绪"));
    if(e.writerCapable)ch.append(el("span","chip","支持写入"));
    const p50=e.profile&&(e.profile.p50LatencyMs??e.profile.latencyP50Ms);
    if(p50!=null)ch.append(el("span","chip","P50 "+Math.round(p50)+"ms"));
    c.append(r1,ch);
    if(!e.enabled)c.append(el("div","meta","状态：已停用"));
    else if(e.skipReason)c.append(el("div","meta","受限："+e.skipReason));
    appendUsageBox(c,pickWinStats(usageMap,e.id));
    if(e.powerControllable)appendPowerBar(c,e);
    const act=el("div","card-actions");
    const lb=el("button",selectedSlotId===e.id?"active":"","查看账本");
    lb.type="button";lb.onclick=()=>toggleSlotLedger(e.id,true);
    const editBtn=el("button","","编辑 / 获取模型");
    editBtn.type="button";editBtn.onclick=()=>openEditEndpoint(e.id);
    const togBtn=el("button","",e.enabled?"停用":"启用");
    togBtn.type="button";togBtn.onclick=()=>toggleEndpointEnabled(e.id,!e.enabled);
    act.append(lb,editBtn,togBtn);
    if(deleteArmed.has(e.id)){
      const okDel=el("button","danger","确认删除?");okDel.type="button";okDel.onclick=()=>doDeleteEndpoint(e.id);
      const keep=el("button","","保留");keep.type="button";
      keep.onclick=()=>{const t=deleteArmed.get(e.id);if(t)clearTimeout(t);deleteArmed.delete(e.id);if(lastData)renderSlots(lastData);};
      act.append(okDel,keep);
    }else{
      const delBtn=el("button","","删除");delBtn.type="button";
      delBtn.onclick=()=>{deleteArmed.set(e.id,setTimeout(()=>{deleteArmed.delete(e.id);if(lastData)renderSlots(lastData);},4000));if(lastData)renderSlots(lastData);};
      act.append(delBtn);
    }
    c.append(act);
    grid.append(c);
  }
  if(!grid.childNodes.length)host.append(el("div","empty","暂无已启用的算力槽位。可点击右上角「+ 添加中转站 API」接入。"));else host.append(grid);
  if(hidEps.length){
    const w=el("div","");w.style.marginTop="10px";
    const btn=el("button","",showAllEndpoints?("收起未启用/受限端点 ("+hidEps.length+")"):("显示未启用/受限端点 ("+hidEps.length+")"));
    btn.type="button";
    btn.onclick=()=>{showAllEndpoints=!showAllEndpoints;if(lastData)renderSlots(lastData);};
    w.append(btn);host.append(w);
  }
}

function uiHeaders(withJson){
  const h={"X-Axon-Ui-Token":CFG.token};
  if(withJson)h["Content-Type"]="application/json";
  return h;
}

async function fetchEndpointsMeta(){
  const r=await fetch("/api/endpoints",{cache:"no-store",headers:uiHeaders(false)});
  const d=await r.json().catch(()=>({}));
  if(!r.ok||!d.ok)throw new Error(d.error||("HTTP "+r.status));
  if(d.maxCostTier)globalMaxCostTier=d.maxCostTier;
  return d;
}

function openCreateEndpoint(){
  epEditorState={
    mode:"create",id:"",displayName:"",baseUrl:"",apiKey:"",apiKeyEnv:"",clearApiKey:false,
    keyPresent:false,keyStoredInVault:false,showKey:false,model:"",allowedModels:[],
    fetchedModels:[],modelFilter:"",fetchMsg:"",fetchOk:null,fetching:false,
    family:"openai",costTier:"free_pool",maxConcurrency:2,rank:60,
    enabled:true,supportsTools:true,allowPrivateNetwork:false,saving:false,saveMsg:"",saveOk:null
  };
  renderEpEditor();
}

async function openEditEndpoint(id){
  try{
    const d=await fetchEndpointsMeta();
    const ep=(d.endpoints||[]).find(x=>x.id===id);
    if(!ep)throw new Error("未找到端点 "+id);
    const allowed=Array.isArray(ep.allowedModels)?ep.allowedModels.slice():[];
    epEditorState={
      mode:"update",id:ep.id||"",displayName:ep.displayName||"",baseUrl:ep.baseUrl||"",
      apiKey:"",apiKeyEnv:ep.apiKeyEnv||"",clearApiKey:false,
      keyPresent:Boolean(ep.keyPresent),keyStoredInVault:Boolean(ep.keyStoredInVault),showKey:false,
      model:ep.model||"",allowedModels:allowed,fetchedModels:allowed.slice(),
      modelFilter:"",fetchMsg:"",fetchOk:null,fetching:false,
      family:ep.family||"openai",costTier:ep.costTier||"free_pool",
      maxConcurrency:ep.maxConcurrency||2,rank:ep.rank!=null?ep.rank:60,
      enabled:ep.enabled!==false,supportsTools:Boolean(ep.supportsTools),
      allowPrivateNetwork:Boolean(ep.allowPrivateNetwork),saving:false,saveMsg:"",saveOk:null
    };
    renderEpEditor();
  }catch(e){
    epEditorState={
      mode:"error",saveMsg:"读取端点配置失败："+e.message,saveOk:false
    };
    renderEpEditor();
  }
}

async function toggleEndpointEnabled(id,nextEnabled){
  try{
    const d=await fetchEndpointsMeta();
    const ep=(d.endpoints||[]).find(x=>x.id===id);
    if(!ep)throw new Error("未找到端点 "+id);
    const payload={
      mode:"update",id:ep.id,displayName:ep.displayName,enabled:nextEnabled,family:ep.family,
      baseUrl:ep.baseUrl,apiKey:"",apiKeyEnv:ep.apiKeyEnv||"",clearApiKey:false,
      model:ep.model,allowedModels:ep.allowedModels||[],costTier:ep.costTier,
      maxConcurrency:ep.maxConcurrency||2,rank:ep.rank!=null?ep.rank:60,
      supportsTools:Boolean(ep.supportsTools),allowPrivateNetwork:Boolean(ep.allowPrivateNetwork)
    };
    const r=await fetch("/api/endpoints",{method:"POST",headers:uiHeaders(true),body:JSON.stringify(payload)});
    const out=await r.json().catch(()=>({}));
    if(!r.ok||!out.ok)throw new Error(out.error||("HTTP "+r.status));
    await pollNow();
  }catch(e){setConn(false,"切换端点状态失败: "+e.message);}
}

async function doDeleteEndpoint(id){
  const t=deleteArmed.get(id);if(t){clearTimeout(t);deleteArmed.delete(id);}
  try{
    const r=await fetch("/api/endpoints/"+encodeURIComponent(id),{method:"DELETE",headers:uiHeaders(false)});
    const out=await r.json().catch(()=>({}));
    if(!r.ok||!out.ok)throw new Error(out.error||("HTTP "+r.status));
    if(epEditorState&&epEditorState.id===id){epEditorState=null;renderEpEditor();}
    await pollNow();
  }catch(e){setConn(false,"删除端点失败: "+e.message);}
}

function updateTierHint(hintEl){
  if(!epEditorState||!hintEl)return;
  if(epEditorState.costTier!=="free_pool"&&globalMaxCostTier==="free_pool"){
    hintEl.style.display="block";
    hintEl.textContent="提示：当前全局成本上限为 free_pool，保存后该 "+epEditorState.costTier+" 端点会保留在列表中但暂不参与默认自动派单；如需日常直接使用，可选 free_pool。";
  }else{
    hintEl.style.display="none";
    hintEl.textContent="";
  }
}

function renderModelPicker(boxHost,modelInput){
  const s=epEditorState;if(!s||!boxHost)return;
  boxHost.replaceChildren();
  const poolSet=new Set();
  for(const m of s.fetchedModels||[])if(m)poolSet.add(m);
  for(const m of s.allowedModels||[])if(m)poolSet.add(m);
  if(s.model)poolSet.add(s.model);
  const allModels=Array.from(poolSet);
  if(!allModels.length)return;
  const kw=(s.modelFilter||"").trim().toLowerCase();
  const filtered=kw?allModels.filter(m=>m.toLowerCase().includes(kw)):allModels;
  const allowedSet=new Set(s.allowedModels||[]);

  const hd=el("div","row");
  const filterInp=el("input","");filterInp.type="text";filterInp.placeholder="筛选模型名称...";
  filterInp.value=s.modelFilter||"";filterInp.style.cssText="flex:1;min-width:160px;font:12px/1.3 var(--sans);color:var(--txt);background:var(--bg);border:1px solid var(--bdr);border-radius:7px;padding:5px 8px";
  filterInp.oninput=()=>{
    s.modelFilter=filterInp.value;
    renderModelPicker(boxHost,modelInput);
    const nextInp=boxHost.querySelector("input[type='text']");
    if(nextInp){nextInp.focus();nextInp.setSelectionRange(nextInp.value.length,nextInp.value.length);}
  };
  const acts=el("div","chips");
  const info=el("span","meta","显示 "+Math.min(filtered.length,200)+"/"+filtered.length+"（共 "+allModels.length+" · 已选允许 "+allowedSet.size+"）");
  const selAllBtn=el("button","","全选当前筛选");selAllBtn.type="button";
  selAllBtn.onclick=()=>{
    const next=new Set(s.allowedModels||[]);
    filtered.forEach(m=>next.add(m));
    s.allowedModels=Array.from(next);
    renderModelPicker(boxHost,modelInput);
  };
  const onlyPriBtn=el("button","","仅保留主模型");onlyPriBtn.type="button";
  onlyPriBtn.onclick=()=>{
    s.allowedModels=s.model?[s.model]:[];
    renderModelPicker(boxHost,modelInput);
  };
  acts.append(info,selAllBtn,onlyPriBtn);
  hd.append(filterInp,acts);
  boxHost.append(hd);

  const list=el("div","model-list");
  for(const m of filtered.slice(0,200)){
    const isPri=s.model===m,isAllowed=allowedSet.has(m);
    const item=el("span","mitem"+(isPri?" primary":isAllowed?" allowed":""));
    const chk=el("input","");chk.type="checkbox";chk.checked=isAllowed;chk.title="加入或移出允许列表";
    chk.onchange=()=>{
      const next=new Set(s.allowedModels||[]);
      if(chk.checked)next.add(m);else next.delete(m);
      s.allowedModels=Array.from(next);
      renderModelPicker(boxHost,modelInput);
    };
    const pickBtn=el("button","",m+(isPri?" [主模型]":""));pickBtn.type="button";pickBtn.title="点击设为主模型";
    pickBtn.onclick=()=>{
      s.model=m;
      if(modelInput)modelInput.value=m;
      const next=new Set(s.allowedModels||[]);next.add(m);s.allowedModels=Array.from(next);
      renderModelPicker(boxHost,modelInput);
    };
    item.append(chk,pickBtn);
    list.append(item);
  }
  boxHost.append(list);
}

function renderEpEditor(){
  const host=$("epEditorHost");host.replaceChildren();
  const s=epEditorState;if(!s)return;
  if(s.mode==="error"){
    const box=el("div","ep-editor");
    box.append(el("div","errbox",s.saveMsg||"打开编辑框失败"));
    const close=el("button","","关闭");close.type="button";close.onclick=()=>{epEditorState=null;renderEpEditor();};
    const row=el("div","chips");row.append(close);box.append(row);host.append(box);return;
  }

  const card=el("div","ep-editor");
  const hdr=el("div","row");
  hdr.append(el("strong","",s.mode==="create"?"添加第三方中转站 API":"编辑中转站 API · "+s.id));
  const xBtn=el("button","","取消关闭");xBtn.type="button";xBtn.onclick=()=>{epEditorState=null;renderEpEditor();};
  hdr.append(xBtn);
  card.append(hdr);

  const g1=el("div","ep-grid");
  const makeField=(lbl,inp)=>{const f=el("div","field"),l=el("label","",lbl);f.append(l,inp);return f;};

  const nameInp=el("input","");nameInp.type="text";nameInp.placeholder="如：主力中转站";nameInp.value=s.displayName;
  nameInp.oninput=()=>{s.displayName=nameInp.value;};
  const idInp=el("input","");idInp.type="text";idInp.placeholder="留空自动生成（如 relay-demo）";idInp.value=s.id;
  if(s.mode==="update")idInp.readOnly=true;
  idInp.oninput=()=>{s.id=idInp.value;};
  const urlInp=el("input","");urlInp.type="text";urlInp.placeholder="如 api.example.com/v1（可省略协议头，远端默认 TLS）";urlInp.value=s.baseUrl;
  urlInp.oninput=()=>{s.baseUrl=urlInp.value;};
  g1.append(makeField("显示名称",nameInp),makeField("端点 ID（可选）",idInp),makeField("中转站 Base URL",urlInp));
  card.append(g1);

  const keyWrap=el("div","inp-row");
  const keyInp=el("input","");keyInp.type=s.showKey?"text":"password";keyInp.autocomplete="off";
  keyInp.placeholder=(s.mode==="update"&&s.keyPresent)?"已配置密钥（留空保持原密钥，输入新值则覆盖）":"粘贴 API Key（仅存本机私有密钥仓，不写入 pool.toml）";
  keyInp.value=s.apiKey;
  keyInp.oninput=()=>{s.apiKey=keyInp.value;};
  const toggleKeyBtn=el("button","",s.showKey?"隐藏":"显示");toggleKeyBtn.type="button";
  toggleKeyBtn.onclick=()=>{s.showKey=!s.showKey;keyInp.type=s.showKey?"text":"password";toggleKeyBtn.textContent=s.showKey?"隐藏":"显示";};
  keyWrap.append(keyInp,toggleKeyBtn);

  const modelInp=el("input","");modelInp.type="text";modelInp.placeholder="可手动填写，或点击下方模型列表自动填入";modelInp.value=s.model;
  modelInp.oninput=()=>{s.model=modelInp.value;};

  const g2=el("div","ep-grid");
  g2.append(makeField("API Key",keyWrap),makeField("默认主模型 (model)",modelInp));
  card.append(g2);

  if(s.mode==="update"&&s.keyPresent){
    const clrRow=el("div","chk-row"),clrLbl=el("label",""),clrChk=el("input","");
    clrChk.type="checkbox";clrChk.checked=s.clearApiKey;
    clrChk.onchange=()=>{s.clearApiKey=clrChk.checked;};
    clrLbl.append(clrChk,el("span","","清空已存密钥（同时移除密钥仓记录）"));
    clrRow.append(clrLbl);card.append(clrRow);
  }

  const fetchRow=el("div","chips");
  const fetchBtn=el("button","active",s.fetching?"正在拉取模型...":"手动获取模型");
  fetchBtn.type="button";fetchBtn.id="fetchModelsBtn";fetchBtn.disabled=s.fetching;
  const fetchStatus=el("span","meta",s.fetchMsg||"点击「手动获取模型」调用中转站 /v1/models 接口");
  if(s.fetchOk===true)fetchStatus.style.color="var(--em)";
  else if(s.fetchOk===false)fetchStatus.style.color="var(--rd)";
  const pickerBox=el("div","model-box");
  const refreshPicker=()=>{
    const has=((s.fetchedModels||[]).length>0)||((s.allowedModels||[]).length>0)||Boolean(s.model);
    pickerBox.style.display=has?"flex":"none";
    if(has)renderModelPicker(pickerBox,modelInp);
  };
  fetchBtn.onclick=async()=>{
    s.fetching=true;s.fetchMsg="正在向中转站请求模型列表...";s.fetchOk=null;
    fetchBtn.disabled=true;fetchBtn.textContent="正在拉取模型...";
    fetchStatus.style.color="var(--mut)";fetchStatus.textContent=s.fetchMsg;
    try{
      const body={
        baseUrl:s.baseUrl.trim(),
        apiKey:s.apiKey.trim(),
        endpointId:s.mode==="update"?s.id:null,
        apiKeyEnv:s.apiKeyEnv.trim()||null,
        allowPrivateNetwork:Boolean(s.allowPrivateNetwork)
      };
      const r=await fetch("/api/endpoints/models",{method:"POST",headers:uiHeaders(true),body:JSON.stringify(body)});
      const d=await r.json().catch(()=>({}));
      if(!r.ok||!d.ok)throw new Error(d.error||("HTTP "+r.status));
      s.fetchedModels=Array.isArray(d.models)?d.models:[];
      if(s.fetchedModels.length&&!s.model){
        s.model=s.fetchedModels[0];modelInp.value=s.model;
      }
      s.fetchOk=true;
      s.fetchMsg="已获取 "+s.fetchedModels.length+" 个模型 · "+(d.latencyMs||0)+"ms（"+(d.fetchedPath||"/v1/models")+"）";
      fetchStatus.style.color="var(--em)";fetchStatus.textContent=s.fetchMsg;
      refreshPicker();
    }catch(e){
      s.fetchOk=false;s.fetchMsg="获取失败："+e.message;
      fetchStatus.style.color="var(--rd)";fetchStatus.textContent=s.fetchMsg;
    }finally{
      s.fetching=false;fetchBtn.disabled=false;fetchBtn.textContent="手动获取模型";
    }
  };
  fetchRow.append(fetchBtn,fetchStatus);
  card.append(fetchRow,pickerBox);
  refreshPicker();

  const g3=el("div","ep-grid");
  const famSel=el("select","");
  [["openai","openai · OpenAI 兼容通用中转"],["deepseek","deepseek"],["gemini","gemini"],["anthropic","anthropic"]].forEach(([v,lbl])=>{
    const o=el("option","",lbl);o.value=v;if(s.family===v)o.selected=true;famSel.append(o);
  });
  famSel.onchange=()=>{s.family=famSel.value;};

  const tierSel=el("select","");
  [["free_pool","free_pool · 免费池/自有额度（默认可调度）"],["paid_low","paid_low · 低价付费档"],["paid_mid","paid_mid · 中价付费档"],["paid_high","paid_high · 高价付费档"]].forEach(([v,lbl])=>{
    const o=el("option","",lbl);o.value=v;if(s.costTier===v)o.selected=true;tierSel.append(o);
  });
  const tierHint=el("div","warnbox","");
  tierSel.onchange=()=>{s.costTier=tierSel.value;updateTierHint(tierHint);};

  const concInp=el("input","");concInp.type="number";concInp.min="1";concInp.max="32";concInp.value=String(s.maxConcurrency||2);
  concInp.oninput=()=>{s.maxConcurrency=Math.max(1,Math.min(32,parseInt(concInp.value,10)||1));};
  const rankInp=el("input","");rankInp.type="number";rankInp.value=String(s.rank!=null?s.rank:60);
  rankInp.oninput=()=>{s.rank=parseInt(rankInp.value,10)||0;};
  g3.append(makeField("协议族 (family)",famSel),makeField("费用档位 (costTier)",tierSel),makeField("并发上限 (1..32)",concInp),makeField("路由优先级 (rank)",rankInp));
  card.append(g3,tierHint);
  updateTierHint(tierHint);

  const chks=el("div","chk-row");
  const addChk=(lbl,checked,onChange)=>{const l=el("label",""),i=el("input","");i.type="checkbox";i.checked=checked;i.onchange=()=>onChange(i.checked);l.append(i,el("span","",lbl));chks.append(l);};
  addChk("启用该端点",s.enabled,v=>{s.enabled=v;});
  addChk("支持工具调用 / Writer 写入",s.supportsTools,v=>{s.supportsTools=v;});
  addChk("允许局域网私有 IP",s.allowPrivateNetwork,v=>{s.allowPrivateNetwork=v;});
  card.append(chks);

  const adv=el("details","");
  const envInp=el("input","");envInp.type="text";envInp.placeholder="留空自动生成 AXON_RELAY_..._API_KEY";envInp.value=s.apiKeyEnv||"";
  envInp.oninput=()=>{s.apiKeyEnv=envInp.value;};
  adv.append(el("summary","","高级选项：绑定已有环境变量名 (apiKeyEnv)"),makeField("环境变量名",envInp));
  card.append(adv);

  const msgBox=el("div","errbox","");msgBox.style.display=s.saveMsg?"block":"none";
  if(s.saveMsg){msgBox.className=s.saveOk?"okbox":"errbox";msgBox.textContent=s.saveMsg;}
  card.append(msgBox);

  const foot=el("div","chips");
  const saveBtn=el("button","active",s.saving?"正在保存...":"保存并立即生效");
  saveBtn.type="button";saveBtn.id="saveEpBtn";saveBtn.disabled=s.saving;
  const closeBtn=el("button","","取消关闭");closeBtn.type="button";closeBtn.id="closeEpBtn";
  closeBtn.onclick=()=>{epEditorState=null;renderEpEditor();};
  saveBtn.onclick=async()=>{
    s.saving=true;saveBtn.disabled=true;saveBtn.textContent="正在保存...";
    msgBox.style.display="none";
    try{
      const payload={
        mode:s.mode,id:s.id.trim()||null,displayName:s.displayName.trim(),
        enabled:Boolean(s.enabled),family:s.family,baseUrl:s.baseUrl.trim(),
        apiKey:s.apiKey.trim(),apiKeyEnv:s.apiKeyEnv.trim()||null,
        clearApiKey:Boolean(s.clearApiKey),model:s.model.trim(),
        allowedModels:s.allowedModels||[],costTier:s.costTier,
        maxConcurrency:s.maxConcurrency||2,rank:s.rank!=null?s.rank:60,
        supportsTools:Boolean(s.supportsTools),allowPrivateNetwork:Boolean(s.allowPrivateNetwork)
      };
      const r=await fetch("/api/endpoints",{method:"POST",headers:uiHeaders(true),body:JSON.stringify(payload)});
      const out=await r.json().catch(()=>({}));
      if(!r.ok||!out.ok)throw new Error(out.error||("HTTP "+r.status));
      epEditorState=null;renderEpEditor();
      await pollNow();
    }catch(e){
      s.saveMsg="保存失败："+e.message;s.saveOk=false;
      msgBox.className="errbox";msgBox.textContent=s.saveMsg;msgBox.style.display="block";
      s.saving=false;saveBtn.disabled=false;saveBtn.textContent="保存并立即生效";
    }
  };
  foot.append(saveBtn,closeBtn);
  card.append(foot);
  host.append(card);
}

async function loadOutput(jobId,append){
  const cur=loadedOutputs.get(jobId)||{text:"",nextOffset:0,hasMore:false};
  try{
    const r=await fetch("/api/jobs/"+encodeURIComponent(jobId)+"/output?offset="+(append?cur.nextOffset:0)+"&limit=65536");
    if(!r.ok)throw new Error("HTTP "+r.status);
    const d=await r.json();
    loadedOutputs.set(jobId,{text:(append?cur.text:"")+(d.chunk||""),nextOffset:d.nextOffset||0,hasMore:Boolean(d.hasMore),totalChars:d.totalChars||0});
  }catch(e){loadedOutputs.set(jobId,{text:"加载输出失败："+e.message,nextOffset:0,hasMore:false});}
  if(lastData)renderRecent(lastData);
  if(selectedSlotId)renderSlotLedger();
}

async function loadDiff(jobId){
  try{
    const r=await fetch("/api/jobs/"+encodeURIComponent(jobId)+"/diff");
    if(!r.ok)throw new Error("HTTP "+r.status);
    loadedDiffs.set(jobId,await r.json());
  }catch(e){loadedDiffs.set(jobId,{error:"加载改动失败："+e.message});}
  if(lastData)renderRecent(lastData);
}

function renderFilterTabs(){
  const host=$("filterTabs");host.replaceChildren();
  for(const [k,lbl] of FILTERS){
    const b=el("button",activeFilter===k?"active":"",lbl);
    b.onclick=()=>{activeFilter=k;renderFilterTabs();if(lastData)renderRecent(lastData);};
    host.append(b);
  }
}

function renderRecent(d){
  const host=$("recentHost");host.replaceChildren();
  const list=(d.recent||[]).filter(j=>activeFilter==="writer"?j.role==="writer":activeFilter==="readonly"?j.role!=="writer":activeFilter==="failed"?(j.status==="failed"||j.status==="cancelled"):true);
  if(!list.length){host.append(el("div","empty","暂无符合筛选条件的交付记录。"));return;}
  const tbl=el("div","tbl");
  for(const j of list){
    const row=el("div","trow"),hd=el("div","trow-hd"),dur=j.latencyMs??j.durationMs,metaCh=el("div","chips");
    metaCh.append(el("span","chip",j.slotDisplayName||j.slotId||"-"),makeTokChip(j.usage));
    hd.append(
      el("span","pill "+(j.status==="completed"?"ok":j.status==="failed"?"rd":"am"),stageZh(j.status)),
      el("span","pill "+(j.role==="writer"?"vi":"bl"),roleZh(j.role)),
      el("span","title",j.title||j.jobId),
      metaCh,
      el("span","meta",dur!=null?fmtSec(dur/1000):"-")
    );
    hd.onclick=()=>{if(expandedIds.has(j.jobId))expandedIds.delete(j.jobId);else expandedIds.add(j.jobId);renderRecent(d);};
    row.append(hd);

    if(expandedIds.has(j.jobId)){
      const dr=el("div","drawer"),act=el("div","chips"),outState=loadedOutputs.get(j.jobId);
      if(j.error)dr.append(el("div","errbox",j.error));
      if(j.summaryPreview)dr.append(el("pre","pre",j.summaryPreview));
      const outBtn=el("button","",outState?(outState.hasMore?"加载更多输出":"重新加载输出"):"加载完整输出");
      outBtn.onclick=()=>loadOutput(j.jobId,Boolean(outState&&outState.hasMore));
      act.append(outBtn);
      if(j.role==="writer"){const db=el("button","","查看代码改动 (git diff)");db.onclick=()=>loadDiff(j.jobId);act.append(db);}
      dr.append(act);
      if(outState)dr.append(el("pre","pre",outState.text||"(空输出)"));
      const wt=j.worktree||{},chFiles=(j.changedFiles||wt.changedFiles||[]).concat(j.untrackedFiles||wt.untrackedFiles||[]);
      if(j.role==="writer"&&chFiles.length){const fc=el("div","chips");chFiles.forEach(f=>fc.append(el("span","chip",f)));dr.append(fc);}
      const df=loadedDiffs.get(j.jobId);
      if(df){
        if(df.error)dr.append(el("div","errbox",df.error));
        else{
          if(df.stat)dr.append(el("pre","pre",df.stat));
          const pre=el("pre","pre");
          for(const ln of (df.diff||"(无代码改动)").split("\n")){
            pre.append(el("span","diff-line"+(ln.startsWith("+")&&!ln.startsWith("+++")?" diff-add":ln.startsWith("-")&&!ln.startsWith("---")?" diff-del":ln.startsWith("@@")?" diff-hunk":""),ln));
          }
          dr.append(pre);
        }
      }
      const det=el("details","");
      det.append(el("summary","","技术元数据"),el("pre","pre",JSON.stringify({jobId:j.jobId,worktreePath:j.worktreePath||wt.worktreePath,routingReason:j.routingReason,usage:j.usage,timings:j.timings,source:j.source},null,2)));
      dr.append(det);row.append(dr);
    }
    tbl.append(row);
  }
  host.append(tbl);
}

const M_PHASES={queued:"排队中",routing:"路由规划",checkpoint_saved:"等待确认",executing:"执行中",classify:"结果分类",short_backoff:"短暂重试",slot_cooldown:"槽位冷却",replan_with_seed:"重规划",escalate:"升级槽位",review_audit:"审查验收",same_slot_fix:"同槽修复",stage_committed:"暂存提交",merging:"合并落地",merged:"已合并",landed_on_branch:"已落分支",failed:"已失败",cancelled:"已取消"};
function mPhaseCls(p){
  if(p==="merged"||p==="landed_on_branch")return "ok";
  if(p==="failed")return "rd";
  if(p==="checkpoint_saved"||p==="cancelled"||p==="escalate"||p==="replan_with_seed")return "am";
  return "bl";
}
function upsertMissions(list){
  missionOrder=[];
  for(const m of (list||[])){
    if(!m||!m.missionId)continue;
    missionsMap.set(m.missionId,m);
    missionOrder.push(m.missionId);
  }
}
function renderMissions(){
  const host=$("missionHost");if(!host)return;
  host.replaceChildren();
  const list=missionOrder.map(id=>missionsMap.get(id)).filter(Boolean).slice(0,12);
  $("missionCount").textContent=list.length?("共 "+list.length+" 项"):"暂无任务";
  if(!list.length){host.append(el("div","empty","当前没有任务编排记录。"));return;}
  const grid=el("div","grid");
  for(const m of list){
    const c=el("div","card"),top=el("div","row"),left=el("div","chips");
    left.append(el("span","chip",m.missionId),el("span","pill "+mPhaseCls(m.phase),M_PHASES[m.phase]||m.phase||"执行中"));
    const pct=Math.max(0,Math.min(100,Number(m.progressPct||0)));
    top.append(left,el("span","meta",pct+"%"));c.append(top);
    const br=el("div","bar"),fill=el("i",m.phase==="failed"?"low":m.phase==="checkpoint_saved"?"warn":"");
    fill.style.width=pct+"%";br.append(fill);c.append(br);
    if(m.stageSummary)c.append(el("div","title",m.stageSummary));
    const ch=el("div","chips"),fc=Array.isArray(m.changedFiles)?m.changedFiles.length:0;
    ch.append(el("span","chip","变更 "+fc+" 个文件"));
    if(m.verificationLevel)ch.append(el("span","chip",m.verificationLevel));
    if(m.landingRef)ch.append(el("span","chip",m.landingRef));
    c.append(ch);
    if(m.needsAction&&m.needsAction.promptForUser){
      const opts=Array.isArray(m.needsAction.options)&&m.needsAction.options.length?(" ["+m.needsAction.options.join(" / ")+"]"):"";
      c.append(el("div","warnbox","需要处理 ("+(m.needsAction.actionType||"action")+")："+m.needsAction.promptForUser+opts));
    }
    grid.append(c);
  }
  host.append(grid);
}
async function fetchMissions(){
  try{
    const r=await fetch("/api/missions",{cache:"no-store"});
    if(!r.ok)return;
    const d=await r.json();
    if(d&&Array.isArray(d.missions)){upsertMissions(d.missions);renderMissions();}
  }catch(_){}
}
function setMissionSsePill(cls,txt){
  const p=$("missionSsePill");if(!p)return;
  p.className="pill "+cls;p.textContent=txt;
}
function connectMissionSse(){
  if(typeof EventSource==="undefined"){setMissionSsePill("am","轮询模式");fetchMissions();return;}
  if(missionEs){try{missionEs.close();}catch(_){}}
  try{
    const es=new EventSource("/api/missions/events");
    missionEs=es;
    es.onopen=()=>{missionSseOk=true;setMissionSsePill("ok","SSE 实时");};
    es.addEventListener("snapshot",ev=>{
      try{
        const d=JSON.parse(ev.data||"{}");
        upsertMissions(d.missions||[]);renderMissions();
      }catch(_){}
    });
    es.addEventListener("mission",ev=>{
      try{
        const e=JSON.parse(ev.data||"{}");
        if(!e.missionId)return;
        const cur=missionsMap.get(e.missionId)||{missionId:e.missionId,changedFiles:[]};
        cur.phase=e.phase||cur.phase;cur.progressPct=e.progressPct!=null?e.progressPct:cur.progressPct;
        cur.stageSummary=e.stageSummary||cur.stageSummary;
        missionsMap.set(e.missionId,cur);
        if(!missionOrder.includes(e.missionId))missionOrder.unshift(e.missionId);
        renderMissions();
        if(e.watchState==="needs_action"||e.watchState==="terminal")fetchMissions();
      }catch(_){}
    });
    es.onerror=()=>{missionSseOk=false;setMissionSsePill("am","轮询降级");fetchMissions();};
  }catch(_){missionSseOk=false;setMissionSsePill("am","轮询模式");fetchMissions();}
}

async function pollNow(){
  try{
    const r=await fetch("/api/jobs?limit=60&todayStartMs="+localTodayStartMs(),{cache:"no-store"});
    if(!r.ok)throw new Error("HTTP "+r.status);
    const d=await r.json();
    if(d.nowMs)clockSkewMs=d.nowMs-Date.now();
    lastData=d;setConn(true);renderTop(d);renderActive(d);renderSlots(d);renderRecent(d);
    if(!missionSseOk)fetchMissions();
  }catch(e){setConn(false,e.message);}
}
function schedulePoll(){if(pollTimer){clearInterval(pollTimer);pollTimer=null;}if(!paused)pollTimer=setInterval(pollNow,document.hidden?5000:1500);}
__AXON_POWER_JS__
__AXON_COMPUTE_JS__
$("pauseBtn").onclick=()=>{paused=!paused;$("pauseBtn").textContent=paused?"恢复刷新":"暂停自动刷新";schedulePoll();schedulePowerPoll();};
$("refreshBtn").onclick=()=>{pollNow();pollPowerStatus(true);};
$("themeBtn").onclick=toggleTheme;
$("addEpBtn").onclick=openCreateEndpoint;
document.addEventListener("visibilitychange",()=>{schedulePoll();schedulePowerPoll();if(!document.hidden&&!paused){pollNow();pollPowerStatus(false);}});
setInterval(()=>{const now=nowServerMs();document.querySelectorAll("[data-tick-base]").forEach(n=>updateTickEl(n,now));},1000);
applyTheme(getTheme());renderUsageWinTabs();renderFilterTabs();connectMissionSse();pollNow();pollPowerStatus(false);schedulePoll();schedulePowerPoll();
})();
</script>
</body>
</html>
"####;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_dashboard_with_escaped_token_and_expected_sections() {
        let html = render_dashboard_html(41820, "tok</script>\"'\n\u{2028}");
        assert!(html.contains("127.0.0.1:41820"));
        assert!(html.contains("AXON 算力池看板"));
        assert!(html.contains("正在执行与排队中的子代理"));
        assert!(html.contains("算力池槽位状态"));
        assert!(html.contains("最近交付记录"));
        assert!(html.contains(r#"token:"tok\u003c/script\u003e\"'\u000a\u2028""#));
        assert!(!html.contains(r#"token:"tok</script>"#));
    }

    #[test]
    fn contains_no_external_urls_or_unsafe_cdns() {
        let html = render_dashboard_html(41820, "safe-token");
        assert!(!html.contains("http://"));
        assert!(!html.contains("https://"));
        assert!(!html.contains("//cdn"));
    }

    #[test]
    fn renders_relay_endpoint_management_and_model_fetch_controls() {
        let html = render_dashboard_html(4771, "tok");
        assert!(html.contains("+ 添加中转站 API"));
        assert!(html.contains("id=\"epEditorHost\""));
        assert!(html.contains("手动获取模型"));
        assert!(html.contains("/api/endpoints/models"));
        assert!(html.contains("/api/endpoints"));
        assert!(html.contains("编辑 / 获取模型"));
        assert!(html.contains("保存并立即生效"));
    }

    #[test]
    fn renders_cli_per_window_quota_bars_and_reset_hints() {
        let html = render_dashboard_html(41820, "tok");
        assert!(html.contains("5h 额度"));
        assert!(html.contains("周额度"));
        assert!(html.contains("resetAt"));
    }

    #[test]
    fn renders_slot_usage_windows_and_ledger_drawer_controls() {
        let html = render_dashboard_html(41820, "tok");
        assert!(html.contains("id=\"slotLedgerHost\""));
        assert!(html.contains("id=\"usageWinTabs\""));
        assert!(html.contains("/api/slots/"));
        assert!(html.contains("查看账本"));
        assert!(html.contains("订阅制无明细"));
        assert!(html.contains("todayStartMs"));
    }

    #[test]
    fn renders_local_gpu_power_controls_without_external_urls() {
        let html = render_dashboard_html(4771, "tok");
        assert!(html.contains("/api/endpoints/power-status"));
        assert!(html.contains("/power"));
        assert!(html.contains("开机"));
        assert!(html.contains("关机"));
        assert!(html.contains("重启"));
        assert!(html.contains("powerControllable"));
        assert!(!html.contains("http://"));
        assert!(!html.contains("https://"));
        assert!(!html.contains("innerHTML"));
    }
}
