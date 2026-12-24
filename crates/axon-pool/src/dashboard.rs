//! Self-contained, offline-only HTML dashboard for the local Axon pool daemon.
//!
//! Serves a single-document dark/light Chinese observability UI compatible with a
//! strict CSP (`default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline';
//! connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none';
//! frame-ancestors 'none'`).

use std::fmt::Write as _;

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
details{font-size:12px;color:var(--mut)}
details summary{cursor:pointer;color:var(--txt);margin-bottom:6px}
footer{margin-top:26px;padding-top:14px;border-top:1px solid var(--bdr);text-align:center;font-size:12px;color:var(--mut)}
@media (max-width:720px){.trow-hd{grid-template-columns:1fr auto}}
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
      <span id="hgPill" class="pill" style="display:none"></span>
    </div>
    <div class="ctrl-row">
      <button id="pauseBtn" type="button">暂停自动刷新</button>
      <button id="refreshBtn" type="button">立即刷新</button>
      <button id="themeBtn" type="button">浅色</button>
    </div>
  </header>
  <div id="errBanner" class="banner"></div>
  <section><div class="sec-hd"><h2>正在执行与排队中的子代理</h2><span id="activeCount" class="meta"></span></div><div id="activeHost"></div></section>
  <section><div class="sec-hd"><h2>算力池槽位状态</h2><span id="slotMeta" class="meta"></span></div><div id="slotHost"></div></section>
  <section><div class="sec-hd"><h2>最近交付记录</h2><div id="filterTabs" class="chips"></div></div><div id="recentHost"></div></section>
  <footer>AXON / 本地仅回环展示 · 自动刷新 1.5s · 不包含完整提示词或凭据</footer>
</div>
<script>
(function(){
"use strict";
const CFG={port:__AXON_PORT__,token:"__AXON_UI_TOKEN__"};
const STAGES={queued:"排队中",creating_worktree:"创建隔离工作树",probing_slots:"探测可用槽位",models:"读取模型列表",usage:"检查账号额度",running_model:"模型执行中",running:"模型执行中",thinking:"思考中",tool:"调用工具",text:"生成输出",verifying:"运行验证命令",quota_after:"收尾额度采样",inspecting_changes:"核查工作树改动",cancelling:"终止中",completed:"已完成",failed:"失败",cancelled:"已取消"};
const FILTERS=[["all","全部"],["writer","写入"],["readonly","只读"],["failed","失败/取消"]];
const expandedIds=new Set(),loadedOutputs=new Map(),loadedDiffs=new Map(),cancelArmed=new Map();
let showAllEndpoints=false,activeFilter="all",paused=false,pollTimer=null,lastData=null,clockSkewMs=0;

const $=id=>document.getElementById(id);
const el=(tag,cls,txt)=>{const n=document.createElement(tag);if(cls)n.className=cls;if(txt!==undefined&&txt!==null)n.textContent=String(txt);return n;};
const fmtSec=s=>{const v=Math.max(0,Math.floor(s||0));if(v<60)return v+"s";const m=Math.floor(v/60),r=v%60;return m<60?(m+"m "+r+"s"):(Math.floor(m/60)+"h "+(m%60)+"m");};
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
}

function activityPill(j,now){
  const st=j.activityState||j.activity||(j.status==="cancelling"?"cancelling":j.status==="queued"?"queued":"working");
  const age=Math.max(0,Math.floor((now-(j.lastActivityAtMs||j.lastHeartbeatAtMs||j.lastEventAtMs||j.startedAtMs||j.createdAtMs||now))/1000));
  const p=el("span","pill");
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

function renderSlots(d){
  const host=$("slotHost");host.replaceChildren();
  const sl=d.slots||{},clis=(sl.cliAccounts||[]).filter(a=>a.enabled!==false),eps=sl.endpoints||[];
  const priEps=eps.filter(e=>e.enabled&&(e.eligibleUnderPolicy||e.inFlight>0)),hidEps=eps.filter(e=>!e.enabled||(!e.eligibleUnderPolicy&&!e.inFlight));
  $("slotMeta").textContent="并发 "+(sl.globalInFlight||0)+"/"+(sl.maxGlobalConcurrency||"-");
  const grid=el("div","slot-grid");
  for(const a of clis){
    const c=el("div","card"),r1=el("div","row"),ch=el("div","chips");
    r1.append(el("strong","",a.displayName||a.account),el("span","pill "+(a.inFlight>0?"bl":"ok"),(a.inFlight||0)+"/"+(a.maxConcurrency||1)));
    if(a.model)ch.append(el("span","chip",a.model));
    ch.append(el("span","chip",a.writerCapable?"写入/只读":"只读"));
    const p50=a.profile&&(a.profile.p50LatencyMs??a.profile.latencyP50Ms);
    if(p50!=null)ch.append(el("span","chip","P50 "+Math.round(p50)+"ms"));
    c.append(r1,ch);
    if(a.minRemaining!=null){
      const rawRem=Number(a.minRemaining);const pct=Math.max(0,Math.min(100,Math.round(rawRem<=1?rawRem*100:rawRem))),br=el("div","bar"),fill=el("i",pct<15?"low":pct<35?"warn":"");
      fill.style.width=pct+"%";br.append(fill);
      c.append(br,el("div","meta","剩余额度 "+pct+"%"+(a.budgetState?" · "+a.budgetState:"")));
    }else if(a.budgetState)c.append(el("div","meta","额度状态："+a.budgetState));
    grid.append(c);
  }
  for(const e of (showAllEndpoints?priEps.concat(hidEps):priEps)){
    const c=el("div","card"),r1=el("div","row"),ch=el("div","chips");
    const stCls=!e.enabled||!e.eligibleUnderPolicy?"":(e.inFlight>0?"bl":"ok");
    r1.append(el("strong","",e.displayName||e.id),el("span","pill "+stCls,(e.inFlight||0)+"/"+(e.maxConcurrency||1)));
    if(e.model)ch.append(el("span","chip",e.model));
    if(e.costTier)ch.append(el("span","chip",e.costTier));
    const p50=e.profile&&(e.profile.p50LatencyMs??e.profile.latencyP50Ms);
    if(p50!=null)ch.append(el("span","chip","P50 "+Math.round(p50)+"ms"));
    c.append(r1,ch);
    if(e.skipReason)c.append(el("div","meta","受限："+e.skipReason));
    grid.append(c);
  }
  if(!grid.childNodes.length)host.append(el("div","empty","暂无已启用的算力槽位。"));else host.append(grid);
  if(hidEps.length){
    const w=el("div","");w.style.marginTop="10px";
    const btn=el("button","",showAllEndpoints?("收起未启用/受限端点 ("+hidEps.length+")"):("显示未启用/受限端点 ("+hidEps.length+")"));
    btn.onclick=()=>{showAllEndpoints=!showAllEndpoints;if(lastData)renderSlots(lastData);};
    w.append(btn);host.append(w);
  }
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
    const row=el("div","trow"),hd=el("div","trow-hd"),dur=j.latencyMs??j.durationMs;
    hd.append(
      el("span","pill "+(j.status==="completed"?"ok":j.status==="failed"?"rd":"am"),stageZh(j.status)),
      el("span","pill "+(j.role==="writer"?"vi":"bl"),roleZh(j.role)),
      el("span","title",j.title||j.jobId),
      el("span","chip",j.slotDisplayName||j.slotId||"-"),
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

async function pollNow(){
  try{
    const r=await fetch("/api/jobs?limit=60",{cache:"no-store"});
    if(!r.ok)throw new Error("HTTP "+r.status);
    const d=await r.json();
    if(d.nowMs)clockSkewMs=d.nowMs-Date.now();
    lastData=d;setConn(true);renderTop(d);renderActive(d);renderSlots(d);renderRecent(d);
  }catch(e){setConn(false,e.message);}
}
function schedulePoll(){if(pollTimer){clearInterval(pollTimer);pollTimer=null;}if(!paused)pollTimer=setInterval(pollNow,document.hidden?5000:1500);}

$("pauseBtn").onclick=()=>{paused=!paused;$("pauseBtn").textContent=paused?"恢复刷新":"暂停自动刷新";schedulePoll();};
$("refreshBtn").onclick=pollNow;
$("themeBtn").onclick=toggleTheme;
document.addEventListener("visibilitychange",()=>{schedulePoll();if(!document.hidden&&!paused)pollNow();});
setInterval(()=>{const now=nowServerMs();document.querySelectorAll("[data-tick-base]").forEach(n=>updateTickEl(n,now));},1000);
applyTheme(getTheme());renderFilterTabs();pollNow();schedulePoll();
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
}
