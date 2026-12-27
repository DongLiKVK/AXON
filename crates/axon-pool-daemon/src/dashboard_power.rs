//! CSS and client-side DOM logic for local LAN GPU power controls in the dashboard.
//!
//! Kept in a dedicated module so `dashboard.rs` stays well below its file-size ceiling.
//! Strictly offline-only: zero external URLs, zero `innerHTML`, all calls go through
//! the local loopback daemon (`/api/endpoints/power-status` and `/api/endpoints/:id/power`).

pub(crate) const POWER_CSS: &str = r####"
.power-bar{display:flex;flex-direction:column;gap:6px;padding:7px 8px;border-radius:8px;background:var(--bg);border:1px solid var(--bdr);font-size:11px}
.power-top{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:6px}
.power-stat{display:inline-flex;align-items:center;gap:5px;font-weight:600;color:var(--mut)}
.power-stat.on{color:var(--em)}
.power-stat.part,.power-stat.busy{color:var(--am)}
.power-stat.off,.power-stat.err{color:var(--rd)}
.power-nodes{display:flex;flex-wrap:wrap;gap:4px;align-items:center}
.pnode{padding:1px 5px;border-radius:4px;font:10px/1.3 var(--mono);background:var(--elev);border:1px solid var(--bdr);color:var(--mut)}
.pnode.on{color:var(--em);border-color:var(--em);background:var(--em-bg)}
.pnode.busy{color:var(--am);border-color:var(--am);background:var(--am-bg)}
.power-btns{display:flex;flex-wrap:wrap;gap:5px;align-items:center}
.power-btns button{padding:3px 8px;font-size:11px;border-radius:6px}
.power-btns button.pwr-on{color:var(--em);border-color:var(--em);background:var(--em-bg)}
.power-btns button.pwr-off{color:var(--rd);border-color:var(--rd);background:var(--rd-bg)}
.power-btns button.pwr-reboot{color:var(--am);border-color:var(--am);background:var(--am-bg)}
.power-msg{font-size:11px;line-height:1.35;color:var(--mut);word-break:break-word;display:flex;flex-wrap:wrap;align-items:center;gap:6px}
.power-msg.ok{color:var(--em)}
.power-msg.err{color:var(--rd)}
.power-msg.warn{color:var(--am)}
"####;

pub(crate) const POWER_JS: &str = r####"
let powerStatusMap={},powerTimer=null;
const powerArmed=new Map(),powerBusyIds=new Set(),powerFeedback=new Map();

function clearPowerArm(epId){
  const cur=powerArmed.get(epId);
  if(cur&&cur.timer)clearTimeout(cur.timer);
  powerArmed.delete(epId);
}

function setPowerFeedback(epId,kind,text,forceAction){
  powerFeedback.set(epId,{kind:kind,text:text,forceAction:forceAction||null,at:Date.now()});
  if(lastData)renderSlots(lastData);
}

function describePowerState(ps){
  if(!ps)return {cls:"",label:"探测电源状态…"};
  const pref=Array.isArray(ps.preferredNodes)?ps.preferredNodes:[];
  const on=Array.isArray(ps.onlineNodes)?ps.onlineNodes:[];
  const cnt=pref.length?(" "+on.length+"/"+pref.length):"";
  if(ps.state==="online")return {cls:"on",label:"已开机"+cnt};
  if(ps.state==="partial")return {cls:"part",label:"部分在线"+cnt};
  if(ps.state==="offline")return {cls:"off",label:"已关机"+cnt};
  if(ps.state==="waking")return {cls:"busy",label:"开机中…"+cnt};
  if(ps.state==="powering_off")return {cls:"busy",label:"关机中…"+cnt};
  if(ps.state==="rebooting")return {cls:"busy",label:"重启中…"+cnt};
  if(ps.state==="unreachable")return {cls:"err",label:"网关离线"};
  return {cls:"",label:"状态未知"};
}

function formatNodeTooltip(n){
  const parts=[n.node||"-",n.online?"在线":"离线"];
  if(n.gpu)parts.push(n.gpu);
  if(n.inFlight>0)parts.push("执行中 "+n.inFlight);
  if(n.pendingAction==="wake")parts.push("开机中");
  else if(n.pendingAction==="poweroff")parts.push("关机中");
  else if(n.pendingAction==="reboot")parts.push("重启中");
  return parts.join(" · ");
}

function appendPowerBar(card,e){
  const epId=e.id,ps=powerStatusMap[epId]||null,info=describePowerState(ps);
  const bar=el("div","power-bar"),top=el("div","power-top");
  const stat=el("span","power-stat "+info.cls);
  const dotCls="dot"+((ps&&(ps.state==="waking"||ps.state==="powering_off"||ps.state==="rebooting"))?" pulse":"");
  stat.append(el("span",dotCls),el("span","",info.label));
  if(ps&&ps.error)stat.title=ps.error;
  top.append(stat);

  const details=ps&&Array.isArray(ps.nodeDetails)?ps.nodeDetails:[];
  if(details.length){
    const nw=el("div","power-nodes");
    for(const n of details){
      const nCls="pnode"+(n.pendingAction?" busy":n.online?" on":"");
      const tag=el("span",nCls,n.node);
      tag.title=formatNodeTooltip(n);
      nw.append(tag);
    }
    top.append(nw);
  }
  bar.append(top);

  const btns=el("div","power-btns");
  const inFlightReq=powerBusyIds.has(epId);
  const opBusy=Boolean(ps&&ps.pendingAction);
  const prefLen=ps&&Array.isArray(ps.preferredNodes)?ps.preferredNodes.length:0;
  const onLen=ps&&Array.isArray(ps.onlineNodes)?ps.onlineNodes.length:0;
  const allOn=Boolean(ps&&ps.reachable&&prefLen>0&&onLen>=prefLen&&!opBusy);
  const allOff=Boolean(ps&&ps.reachable&&prefLen>0&&onLen===0&&!opBusy);
  const armed=powerArmed.get(epId);

  const wakeBtn=el("button","pwr-on",ps&&ps.state==="waking"?"开机中…":"开机");
  wakeBtn.type="button";
  wakeBtn.disabled=inFlightReq||opBusy||allOn;
  wakeBtn.onclick=()=>triggerPowerAction(epId,"wake",false);
  btns.append(wakeBtn);

  if(armed&&armed.action==="poweroff"){
    const okOff=el("button","danger","确认关机?");okOff.type="button";okOff.disabled=inFlightReq;
    okOff.onclick=()=>{clearPowerArm(epId);triggerPowerAction(epId,"poweroff",false);};
    const cancelOff=el("button","","取消");cancelOff.type="button";
    cancelOff.onclick=()=>{clearPowerArm(epId);if(lastData)renderSlots(lastData);};
    btns.append(okOff,cancelOff);
  }else{
    const offBtn=el("button","",ps&&ps.state==="powering_off"?"关机中…":"关机");
    offBtn.type="button";
    offBtn.disabled=inFlightReq||opBusy||allOff;
    offBtn.onclick=()=>{
      clearPowerArm(epId);
      const timer=setTimeout(()=>{clearPowerArm(epId);if(lastData)renderSlots(lastData);},4000);
      powerArmed.set(epId,{action:"poweroff",timer:timer});
      if(lastData)renderSlots(lastData);
    };
    btns.append(offBtn);
  }

  if(armed&&armed.action==="reboot"){
    const okRb=el("button","pwr-reboot","确认重启?");okRb.type="button";okRb.disabled=inFlightReq;
    okRb.onclick=()=>{clearPowerArm(epId);triggerPowerAction(epId,"reboot",false);};
    const cancelRb=el("button","","取消");cancelRb.type="button";
    cancelRb.onclick=()=>{clearPowerArm(epId);if(lastData)renderSlots(lastData);};
    btns.append(okRb,cancelRb);
  }else{
    const rbBtn=el("button","",ps&&ps.state==="rebooting"?"重启中…":"重启");
    rbBtn.type="button";
    rbBtn.disabled=inFlightReq||opBusy||allOff;
    rbBtn.onclick=()=>{
      clearPowerArm(epId);
      const timer=setTimeout(()=>{clearPowerArm(epId);if(lastData)renderSlots(lastData);},4000);
      powerArmed.set(epId,{action:"reboot",timer:timer});
      if(lastData)renderSlots(lastData);
    };
    btns.append(rbBtn);
  }
  bar.append(btns);

  const fb=powerFeedback.get(epId);
  if(fb){
    const msgEl=el("div","power-msg "+(fb.kind||""),fb.text||"");
    if(fb.forceAction){
      const fLabel=fb.forceAction==="reboot"?"强制重启":"强制关机";
      const fBtn=el("button","danger",fLabel);fBtn.type="button";fBtn.disabled=inFlightReq;
      fBtn.onclick=()=>triggerPowerAction(epId,fb.forceAction,true);
      msgEl.append(fBtn);
    }
    bar.append(msgEl);
  }
  card.append(bar);
}

async function pollPowerStatus(fresh){
  try{
    const qs=fresh?"?fresh=1":"";
    const r=await fetch("/api/endpoints/power-status"+qs,{cache:"no-store"});
    if(!r.ok)return;
    const d=await r.json().catch(()=>({}));
    if(d&&d.ok&&d.endpoints){
      powerStatusMap=d.endpoints;
      if(lastData)renderSlots(lastData);
    }
  }catch(_){}
}

function scheduleFollowUpPowerPolls(){
  setTimeout(()=>pollPowerStatus(true),2000);
  setTimeout(()=>pollPowerStatus(true),5000);
}

async function triggerPowerAction(epId,action,force){
  clearPowerArm(epId);
  powerBusyIds.add(epId);
  const label=action==="wake"?"开机":action==="poweroff"?"关机":"重启";
  setPowerFeedback(epId,"warn",(force?"正在强制":"正在发送")+label+"指令…",null);
  try{
    const r=await fetch("/api/endpoints/"+encodeURIComponent(epId)+"/power",{
      method:"POST",
      headers:uiHeaders(true),
      body:JSON.stringify({action:action,force:Boolean(force)})
    });
    const out=await r.json().catch(()=>({}));
    if(r.status===409){
      setPowerFeedback(epId,"warn",out.error||"目标节点正有推理请求在执行。",action);
      return;
    }
    if(!r.ok||!out.ok){
      setPowerFeedback(epId,"err",label+"失败："+(out.error||("HTTP "+r.status)),null);
      return;
    }
    const gwStatus=out.gateway&&out.gateway.status;
    let msg=label+"指令已提交";
    if(gwStatus==="already_online")msg="目标节点已全部在线";
    else if(gwStatus==="wake_already_in_progress")msg="目标节点正在开机中";
    else if(gwStatus==="poweroff_started")msg="已发送关机指令";
    else if(gwStatus==="reboot_started")msg="已发送重启指令";
    else if(gwStatus==="wake_started")msg="已发送开机指令 (WOL)";
    setPowerFeedback(epId,"ok",msg,null);
  }catch(err){
    setPowerFeedback(epId,"err",label+"请求异常："+err.message,null);
  }finally{
    powerBusyIds.delete(epId);
    pollPowerStatus(true);
    scheduleFollowUpPowerPolls();
    if(lastData)renderSlots(lastData);
  }
}

function schedulePowerPoll(){
  if(powerTimer){clearInterval(powerTimer);powerTimer=null;}
  if(!paused)powerTimer=setInterval(()=>{if(!document.hidden&&!paused)pollPowerStatus(false);},3000);
}
"####;
