//! Client-side DOM logic for the Chinese AECP compute resource management center.
//!
//! Strictly offline-only: zero external URLs, zero raw HTML injection sinks, and
//! every mutating request attaches `X-Axon-Ui-Token` via `uiHeaders(true)` behind
//! a timed two-step confirmation (`cpArmed`).

pub(crate) const COMPUTE_JS: &str = r####"
const CP_RES_STATES={
  offline:{lbl:"离线",cls:"rd"},unknown:{lbl:"未知",cls:"am"},discovered:{lbl:"已发现",cls:"bl"},
  initializing:{lbl:"初始化中",cls:"bl"},idle:{lbl:"空闲",cls:"ok"},reserved:{lbl:"已预约",cls:"vi"},
  loading:{lbl:"加载中",cls:"bl"},running:{lbl:"运行中",cls:"ok"},draining:{lbl:"排空中",cls:"am"},
  preempting:{lbl:"抢占中",cls:"am"},cooling:{lbl:"冷却中",cls:"bl"},maintenance:{lbl:"维护中",cls:"am"},
  error:{lbl:"异常",cls:"rd"},quarantined:{lbl:"已隔离",cls:"rd"},disabled:{lbl:"已禁用",cls:""}
};
const CP_JOB_STATES=[
  ["all","全部状态"],["queued","等待中"],["reserving","预约中"],["loading","加载中"],
  ["running","执行中"],["paused","暂停中"],["awaiting_recovery","等待恢复"],
  ["completed","已完成"],["failed","失败"],["cancelled","取消"],["unknown_outcome","结果待确认"]
];
const CP_WAIT_REASONS={
  insufficient_vram:"显存不足",no_compatible_gpu:"无兼容GPU",model_not_loaded:"模型未加载",
  node_unavailable:"节点不可用",resource_reserved:"资源已预约",lower_priority:"优先级较低",
  permission_denied:"权限不足",insufficient_storage:"存储不足"
};
const CP_MODES=[
  ["auto_balanced","自动均衡"],["dev_first","开发优先"],["training_first","训练优先"],
  ["knowledge_build","知识库建设"],["energy_saving","节能"],["manual_reservation","手动预约"]
];
const CP_HIST_WINS=[["1h","1小时"],["24h","24小时"],["7d","7天"],["30d","30天"]];
const CP_PROJECTS=[["all","全部项目"],["synoe","Synoe"],["sms","SMS"],["scm","SCM"],["axon_internal","Axon"]];
const CP_TYPES=[["all","全部类型"],["inference","推理"],["training","训练"],["sms","SMS 记忆"],["engineering","工程计算"],["background","后台计算"]];
const CP_PRIOS=[["all","全部优先级"],["P0","P0"],["P1","P1"],["P2","P2"],["P3","P3"],["P4","P4"],["P5","P5"]];
const CP_POWER_ACTS={wake_node:"建议唤醒",drain_for_sleep:"建议排空休眠",idle_power_off:"建议空闲关机",keep_warm:"建议保持热备"};
const CP_MODEL_STATES={
  unloaded:{lbl:"未加载",cls:""},loading:{lbl:"加载中",cls:"bl"},ready:{lbl:"就绪",cls:"ok"},
  busy:{lbl:"忙碌",cls:"vi"},draining:{lbl:"排空中",cls:"am"},unloading:{lbl:"卸载中",cls:"am"},error:{lbl:"异常",cls:"rd"}
};

const cpState={
  view:"pool",histWindow:"24h",filterProject:"all",filterType:"all",filterPriority:"all",filterState:"all",
  overview:null,nodes:[],gpus:[],queue:[],models:[],history:null,advisories:[],policy:null,
  unavailable:false,lastFetchedMs:0,adminMsg:null,busyKey:null
};
const cpArmed=new Map();
let cpPollTimer=null,cpFetching=false;

function cpNorm(v){return v==null?"":String(v).trim().toLowerCase().replace(/[\s-]+/g,"_");}
function cpPick(obj){
  if(!obj)return undefined;
  for(let i=1;i<arguments.length;i++){const k=arguments[i];if(obj[k]!==undefined&&obj[k]!==null)return obj[k];}
  return undefined;
}
function cpArr(payload,keys){
  if(Array.isArray(payload))return payload;
  if(!payload||typeof payload!=="object")return [];
  for(const k of keys){
    if(Array.isArray(payload[k]))return payload[k];
    if(payload.data&&Array.isArray(payload.data[k]))return payload.data[k];
  }
  return Array.isArray(payload.data)?payload.data:[];
}
function cpFmtMib(v){const n=Number(v);if(v==null||!Number.isFinite(n))return "不可用";return n>=1024?(n/1024).toFixed(1)+" GiB":Math.round(n)+" MiB";}
function cpFmtPct(v){const n=Number(v);if(v==null||!Number.isFinite(n))return "不可用";return Math.max(0,Math.min(100,Math.round(n)))+"%";}
function cpFmtOptNum(v,u){const n=Number(v);if(v==null||!Number.isFinite(n))return "不可用";return (Math.round(n*10)/10)+u;}
function cpFmtEnergy(v){const n=Number(v);if(v==null||!Number.isFinite(n))return "暂不可用";return n.toFixed(2)+" kWh";}
function cpFmtCaller(v){
  const k=cpNorm(v);
  if(k==="synoe")return "Synoe";if(k==="sms")return "SMS";if(k==="scm")return "SCM";
  if(k==="axon_internal"||k==="axon")return "Axon";
  return v?String(v):"不可用";
}
function cpFmtPrio(v){
  if(v==null||v==="")return null;
  const s=String(v).toUpperCase();
  if(/^P[0-5]$/.test(s))return s;
  const n=Number(v);
  return (Number.isFinite(n)&&n>=0&&n<=5)?"P"+Math.floor(n):s;
}
function cpPrioCls(p){return p?"cp-prio "+p.toLowerCase():"cp-prio";}
function cpResBadge(st){const info=CP_RES_STATES[cpNorm(st)]||{lbl:st?String(st):"未知",cls:""};return el("span","pill "+info.cls,info.lbl);}
function cpJobLabel(st){const f=CP_JOB_STATES.find(([k])=>k===cpNorm(st));return f?f[1]:(st?String(st):"未知");}
function cpJobCls(st){
  const k=cpNorm(st);
  if(k==="completed"||k==="running")return "ok";
  if(k==="failed"||k==="unknown_outcome")return "rd";
  if(k==="paused"||k==="awaiting_recovery"||k==="reserving")return "am";
  return k==="loading"?"bl":"";
}
function cpWaitText(raw){return raw?(CP_WAIT_REASONS[cpNorm(raw)]||String(raw)):"-";}
function cpModeLabel(raw){const f=CP_MODES.find(([m])=>m===cpNorm(raw));return f?f[1]:(raw?String(raw):"暂不可用");}
function cpTypeBucket(raw){
  const k=cpNorm(raw);if(!k)return "other";
  if(/(llm|code_gen|code_review|tool_call|routing|multi_agent|inference)/.test(k))return "inference";
  if(/(sft|qlora|lora|distill|prun|quant|eval|train)/.test(k))return "training";
  if(/(embed|rerank|doc|knowledge|memory|dedup|sms)/.test(k))return "sms";
  if(/(compil|unit_test|integration_test|static|data_proc|kernel|bench|engineer)/.test(k))return "engineering";
  return "background";
}
function cpSetNotice(id,kind,text){
  const n=$(id);if(!n)return;
  if(!text){n.className="cp-notice cp-hidden";n.textContent="";return;}
  n.className="cp-notice "+(kind||"info");n.textContent=text;
}
function cpClearArm(key){const c=cpArmed.get(key);if(c&&c.timer)clearTimeout(c.timer);cpArmed.delete(key);}
function cpArmButton(key,label,confirmLabel,dangerCls,disabled,onConfirm){
  if(cpArmed.has(key)){
    const w=el("span","cp-confirm-row");
    const ok=el("button",dangerCls?"danger":"active",confirmLabel);ok.type="button";ok.disabled=Boolean(disabled);
    ok.onclick=()=>{cpClearArm(key);onConfirm();};
    const cc=el("button","","取消");cc.type="button";cc.onclick=()=>{cpClearArm(key);renderComputeAdmin();};
    w.append(ok,cc);return w;
  }
  const b=el("button",dangerCls?"danger":"",label);b.type="button";b.disabled=Boolean(disabled);
  b.onclick=()=>{cpClearArm(key);cpArmed.set(key,{timer:setTimeout(()=>{cpClearArm(key);renderComputeAdmin();},4500)});renderComputeAdmin();};
  return b;
}
function cpKv(k,v,isNa){const b=el("div","cp-kv");b.append(el("span","cp-kv-k",k),el("span","cp-kv-v"+(isNa?" na":""),v));return b;}
function cpAddKpi(host,lbl,val,sub,cls){
  const k=el("div","cp-kpi"+(cls?" "+cls:""));
  k.append(el("div","cp-kpi-lbl",lbl),el("div","cp-kpi-val",val));
  if(sub)k.append(el("div","cp-kpi-sub",sub));
  host.append(k);
}
function cpDetectSimulated(){
  const o=cpState.overview||{},h=cpState.history||{};
  return Boolean(o.simulated||o.is_mock||o.data_source==="mock"||o.dataSource==="mock"||h.simulated||h.is_mock||h.data_source==="mock");
}

function renderComputeStatus(){
  const sp=$("cpStatusPill"),src=$("cpSourcePill");if(!sp)return;
  if(cpState.unavailable){sp.className="pill am";sp.textContent="算力中心 · 暂未启用";}
  else if(cpState.lastFetchedMs){sp.className="pill ok";sp.textContent="算力中心 · 已同步";}
  else{sp.className="pill";sp.textContent="算力中心 · 待加载";}
  if(!src)return;
  if(cpDetectSimulated()){src.className="pill am";src.textContent="模拟数据";}
  else if(cpState.lastFetchedMs&&!cpState.unavailable){src.className="pill bl";src.textContent="实时采集";}
  else{src.className="pill cp-hidden";src.textContent="";}
}

function renderComputeOverview(){
  const host=$("cpOverviewHost");if(!host)return;host.replaceChildren();
  const o=cpState.overview,upd=$("cpOverviewUpdated");
  if(upd)upd.textContent=cpState.lastFetchedMs?("更新于 "+fmtTs(cpState.lastFetchedMs)):"";
  if(!o){
    cpAddKpi(host,"在线节点","暂不可用","等待 /v1/compute/overview","na");
    cpAddKpi(host,"GPU 总数","暂不可用","","na");
    cpAddKpi(host,"总显存","暂不可用","分布式物理显存，非单卡连续","na");
    cpAddKpi(host,"今日耗电量","暂不可用","无传感器数据时不伪造 0","na");
    return;
  }
  const totalNodes=cpPick(o,"total_nodes","totalNodes"),onlineNodes=cpPick(o,"online_nodes","onlineNodes");
  const totalGpus=cpPick(o,"total_gpus","totalGpus"),schedGpus=cpPick(o,"schedulable_gpus","schedulableGpus");
  const idleGpus=cpPick(o,"idle_gpus","idleGpus"),trainGpus=cpPick(o,"training_gpus","trainingGpus");
  const inferGpus=cpPick(o,"inference_gpus","inferenceGpus"),smsGpus=cpPick(o,"sms_gpus","smsGpus");
  const totVram=cpPick(o,"total_vram_mib","totalVramMib"),usedVram=cpPick(o,"used_vram_mib","usedVramMib");
  const totPwr=cpPick(o,"total_power_watts","totalPowerWatts"),energy=cpPick(o,"today_energy_kwh","todayEnergyKwh");
  const activeJobs=cpPick(o,"running_jobs","runningJobs","active_jobs","activeJobs");
  const queuedJobs=cpPick(o,"queued_jobs","queuedJobs");
  const reservedCnt=cpPick(o,"reserved_jobs","reservedJobs","reserved_gpus","reservedGpus","reserved_count","reservedCount");
  const errNodes=cpPick(o,"error_nodes","errorNodes","unhealthy_nodes","unhealthyNodes","abnormal_nodes","abnormalNodes");

  cpAddKpi(host,"在线节点",onlineNodes!=null?String(onlineNodes):"暂不可用",totalNodes!=null?("总节点 "+totalNodes):"","ok");
  cpAddKpi(host,"GPU 总数",totalGpus!=null?String(totalGpus):"暂不可用",schedGpus!=null?("可调度 "+schedGpus):"","bl");
  cpAddKpi(host,"GPU 状态分布",(idleGpus!=null?("空闲 "+idleGpus):"空闲 -")+" / "+(trainGpus!=null?("训练 "+trainGpus):"训练 -"),"推理 "+(inferGpus!=null?inferGpus:"-")+" · SMS "+(smsGpus!=null?smsGpus:"-"),"");
  cpAddKpi(host,"总显存",totVram!=null?cpFmtMib(totVram):"暂不可用","分布式物理显存，非单卡连续",totVram!=null?"bl":"na");
  cpAddKpi(host,"已用显存",usedVram!=null?cpFmtMib(usedVram):"暂不可用",(totVram>0&&usedVram!=null)?("占用率 "+Math.round(usedVram*100/totVram)+"%"):"","");
  cpAddKpi(host,"总功耗",totPwr!=null?(Math.round(Number(totPwr))+" W"):"暂不可用",totPwr==null?"缺少功耗采集":"",totPwr!=null?"":"na");
  cpAddKpi(host,"今日耗电量",energy!=null?cpFmtEnergy(energy):"暂不可用",energy==null?"无数据时不伪造 0":"",energy!=null?"ok":"na");
  cpAddKpi(host,"当前任务",activeJobs!=null?String(activeJobs):"暂不可用","","bl");
  cpAddKpi(host,"排队任务",queuedJobs!=null?String(queuedJobs):"暂不可用","",queuedJobs>0?"warn":"");
  cpAddKpi(host,"预约资源 / 任务",reservedCnt!=null?String(reservedCnt):"暂不可用","","");
  cpAddKpi(host,"异常节点",errNodes!=null?String(errNodes):"暂不可用",errNodes>0?"请核查隔离与故障原因":"",errNodes>0?"err":"ok");
}

function renderComputeNodesAndGpus(){
  const host=$("cpNodesHost"),mHost=$("cpModelsHost"),sum=$("cpGpuSummary");
  if(!host)return;host.replaceChildren();
  const nodes=cpState.nodes||[],gpus=cpState.gpus||[];
  if(sum)sum.textContent=nodes.length+" 台节点 · "+gpus.length+" 张 GPU";
  const byNode=new Map();
  for(const g of gpus){const nid=cpPick(g,"node_id","nodeId")||"unassigned";if(!byNode.has(nid))byNode.set(nid,[]);byNode.get(nid).push(g);}
  const nodeIds=new Set(nodes.map(n=>cpPick(n,"node_id","nodeId")).filter(Boolean));
  const merged=nodes.slice();
  for(const nid of byNode.keys()){if(!nodeIds.has(nid))merged.push({node_id:nid,hostname:nid,state:"unknown"});}
  if(!merged.length){
    host.append(el("div","empty",cpState.unavailable?"算力节点接口暂未启用 (/v1/compute/nodes)。":"暂无已注册的算力节点或 GPU。"));
  }else{
    const grid=el("div","cp-node-grid");
    for(const n of merged){
      const nid=cpPick(n,"node_id","nodeId")||"-",hn=cpPick(n,"hostname","display_name","displayName")||nid;
      const card=el("div","cp-node-card"),hd=el("div","cp-node-hd"),title=el("div","cp-node-title"),badges=el("div","chips");
      title.append(el("span","cp-node-name",hn),el("span","meta",nid+(n.node_type?" · "+n.node_type:"")+(n.operating_system?" · "+n.operating_system:"")));
      badges.append(cpResBadge(cpPick(n,"state")));
      if(n.maintenance_mode)badges.append(el("span","pill am","维护中"));
      if(n.enabled===false)badges.append(el("span","pill","已禁用"));
      hd.append(title,badges);card.append(hd);
      const nHb=cpPick(n,"last_heartbeat_ms","lastHeartbeatMs"),nCpu=cpPick(n,"cpu_usage_pct","cpuUsagePct"),nMeta=el("div","chips");
      nMeta.append(el("span","chip","CPU "+(nCpu!=null?cpFmtPct(nCpu):"不可用")),el("span","chip","心跳 "+(nHb?fmtTs(nHb):"不可用")),el("span","chip","Gen "+(n.generation!=null?n.generation:"不可用")));
      card.append(nMeta);
      const ng=byNode.get(nid)||[];
      if(!ng.length)card.append(el("div","cp-state-muted","该节点暂无 GPU 记录（或为纯 CPU / 调度控制节点）。"));
      else ng.forEach(g=>card.append(buildGpuBox(g,nHb)));
      grid.append(card);
    }
    host.append(grid);
  }
  if(!mHost)return;mHost.replaceChildren();
  const models=cpState.models||[];
  if(!models.length)return;
  const strip=el("div","cp-model-strip");
  for(const m of models){
    const mc=el("div","cp-mcard"),ms=CP_MODEL_STATES[cpNorm(m.state)]||{lbl:m.state||"未知",cls:""};
    mc.append(el("span","pill "+ms.cls,ms.lbl),el("strong","",cpPick(m,"model_id","modelId","name")||"-"),el("span","chip",cpFmtMib(cpPick(m,"vram_mib","vramMib"))));
    if(m.quant_format||m.precision)mc.append(el("span","chip",m.quant_format||m.precision));
    strip.append(mc);
  }
  mHost.append(strip);
}

function buildGpuBox(g,nodeHb){
  const box=el("div","cp-gpu-box"),hd=el("div","cp-gpu-hd"),left=el("div","chips");
  const gid=cpPick(g,"gpu_id","gpuId","gpu_uuid","gpuUuid")||"-";
  const uChip=el("span","chip",String(gid).slice(0,18));uChip.title=String(cpPick(g,"gpu_uuid","gpuUuid")||gid);
  left.append(el("strong","",cpPick(g,"gpu_model","gpuModel")||"未知型号"),uChip);
  hd.append(left,cpResBadge(cpPick(g,"state")));box.append(hd);

  const vTot=cpPick(g,"vram_total_mib","vramTotalMib"),vUsed=cpPick(g,"vram_used_mib","vramUsedMib");
  const vLbl=el("div","cp-bar-lbl"),br=el("div","bar");
  vLbl.append(el("span","","单卡显存"),el("span","",(vUsed!=null?cpFmtMib(vUsed):"不可用")+" / "+(vTot!=null?cpFmtMib(vTot):"不可用")));
  const vPct=(vTot>0&&vUsed!=null)?Math.max(0,Math.min(100,Math.round(vUsed*100/vTot))):0;
  const fill=el("i",vPct>90?"low":vPct>75?"warn":"");fill.style.width=(vTot>0&&vUsed!=null?vPct:0)+"%";br.append(fill);
  box.append(vLbl,br);

  const util=cpPick(g,"gpu_utilization_pct","gpuUtilizationPct"),temp=cpPick(g,"temperature_celsius","temperatureCelsius");
  const pwr=cpPick(g,"power_draw_watts","powerDrawWatts"),pLim=cpPick(g,"power_limit_watts","powerLimitWatts");
  const mArr=Array.isArray(g.loaded_models)?g.loaded_models:Array.isArray(g.loadedModels)?g.loadedModels:[];
  const curModel=cpPick(g,"current_model","currentModel")||(mArr.length?mArr.join(", "):null);
  const wArr=Array.isArray(g.active_workloads)?g.active_workloads:Array.isArray(g.activeWorkloads)?g.activeWorkloads:[];
  const curTask=cpPick(g,"current_task","currentTask","task_id","taskId")||(wArr.length?wArr.join(", "):null);
  const caller=cpPick(g,"project_id","projectId","caller"),prio=cpFmtPrio(cpPick(g,"priority"));
  const prog=cpPick(g,"progress_pct","progressPct"),eta=cpPick(g,"eta_secs","etaSecs");
  const lArr=Array.isArray(g.active_leases)?g.active_leases:Array.isArray(g.activeLeases)?g.activeLeases:[];
  const leaseId=cpPick(g,"lease_id","leaseId")||(lArr.length?lArr[0]:null),gen=cpPick(g,"generation");
  const preempt=cpPick(g,"preemptible","allow_preemption","allowPreemption"),hb=cpPick(g,"last_heartbeat_ms","lastHeartbeatMs")||nodeHb;
  const kv=el("div","cp-kv-grid");
  kv.append(
    cpKv("GPU 利用率",util!=null?cpFmtPct(util):"不可用",util==null),
    cpKv("温度",temp!=null?cpFmtOptNum(temp," °C"):"不可用",temp==null),
    cpKv("功耗",pwr!=null?(Math.round(Number(pwr))+" W"+(pLim!=null?" / "+pLim+" W":"")):"不可用",pwr==null),
    cpKv("当前模型",curModel||"不可用",!curModel),cpKv("当前任务",curTask||"不可用",!curTask),
    cpKv("所属项目",caller?cpFmtCaller(caller):"不可用",!caller),cpKv("优先级",prio||"不可用",!prio),
    cpKv("进度",prog!=null?cpFmtPct(prog):"不可用",prog==null),cpKv("预计剩余时间",eta!=null?fmtSec(eta):"不可用",eta==null),
    cpKv("租约 / generation",(leaseId||gen!=null)?((leaseId||"-")+" · gen "+(gen!=null?gen:"-")):"不可用",!leaseId&&gen==null),
    cpKv("后台抢占",preempt===true?"允许抢占":preempt===false?"禁止抢占":"不可用",preempt==null),
    cpKv("最近心跳",hb?fmtTs(hb):"不可用",!hb)
  );
  box.append(kv);return box;
}

function renderComputeQueueFilters(){
  const host=$("cpQueueFilters");if(!host)return;host.replaceChildren();
  const addSel=(lbl,opts,cur,onChg)=>{
    const w=el("label","",lbl),s=el("select","");
    for(const [v,t] of opts){const o=el("option","",t);o.value=v;if(v===cur)o.selected=true;s.append(o);}
    s.onchange=()=>{onChg(s.value);renderComputeQueue();};w.append(s);host.append(w);
  };
  addSel("项目",CP_PROJECTS,cpState.filterProject,v=>{cpState.filterProject=v;});
  addSel("类型",CP_TYPES,cpState.filterType,v=>{cpState.filterType=v;});
  addSel("优先级",CP_PRIOS,cpState.filterPriority,v=>{cpState.filterPriority=v;});
  addSel("状态",CP_JOB_STATES,cpState.filterState,v=>{cpState.filterState=v;fetchComputeQueue();});
}

function renderComputeQueue(){
  const host=$("cpQueueHost"),cnt=$("cpQueueCount");if(!host)return;host.replaceChildren();
  const all=cpState.queue||[];
  const list=all.filter(j=>{
    const proj=cpNorm(cpPick(j,"caller","project_id","projectId"));
    const typ=cpTypeBucket(cpPick(j,"workload_type","workloadType","type"));
    const prio=cpFmtPrio(cpPick(j,"priority")),st=cpNorm(cpPick(j,"state","status"));
    if(cpState.filterProject!=="all"&&proj!==cpState.filterProject&&!proj.includes(cpState.filterProject))return false;
    if(cpState.filterType!=="all"&&typ!==cpState.filterType)return false;
    if(cpState.filterPriority!=="all"&&prio!==cpState.filterPriority)return false;
    if(cpState.filterState!=="all"&&st!==cpState.filterState)return false;
    return true;
  });
  if(cnt)cnt.textContent="显示 "+list.length+" / "+all.length+" 项";
  if(!list.length){host.append(el("div","empty",all.length?"没有符合筛选条件的队列任务。":"当前算力队列为空。"));return;}
  const wrap=el("div","cp-qwrap"),tbl=el("table","cp-table"),thead=el("thead",""),hrow=el("tr",""),tb=el("tbody","");
  ["任务 ID","项目","类型","优先级","状态","等待原因","目标节点 / GPU","模型","耗时"].forEach(h=>hrow.append(el("th","",h)));
  thead.append(hrow);tbl.append(thead);
  for(const j of list){
    const tr=el("tr",""),st=cpPick(j,"state","status"),prio=cpFmtPrio(cpPick(j,"priority")),wr=cpPick(j,"wait_reason","waitReason");
    const nid=cpPick(j,"node_id","nodeId"),gids=cpPick(j,"gpu_uuids","gpuUuids");
    const target=nid?(nid+(Array.isArray(gids)&&gids.length?" ("+gids.length+" GPU)":"")):"-";
    const dur=cpPick(j,"waited_ms","waitedMs","wait_ms","waitMs","runtime_ms","runtimeMs");
    const cPrio=el("td","");cPrio.append(el("span",cpPrioCls(prio),prio||"-"));
    const cSt=el("td","");cSt.append(el("span","pill "+cpJobCls(st),cpJobLabel(st)));
    tr.append(el("td","",cpPick(j,"task_id","taskId","request_id","requestId","job_id","jobId")||"-"),el("td","",cpFmtCaller(cpPick(j,"caller","project_id","projectId"))),el("td","",cpPick(j,"workload_type","workloadType")||"-"),cPrio,cSt,el("td","wrap-cell",cpWaitText(wr)),el("td","",target),el("td","",cpPick(j,"model_id","modelId")||"-"),el("td","",dur!=null?fmtSec(Number(dur)/1000):"-"));
    tb.append(tr);
  }
  tbl.append(tb);wrap.append(tbl);host.append(wrap);
}

function renderComputeHistoryTabs(){
  const host=$("cpHistoryTabs");if(!host)return;host.replaceChildren();
  for(const [k,lbl] of CP_HIST_WINS){
    const b=el("button",cpState.histWindow===k?"active":"",lbl);b.type="button";
    b.onclick=()=>{if(cpState.histWindow===k)return;cpState.histWindow=k;renderComputeHistoryTabs();fetchComputeHistory();};
    host.append(b);
  }
}

function appendBarList(panel,title,items,unit,colorCls){
  panel.append(el("h3","",title));
  if(!items.length){panel.append(el("div","cp-state-muted","尚无历史样本"));return;}
  for(const it of items){
    const row=el("div","cp-bar-row"),nm=el("span","cp-br-name",it.label);nm.title=it.label;
    const br=el("div","bar"),fill=el("i",colorCls||"");fill.style.width=Math.max(0,Math.min(100,Number(it.pct||0)))+"%";br.append(fill);
    row.append(nm,br,el("span","cp-br-val",(it.val!=null?it.val:"-")+unit));panel.append(row);
  }
}

function renderComputeHistory(){
  const host=$("cpHistoryHost"),badge=$("cpHistoryBadge");if(!host)return;host.replaceChildren();
  const h=cpState.history,samples=h?cpPick(h,"sample_count","sampleCount"):0;
  const isSim=Boolean(h&&(h.simulated||h.is_mock||h.data_source==="mock"));
  if(badge){
    if(isSim){badge.className="pill am";badge.textContent="模拟数据";}
    else if(h&&samples>0){badge.className="pill ok";badge.textContent="真实样本 · "+samples+" 条";}
    else{badge.className="pill";badge.textContent="尚无历史样本";}
  }
  if(!h||(!isSim&&samples===0&&!cpArr(h,["gpu_utilization","gpuUtilization"]).length)){
    host.append(el("div","empty","当前时间窗（"+cpState.histWindow+"）尚无历史样本。"));return;
  }
  const kpis=el("div","cp-kpis");
  const loadCnt=cpPick(h,"model_load_count","modelLoadCount"),swCost=cpPick(h,"model_switch_cost_ms","modelSwitchCostMs");
  const reclaimed=cpPick(h,"reclaimed_time_secs","reclaimedTimeSecs"),avgWait=cpPick(h,"avg_wait_ms","avgWaitMs");
  const succRate=cpPick(h,"success_rate_pct","successRatePct"),effSec=cpPick(h,"effective_compute_secs","effectiveComputeSecs");
  const tps=cpPick(h,"throughput_tps","throughputTps"),energy=cpPick(h,"energy_kwh","energyKwh");
  cpAddKpi(kpis,"模型加载次数",loadCnt!=null?String(loadCnt):"暂不可用",swCost!=null?("切换成本 "+fmtSec(swCost/1000)):"切换成本 不可用","");
  cpAddKpi(kpis,"回收利用时间",reclaimed!=null?fmtSec(reclaimed):"暂不可用","","ok");
  cpAddKpi(kpis,"平均等待",avgWait!=null?fmtSec(avgWait/1000):"暂不可用","","");
  cpAddKpi(kpis,"任务成功率",succRate!=null?cpFmtPct(succRate):"暂不可用","",succRate>=95?"ok":"warn");
  cpAddKpi(kpis,"有效计算时间",effSec!=null?fmtSec(effSec):"暂不可用","","bl");
  cpAddKpi(kpis,"吞吐指标",tps!=null?cpFmtOptNum(tps," tok/s"):"暂不可用","","");
  cpAddKpi(kpis,"窗口能耗",energy!=null?cpFmtEnergy(energy):"暂不可用",energy==null?"尚无能耗采样":"",energy!=null?"":"na");
  host.append(kpis);
  const grid=el("div","cp-hist-grid"),gPanel=el("div","cp-panel"),pPanel=el("div","cp-panel");
  appendBarList(gPanel,"各 GPU 利用率 (%)",cpArr(h,["gpu_utilization","gpuUtilization","gpus"]).map(g=>{const p=Number(cpPick(g,"utilization_pct","utilizationPct","avg_util_pct","avgUtilPct")||0);return {label:cpPick(g,"gpu_id","gpuId","gpu_uuid","gpuUuid","label")||"GPU",pct:p,val:Math.round(p)};}),"%","");
  appendBarList(pPanel,"项目 GPU 时间占比 (%)",cpArr(h,["project_shares","projectShares","by_project","byProject"]).map(p=>{const v=Number(cpPick(p,"share_pct","sharePct","pct")||0);return {label:cpFmtCaller(cpPick(p,"project_id","projectId","caller","label")),pct:v,val:Math.round(v)};}),"%","warn");
  grid.append(gPanel,pPanel);host.append(grid);
}

function renderComputeAdmin(){
  const pol=cpState.policy||{},mode=cpPick(pol,"scheduling_mode","schedulingMode","mode")||"";
  const bgOn=cpPick(pol,"background_compute_enabled","backgroundComputeEnabled"),pausedFlag=cpPick(pol,"scheduler_paused","schedulerPaused","paused");
  const sum=$("cpAdminSummary");
  if(sum)sum.replaceChildren(el("span","pill bl","模式："+cpModeLabel(mode)),el("span","pill "+(pausedFlag?"am":"ok"),pausedFlag?"调度器：已暂停":"调度器：运行中"),el("span","pill "+(bgOn===false?"":"ok"),bgOn===true?"后台计算：开启":bgOn===false?"后台计算：关闭":"后台计算：暂不可用"));
  const mp=$("cpPolicyModePill");if(mp)mp.textContent="当前模式："+cpModeLabel(mode);
  cpSetNotice("cpAdminMsg",cpState.adminMsg?cpState.adminMsg.kind:"",cpState.adminMsg?cpState.adminMsg.text:"");

  const modeHost=$("cpModeBtns");
  if(modeHost){
    modeHost.replaceChildren();
    for(const [k,lbl] of CP_MODES){
      if(cpNorm(mode)===k){const b=el("button","active",lbl+"（当前）");b.type="button";b.disabled=true;modeHost.append(b);}
      else modeHost.append(cpArmButton("mode:"+k,lbl,"确认切换为"+lbl+"?",false,cpState.busyKey!=null,()=>putComputePolicy({scheduling_mode:k},"切换调度模式为「"+lbl+"」")));
    }
  }
  const swHost=$("cpSwitchBtns");
  if(swHost){
    swHost.replaceChildren();
    const nextBg=bgOn!==true,nextPause=pausedFlag!==true;
    swHost.append(cpArmButton("bg_toggle",bgOn===true?"关闭后台计算":"开启后台计算",bgOn===true?"确认关闭后台计算?":"确认开启后台计算?",bgOn===true,cpState.busyKey!=null,()=>putComputePolicy({background_compute_enabled:nextBg},nextBg?"开启后台计算":"关闭后台计算")));
    swHost.append(cpArmButton("sched_pause",pausedFlag===true?"恢复调度器":"暂停调度器",pausedFlag===true?"确认恢复调度器?":"确认暂停调度器?",!pausedFlag,cpState.busyKey!=null,()=>putComputePolicy({scheduler_paused:nextPause},nextPause?"暂停调度器":"恢复调度器")));
  }
  const nHost=$("cpNodeCtrlHost");
  if(nHost){
    nHost.replaceChildren();
    const nodes=cpState.nodes||[];
    if(!nodes.length)nHost.append(el("div","cp-state-muted","暂无可管理的算力节点。"));
    else for(const n of nodes){
      const nid=cpPick(n,"node_id","nodeId")||"",curSt=cpNorm(cpPick(n,"state")),row=el("div","cp-node-ctrl"),info=el("div","chips"),acts=el("div","chips");
      const needVer=["error","quarantined","offline","unknown"].includes(curSt),needInit=["disabled","discovered"].includes(curSt);
      const enLbl=needVer?"已核验恢复":"启用",enConfirm=needVer?"确认已核验恢复?":needInit?"确认初始化并启用?":"确认启用?";
      info.append(el("strong","",cpPick(n,"hostname")||nid),el("span","chip",nid),cpResBadge(cpPick(n,"state")));
      acts.append(
        cpArmButton("n:"+nid+":en",enLbl,enConfirm,false,cpState.busyKey!=null||curSt==="idle",()=>enableComputeNode(nid,curSt)),
        cpArmButton("n:"+nid+":dis","禁用","确认禁用?",true,cpState.busyKey!=null||curSt==="disabled",()=>postNodeState(nid,"disabled","管理员禁用节点",false)),
        cpArmButton("n:"+nid+":mnt","维护模式","确认进入维护?",false,cpState.busyKey!=null||curSt==="maintenance",()=>postNodeState(nid,"maintenance","管理员开启维护模式",false)),
        cpArmButton("n:"+nid+":drn","排空节点","确认排空?",true,cpState.busyKey!=null||curSt==="draining",()=>postNodeState(nid,"draining","管理员排空节点",false))
      );
      row.append(info,acts);nHost.append(row);
    }
  }
  const aHost=$("cpPowerAdvHost");
  if(aHost){
    aHost.replaceChildren();
    const advs=cpState.advisories||[];
    if(!advs.length)aHost.append(el("div","cp-state-muted","当前暂无电源建议（建议模式，不会自动关机）。"));
    else{
      const list=el("div","cp-adv-list");
      for(const a of advs){
        const it=el("div","cp-adv-item"),hd=el("div","chips"),act=cpPick(a,"action","recommended_action","recommendedAction");
        hd.append(el("span","pill am",CP_POWER_ACTS[cpNorm(act)]||act||"电源建议"),el("span","chip",cpPick(a,"node_id","nodeId")||"-"),el("span","pill","只读建议"));
        it.append(hd,el("span","meta",cpPick(a,"reason")||"未提供详细说明"));list.append(it);
      }
      aHost.append(list);
    }
  }
}

async function cpFetchJson(url){
  const r=await fetch(url,{cache:"no-store"});
  if(r.status===404||r.status===501)return {__missing:true,status:r.status};
  if(!r.ok)throw new Error("HTTP "+r.status);
  return await r.json().catch(()=>({}));
}
function cpQueueUrl(){
  return (cpState.filterState&&cpState.filterState!=="all")?("/v1/compute/queue?state="+encodeURIComponent(cpState.filterState)):"/v1/compute/queue";
}
async function fetchComputeQueue(){
  try{const d=await cpFetchJson(cpQueueUrl());cpState.queue=(d&&!d.__missing)?cpArr(d,["queue","jobs","tasks","items"]):[];}
  catch(_){cpState.queue=[];}
  renderComputeQueue();
}
async function fetchComputeHistory(){
  try{const d=await cpFetchJson("/v1/compute/history?window="+encodeURIComponent(cpState.histWindow));cpState.history=(d&&!d.__missing)?d:null;}
  catch(_){cpState.history=null;}
  renderComputeHistory();renderComputeStatus();
}
async function pollComputeAll(){
  if(cpFetching)return;cpFetching=true;
  try{
    const res=await Promise.allSettled([
      cpFetchJson("/v1/compute/overview"),cpFetchJson("/v1/compute/nodes"),cpFetchJson("/v1/compute/gpus"),
      cpFetchJson(cpQueueUrl()),cpFetchJson("/v1/compute/models"),
      cpFetchJson("/v1/compute/history?window="+encodeURIComponent(cpState.histWindow)),
      cpFetchJson("/v1/compute/advisories/power"),cpFetchJson("/v1/compute/policy")
    ]);
    const val=i=>(res[i].status==="fulfilled"&&res[i].value&&!res[i].value.__missing)?res[i].value:null;
    const anyOk=res.some(x=>x.status==="fulfilled"&&x.value&&!x.value.__missing);
    const allMissing=res.every(x=>x.status==="fulfilled"&&x.value&&x.value.__missing);
    cpState.unavailable=!anyOk;
    cpState.overview=val(0);cpState.nodes=val(1)?cpArr(val(1),["nodes","items"]):[];cpState.gpus=val(2)?cpArr(val(2),["gpus","items"]):[];
    cpState.queue=val(3)?cpArr(val(3),["queue","jobs","tasks","items"]):[];cpState.models=val(4)?cpArr(val(4),["models","items"]):[];
    cpState.history=val(5);cpState.advisories=val(6)?cpArr(val(6),["advisories","items"]):[];cpState.policy=val(7);
    if(anyOk){cpState.lastFetchedMs=Date.now();cpSetNotice("cpBanner","","");}
    else if(allMissing)cpSetNotice("cpBanner","info","后端 /v1/compute/* 接口尚未挂载或未启用，当前以空状态安全展示（不影响既有算力池看板）。");
    else cpSetNotice("cpBanner","err","部分算力中心接口暂不可用，请确认守护进程状态或点击刷新重试。");
  }catch(e){cpState.unavailable=true;cpSetNotice("cpBanner","err","读取算力中心数据失败："+e.message);}
  finally{
    cpFetching=false;
    renderComputeStatus();renderComputeOverview();renderComputeNodesAndGpus();renderComputeQueue();renderComputeHistory();renderComputeAdmin();
  }
}
async function putComputePolicy(patch,desc){
  cpState.busyKey="policy";cpState.adminMsg={kind:"info",text:"正在提交："+desc+"…"};renderComputeAdmin();
  try{
    const r=await fetch("/v1/compute/policy",{method:"PUT",headers:uiHeaders(true),body:JSON.stringify(patch)});
    const out=await r.json().catch(()=>({}));
    if(!r.ok)throw new Error(out.error||("HTTP "+r.status));
    cpState.adminMsg={kind:"ok",text:"已生效："+desc};await pollComputeAll();
  }catch(e){cpState.adminMsg={kind:"err",text:"操作失败（"+desc+"）："+e.message};}
  finally{cpState.busyKey=null;renderComputeAdmin();}
}
async function cpPostNodeStateReq(nodeId,state,reason,verified){
  const body={state:state,reason:reason};if(verified)body.verified=true;
  const r=await fetch("/v1/compute/nodes/"+encodeURIComponent(nodeId)+"/state",{method:"POST",headers:uiHeaders(true),body:JSON.stringify(body)});
  const out=await r.json().catch(()=>({}));
  if(!r.ok)throw new Error(out.error||("HTTP "+r.status));
}
async function postNodeState(nodeId,state,reason,verified){
  cpState.busyKey="node:"+nodeId;cpState.adminMsg={kind:"info",text:"正在更新节点 "+nodeId+" 状态…"};renderComputeAdmin();
  try{
    await cpPostNodeStateReq(nodeId,state,reason,Boolean(verified));
    cpState.adminMsg={kind:"ok",text:"节点 "+nodeId+" 已切换为 "+((CP_RES_STATES[state]&&CP_RES_STATES[state].lbl)||state)};await pollComputeAll();
  }catch(e){cpState.adminMsg={kind:"err",text:"节点状态变更失败："+e.message};}
  finally{cpState.busyKey=null;renderComputeAdmin();}
}
async function enableComputeNode(nodeId,curSt){
  cpState.busyKey="node:"+nodeId;cpState.adminMsg={kind:"info",text:"正在启用节点 "+nodeId+"…"};renderComputeAdmin();
  try{
    if(curSt==="disabled"||curSt==="discovered"){
      await cpPostNodeStateReq(nodeId,"initializing","管理员启用节点（进入初始化）",false);
      await cpPostNodeStateReq(nodeId,"idle","管理员启用节点（初始化完成）",false);
      cpState.adminMsg={kind:"ok",text:"节点 "+nodeId+" 已初始化并启用（空闲）"};
    }else if(["error","quarantined","offline","unknown"].includes(curSt)){
      await cpPostNodeStateReq(nodeId,"idle","管理员已核验恢复节点",true);
      cpState.adminMsg={kind:"ok",text:"节点 "+nodeId+" 已核验恢复（空闲）"};
    }else{
      await cpPostNodeStateReq(nodeId,"idle","管理员启用节点",false);
      cpState.adminMsg={kind:"ok",text:"节点 "+nodeId+" 已切换为空闲"};
    }
    await pollComputeAll();
  }catch(e){cpState.adminMsg={kind:"err",text:"节点启用失败："+e.message};}
  finally{cpState.busyKey=null;renderComputeAdmin();}
}
function switchMainView(view){
  cpState.view=view;const isCompute=view==="compute";
  const tp=$("tabPoolBtn"),tc=$("tabComputeBtn"),root=$("computeCenterRoot");
  if(tp)tp.className=isCompute?"":"active";if(tc)tc.className=isCompute?"active":"";
  if(root)root.classList.toggle("cp-hidden",!isCompute);
  document.querySelectorAll(".wrap > section").forEach(sec=>sec.classList.toggle("cp-hidden",isCompute));
  if(isCompute){pollComputeAll();scheduleComputePoll();}
  else if(cpPollTimer){clearInterval(cpPollTimer);cpPollTimer=null;}
}
function scheduleComputePoll(){
  if(cpPollTimer){clearInterval(cpPollTimer);cpPollTimer=null;}
  if(!paused&&cpState.view==="compute")cpPollTimer=setInterval(()=>{if(!document.hidden&&!paused&&cpState.view==="compute")pollComputeAll();},4000);
}
(function initComputeCenter(){
  const tp=$("tabPoolBtn"),tc=$("tabComputeBtn"),rTop=$("cpRefreshTopBtn"),rAdm=$("cpAdminRefreshBtn"),pBtn=$("pauseBtn"),rfBtn=$("refreshBtn");
  if(tp)tp.onclick=()=>switchMainView("pool");if(tc)tc.onclick=()=>switchMainView("compute");
  if(rTop)rTop.onclick=()=>pollComputeAll();if(rAdm)rAdm.onclick=()=>pollComputeAll();
  if(pBtn)pBtn.addEventListener("click",()=>scheduleComputePoll());
  if(rfBtn)rfBtn.addEventListener("click",()=>{if(cpState.view==="compute")pollComputeAll();});
  document.addEventListener("visibilitychange",()=>scheduleComputePoll());
  renderComputeQueueFilters();renderComputeHistoryTabs();renderComputeStatus();
  renderComputeOverview();renderComputeNodesAndGpus();renderComputeQueue();renderComputeHistory();renderComputeAdmin();
})();
"####;
