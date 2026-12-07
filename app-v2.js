const $=id=>document.getElementById(id);
let last=null,paused=false,lastSuccess=0,historyData=null,requestSerial=0,refreshTimer=null,historyLoading=false,historyPaged=false;
const age=t=>!t?'unknown':Math.max(0,Math.floor(Date.now()/1000-t))+'s ago';
const date=t=>t?new Date(t*1000).toLocaleString():'unknown';
const safe=(tag,text,cls)=>{const e=document.createElement(tag);e.textContent=text;if(cls)e.className=cls;return e};
function freshness(name,limit){const s=last.sources[name];if(!s)return'unknown';if(s.mode==='event_stream')return!s.ok?'coverage lost':Date.now()/1000-s.checked>90?'coverage unconfirmed':'connected';if(!s.ok)return'unavailable';return!s.sample?'unknown':Date.now()/1000-s.sample>limit?'stale':'fresh'}
function resourceRows(){const c=last?.current||{};return c.resources?Object.values(c.resources):c.resource?[c.resource]:[]}
function selectedResources(){const chosen=$('resource-filter').value;return resourceRows().filter(r=>!chosen||r.id===chosen)}
function registryCurrent(r){const source=last?.sources?.['resource:'+r.id]||last?.sources?.resource;return!!source?.ok&&Date.now()/1000-(source.checked??source.sample??0)<60}
function queueExecutions(){const q=last?.current?.queues;const rows=q?Object.values(q):last?.current?.queue?[last.current.queue]:[];return rows.filter(x=>x.queue_kind!=='image').filter(x=>{const source=Object.entries(last.sources).find(([k,v])=>k.startsWith('queue:')&&v.source_id===x.source_id);return source?source[1].queue_kind!=='image'&&source[1].queue_kind!=='unknown'&&freshness(source[0],90)==='connected':!q&&freshness('queue',90)==='connected'}).flatMap(x=>Object.values(x.executions||{}))}
function imageQueues(resource){return Object.entries(last?.sources||{}).filter(([k,v])=>k.startsWith('queue:')&&v.queue_kind==='image'&&(!resource||(v.resource_ids||[]).includes(resource))).map(([name,source])=>({name,source,state:last.current?.queues?.[source.source_id],connected:freshness(name,90)==='connected'&&last.current?.queues?.[source.source_id]?.queue_kind==='image'}))}

function selectedRange(view,now,runs){const run=view==='latest'?runs[0]:runs.find(r=>'run:'+r.id===view);if(run)return{start:run.start,end:run.end,run};return{start:view==='all'?0:now-(view==='week'?7*86400:21600),end:now,run:null}}
function options(id,values,label,empty){const e=$(id),selected=e.value;const all=['',...values];if([...e.options].map(x=>x.value).join('|')===all.join('|'))return;e.replaceChildren(...all.map(value=>{const o=document.createElement('option');o.value=value;o.textContent=value?label(value):empty;return o}));e.value=all.includes(selected)?selected:''}
function metric(label,value,note,state){const e=safe('div','','metric');e.append(safe('div',label,'label'),safe('div',value,'value '+(['fresh','connected'].includes(state)?'':state==='stale'?'warn':'bad')),safe('div',note,'small'));return e}
function historyParams(){const range=selectedRange($('window').value,Date.now()/1000,last?.runs||[]);const p=new URLSearchParams({start:range.start,end:range.end,limit:300,archive_count:0});if(['all','week'].includes($('window').value))p.set('match_counts','0');for(const [id,key] of [['thread-filter','thread'],['actor-filter','actor'],['service-filter','service'],['resource-filter','resource']])if($(id).value)p.set(key,$(id).value);if($('capacity').checked)p.set('capacity','1');if($('heartbeats').checked)p.set('heartbeats','1');if($('lease-events').checked)p.set('lease_events','1');return p}
async function loadHistory(append=false){if(!last)return;const serial=++requestSerial,p=historyParams();historyLoading=true;if(append&&historyData?.next)p.set('before',JSON.stringify(historyData.next));$('load-more').disabled=true;try{const r=await fetch('/api/history?'+p);if(!r.ok)throw Error();const result=await r.json();if(serial!==requestSerial)return;const old=append?historyData.events:[];const seen=new Set(old.map(e=>e.id));historyData={...result,events:[...old,...result.events.filter(e=>!seen.has(e.id))]};historyPaged=append;renderHistory();renderFilters()}catch{if(serial===requestSerial)$('history-status').textContent='History unavailable · current observations and raw capture are separate'}finally{if(serial===requestSerial){historyLoading=false;$('load-more').disabled=false}}}
function renderFilters(){if(!last)return;const events=historyData?.events||[];options('thread-filter',[...new Set([...events.map(e=>e.thread_id),...Object.values(last.current).filter(x=>x.seat).map(x=>Number(x.thread?.replace('thread-','')))].filter(x=>x>0).map(String))].sort((a,b)=>a-b),x=>'Thread '+x,'All threads');options('actor-filter',[...new Set([...events.map(e=>e.actor),...Object.values(last.current).filter(x=>x.seat).map(x=>'hermes-'+x.seat)].filter(Boolean))].sort(),x=>x,'All agents');options('resource-filter',[...new Set([...(historyData?.resources||[]),...resourceRows().map(r=>r.id).filter(Boolean)])].sort(),x=>x,'All compute resources');options('service-filter',historyData?.services||[],x=>x,'All services / unjoined');const e=$('run-links');e.replaceChildren(...(last.runs||[]).map(run=>{const a=safe('a',run.title);a.href=run.ref;a.target='_blank';a.rel='noreferrer';return a}));for(const run of last.runs||[]){if(![...$('window').options].some(x=>x.value==='run:'+run.id)){const o=document.createElement('option');o.value='run:'+run.id;o.textContent=run.title;$('window').append(o)}}}
function renderCurrent(){
if(!last)return;
$('supervision').textContent=last.supervision?.role||'Supervision focus unavailable';
const chosen=$('resource-filter').value,resources=selectedResources(),all=resourceRows();
const executions=queueExecutions().filter(e=>!chosen||e.resource_id===chosen);
const journals=Object.entries(last.sources).filter(([k,v])=>k.startsWith('queue:')&&v.queue_kind!=='image'&&v.queue_kind!=='unknown'&&(!chosen||(v.resource_ids||[]).includes(chosen)));
const connected=journals.filter(([k])=>freshness(k,90)==='connected').length;
const hasJournal=journals.length>0||(!chosen&&last.sources.queue);
const covered=resources.filter(r=>r.utilisation?.memory_used_mb!=null&&r.utilisation?.memory_total_mb!=null);
const used=covered.reduce((n,r)=>n+r.utilisation.memory_used_mb,0),total=covered.reduce((n,r)=>n+r.utilisation.memory_total_mb,0);
const registryCovered=resources.filter(registryCurrent),claims=registryCovered.reduce((n,r)=>n+(r.leases?.filter(x=>x.status==='active').length||0),0),waiting=registryCovered.reduce((n,r)=>n+(r.queue?.length||0),0),debt=registryCovered.reduce((n,r)=>n+(r.unsettled?.length||0),0),unknownClaims=registryCovered.reduce((n,r)=>n+(r.unknown_leases?.length||0),0);
const images=imageQueues(chosen),imageConnected=images.filter(x=>x.connected),imageJobs=imageConnected.flatMap(x=>Object.values(x.state.jobs||{})),imageDebt=new Set(imageConnected.flatMap(x=>x.state.debt_claim_references||[]));
$('metrics').replaceChildren(
metric('NOW · compute pools',String(resources.length),chosen||'Registered pools visible to this observer','fresh'),
metric('NOW · memory telemetry',covered.filter(r=>freshness('resource:'+r.id,60)==='fresh').length+' / '+resources.length+' fresh',covered.length+' pools have memory samples · amounts below',covered.length?'fresh':'unknown'),
metric('NOW · gateway calls',connected?executions.filter(x=>x.state==='running').length+' running / '+executions.filter(x=>x.state==='queued').length+' queued':'Unknown',hasJournal?'Collected journals only · '+connected+' connected · '+executions.filter(x=>x.state==='uncertain').length+' uncertain':'No configured journal covers this selection',connected?'connected':'unknown'),
metric('NOW · registry claims',registryCovered.length?claims+' active / '+waiting+' waiting':'Unknown',registryCovered.length?registryCovered.length+'/'+resources.length+' pools current · '+debt+' unsettled · '+unknownClaims+' unknown-status · a reservation is not execution':'Registry snapshot unavailable; prior rows retained',unknownClaims||registryCovered.length!==resources.length||!registryCovered.length?'unknown':'fresh'),
metric('NOW · image jobs',imageConnected.length?imageJobs.filter(j=>j.state==='running').length+' running / '+imageJobs.filter(j=>['queued','admitting'].includes(j.state)).length+' waiting':'Unknown',images.length?imageConnected.length+'/'+images.length+' sources connected · '+imageJobs.filter(j=>j.state==='publishing').length+' publishing · '+imageDebt.size+' distinct store-debt refs; registry charge is separate':'No image-store coverage for this selection',imageConnected.length?'connected':'unknown'));
const pools=$('compute-pools');pools.replaceChildren();
for(const r of resources){
 const u=r.utilisation||{},key=last.sources['resource:'+r.id]?'resource:'+r.id:'resource',fresh=freshness(key,60);
 const card=safe('article','','pool');card.append(safe('strong',r.id||'Unjoined resource'),safe('div',r.model||r.type||'Compute pool','small'));
 const sample=Date.parse(r.last_stats)/1000;
 card.append(safe('div',u.memory_used_mb==null?'Memory telemetry unavailable':(u.memory_used_mb/1024).toFixed(1)+' / '+(u.memory_total_mb/1024).toFixed(0)+' GiB reported','pool-value'));
 card.append(safe('div',(u.compute_pct==null?'Compute telemetry unknown':u.compute_pct+'% reported compute')+' · '+fresh+' · '+age(sample),'small'));
 const held=(r.leases||[]).filter(l=>l.status==='active').length;
 card.append(safe('div',registryCurrent(r)?held+' '+(held===1?'lease':'leases')+' held':'Held leases unknown · registry stale','small'));
 const rows=executions.filter(e=>e.resource_id===r.id),sources=journals.filter(([,v])=>(v.resource_ids||[]).includes(r.id));
 card.append(safe('div',sources.length?(freshness(sources[0][0],90)==='connected'?rows.filter(e=>e.state==='running').length+' running / '+rows.filter(e=>e.state==='queued').length+' queued · journal connected':'Current execution state unknown · journal '+freshness(sources[0][0],90)):'Inference journal not collected','small'));
 for(const image of imageQueues(r.id)){const c=image.state?.counts||{};card.append(safe('div',image.connected?'Image store · '+c.running+' running / '+(c.queued+c.admitting)+' waiting / '+c.publishing+' publishing':'Image-store state unknown · '+freshness(image.name,90),'small'))}
 const hosts=Object.values(last.current.hosts||(last.current.host?{host:{source:'host',...last.current.host}}:{}));
 for(const h of hosts.filter(h=>(h.resource_ids||[]).includes(r.id))){const used=/used = ([0-9.]+[KMGT]?)/.exec(h.swap||'');card.append(safe('div','Host pressure '+(h.pressure==='1'?'normal':h.pressure==='2'?'warning':h.pressure==='4'?'critical':'unknown')+' · swap used '+(used?used[1]:'unknown')+' · '+freshness(h.source||'host',90),'small'))}
 pools.append(card);
}
if(!resources.length)pools.append(safe('div','No current resource snapshot for this selection. Historical events may still exist.','small'));
const providers=$('providers');providers.replaceChildren();
for(const r of resources)for(const [name,label] of [['leases','Reserved'],['queue','Waiting'],['unsettled','Unsettled / still charged'],['unknown_leases','Unknown registry status']])for(const row of r[name]||[]){if(name==='leases'&&row.status!=='active')continue;const current=registryCurrent(r);providers.append(safe('div',r.id+' · '+(row.service_id||'Unattributed service')+(row.model?' · '+row.model:'')+' · '+(current?'':'Last observed; current unknown · ')+label+' · '+(row.memory_mb??'?')+' MB · '+row.id,'provider '+(!current||['unsettled','unknown_leases'].includes(name)?'warn':'')))};
providers.append(safe('div','Claims describe reserved capacity. Current job state requires its own connected journal.','small'));
const imagePanel=$('image-jobs');imagePanel.replaceChildren();
if(images.length){imagePanel.append(safe('h2','Image-service queues'),safe('p','Stored-job observations only. HTTP validation refusals may never enter the store. Claim IDs are references; the registry above owns charge and release status.','small'))}
for(const item of images){const card=safe('article','','pool'),state=item.state,c=state?.counts;card.append(safe('strong',item.source.service_id||item.name),safe('div',(item.source.resource_ids||[]).join(', ')+' · '+freshness(item.name,90),'small'));
 if(!item.connected){card.append(safe('div','Current image state unknown · prior snapshot retained','warn'),safe('div','Last observation '+age(state?.observed_at),'small'));imagePanel.append(card);continue}
 card.append(safe('div',c.total+' stored jobs · '+c.running+' running · '+c.queued+' queued · '+c.admitting+' admitting · '+c.publishing+' publishing','small'),safe('div',c.debt_jobs+' debt jobs → '+c.debt_claim_references+' distinct claim refs · '+c.unresolved_admissions+' unresolved admissions · '+c.pending_delivery+' pending deliveries · '+c.publication_reconciliation+' publication reconciliation','small'),safe('div',c.unsettled_batches+' unsettled batches · '+c.historical_claim_references+' historical-only lease refs (not retained capacity) · observed '+age(state.observed_at),'small'));
 const pending=Object.values(state.jobs).filter(j=>!['complete','failed','cancelled','rejected'].includes(j.state)||state.debt[j.id]||j.publication_reconciliation_required||state.delivery[j.id]?.pending).sort((a,b)=>b.updated_at-a.updated_at);
 for(const j of pending.slice(0,50))card.append(safe('div',j.id+' · '+j.owner+' · '+j.state+' · attempt '+j.attempts+(j.lease_id?' · '+j.lease_id:' · no recorded claim')+(state.unresolved_job_ids.includes(j.id)?' · ADMISSION UNCONFIRMED':'')+(state.debt[j.id]?' · STORE DEBT':'')+(j.cancel_requested?' · cancel requested':'')+(j.worker_error_type?' · '+j.worker_error_type:''),'small'));
 if(pending.length>50)card.append(safe('div','Showing 50 of '+pending.length+' pending/reconciliation jobs','small'));
 imagePanel.append(card)}
$('agents').replaceChildren();
const agents=Object.values(last.current).filter(x=>x?.seat);
if(chosen){$('agents').append(safe('div','Agent observations are not joined to this compute resource; choose All compute resources to inspect them.','small'))}
else if($('agent-observations').open) for(const a of agents.sort((a,b)=>(b.observed||0)-(a.observed||0))){
 const coverage=a.mode==='event_stream'?freshness(a.source,90):'sampled';const e=safe('div','','agent');
 e.append(safe('strong',a.seat+' · '+a.thread),safe('div',coverage+' · '+(a.turn_state??'turn state unknown'),'small'),safe('div','Receipt '+a.receipt+' · input '+(a.input??'—')+' · '+(a.tools??'—')+' tools','small'),safe('div','Last evidenced activity '+age(a.observed)+' · quiet is not failure','small'));$('agents').append(e);
}
$('clock').textContent=new Date().toLocaleTimeString();
$('plane-status').textContent='Coverage: '+Object.keys(last.sources).filter(k=>k!=='history').map(k=>k+': '+freshness(k,k.startsWith('host')?90:60)).join(' / ')+'. Sources are scoped; missing journal coverage is unknown.';
}

function renderHistory(){if(!historyData)return;const range=selectedRange($('window').value,Date.now()/1000,last?.runs||[]),c=historyData.coverage||{},total=Object.values(historyData.counts||{}).reduce((a,b)=>a+b,0);$('history-status').textContent=`${last?.sources.history?.state||'Index status unknown'} · retained ${date(c.first)} → ${date(c.last)} · ${historyData.events.length}${historyData.counts==null?'':' of '+total} matching event${(historyData.counts==null?historyData.events.length:total)===1?'':'s'} loaded${historyData.more?' (older pages available)':''}. Capacity ticks ${$('capacity').checked?'included':'hidden, not discarded'}.`;
const summary=$('run-summary');summary.replaceChildren();if(range.run)summary.append(safe('strong',range.run.title),safe('p',range.run.status+' · '+date(range.start)+' → '+date(range.end)),safe('p',range.run.results));else summary.append(safe('strong',$('window').value==='all'?'All retained metadata':$('window').value==='week'?'Last seven days':'Live · last six hours'),safe('p','Event history is not a reconstructed hardware utilisation or completion verdict.'));
renderTimeline(historyData.events);
$('load-more').hidden=!historyData.more}

function eventCard(e) {
  const card = safe('article', '', `event ${e.lane}-event`);
  const heartbeat = e.kind === 'health.reported';
  const title = safe('h3', heartbeat ? (e.service_id || 'Service') + ' · heartbeat' : e.title);
  if (e.ref) {
    const link = safe('a', e.title);
    link.href = e.ref;
    link.target = '_blank';
    link.rel = 'noreferrer';
    title.replaceChildren(link);
  }
  card.append(safe('time', date(e.at)), title);
  if (e.service_id) card.append(safe('span', e.service_id, 'badge'));
  card.append(safe('p', heartbeat ? 'Service health report · not a compute measurement or job completion' : e.detail));
  const metadata = e.metadata || {};
  const ids = ['resource_id', 'lease_id', 'job_id', 'execution_id', 'work_session_id']
    .filter(key => metadata[key]).map(key => key + ': ' + metadata[key]);
  if (ids.length) card.append(safe('p', ids.join(' · '), 'small'));
  return card;
}

function renderColumnHeads() {
  const byDevice = $('history-layout').value === 'devices';
  const groups = new Map();
  for (const r of selectedResources()) {
    if (!r.device_id || !r.id) continue;
    if (!groups.has(r.device_id)) groups.set(r.device_id, []);
    groups.get(r.device_id).push(r);
  }
  const labels = byDevice ? [...groups.keys()].sort() : ['Samcloud publications', 'Agent / rail', 'Services / compute'];
  const grid = $('history-grid');
  grid.className = byDevice ? 'device-history' : '';
  grid.style.setProperty('--device-columns', Math.max(1, labels.length));
  const calls = byDevice ? queueExecutions() : [];
  $('column-heads').replaceChildren(...labels.map(label => {
    const head = safe('h2', label);
    if (!byDevice) return head;
    const pools = groups.get(label);
    const ids = new Set(pools.map(r => r.id));
    const held = pools.flatMap(r => (r.leases || []).filter(l => l.status === 'active'));
    const leaseText = pools.every(registryCurrent) ? held.length + (held.length === 1 ? ' lease held' : ' leases held') : 'held leases unknown';
    const sources = Object.entries(last.sources).filter(([key,v]) => key.startsWith('queue:') && v.queue_kind === 'model' && v.resource_ids?.some(id => ids.has(id)));
    const covered = sources.length && sources.every(([key,v]) => freshness(key,90) === 'connected' && last.current.queues?.[v.source_id]?.executions);
    const active = calls.filter(e => ids.has(e.resource_id));
    const callText = covered ? active.filter(e => e.state === 'running').length+' running · '+active.filter(e => e.state === 'queued').length+' queued' : 'gateway calls unknown';
    head.append(safe('small', 'Now · '+leaseText+' · '+callText));
    return head;
  }));
}

function renderTimeline(events) {
  const byDevice = $('history-layout').value === 'devices';
  const deviceByResource = new Map(resourceRows().filter(r => r.id && r.device_id).map(r => [r.id, r.device_id]));
  const device = id => deviceByResource.get(id);
  const resource = $('resource-filter').value;
  const known = resource ? [resource] : [...deviceByResource.keys()];
  const columns = byDevice
    ? [...new Set(known.map(device).filter(Boolean))].sort()
    : ['plane', 'agent', 'model'];
  renderColumnHeads();
  const minutes = new Map();
  let unassigned = 0;
  for (const e of events) {
    const column = byDevice ? device(e.metadata?.resource_id) : e.lane;
    if (!column) { unassigned++; continue; }
    const minute = Math.floor(e.at / 60);
    if (!minutes.has(minute)) minutes.set(minute, new Map());
    const cells = minutes.get(minute);
    if (!cells.has(column)) cells.set(column, []);
    cells.get(column).push(e);
  }
  const timeline = $('timeline');
  timeline.replaceChildren();
  for (const cells of minutes.values()) {
    const row = safe('div', '', 'row');
    for (const column of columns) {
      const cell = safe('div', '', 'cell');
      for (const e of cells.get(column) || []) cell.append(eventCard(e));
      row.append(cell);
    }
    timeline.append(row);
  }
  if (!minutes.size) timeline.append(safe('div', 'No matching events in the loaded history.', 'empty'));
  if (unassigned) $('history-status').textContent += ' · '+unassigned+' loaded events have no registered device mapping.';
}

function render(){renderFilters();renderCurrent();renderHistory()}
function scheduleHistoryRefresh(){
  if(paused||historyPaged||refreshTimer!==null)return;
  refreshTimer=setTimeout(()=>{
    refreshTimer=null;
    if(paused||historyPaged)return;
    if(historyLoading){scheduleHistoryRefresh();return}
    loadHistory();
  },4000);
}
function acceptState(state){
  const previous=last?.history_revision,priorIndex=last?.sources.history?.state;
  last=state;
  lastSuccess=Date.now();
  $('connection').textContent='● LIVE STATE · history selection separate';
  $('connection').className='good';
  renderCurrent();
  renderColumnHeads();
  if(priorIndex!==last.sources.history?.state||(previous!==last.history_revision&&$('window').value==='live'))scheduleHistoryRefresh();
}
async function unlock(key){const r=await fetch('/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({key})});if(!r.ok)throw Error('Invalid key');$('key').value='';await connect()}
$('login').onsubmit=async e=>{e.preventDefault();try{await unlock($('key').value)}catch{$('login-error').textContent='Could not unlock'}};
$('pause').onclick=()=>{paused=!paused;$('pause').textContent=paused?'Resume live':'Pause view';if(paused){clearTimeout(refreshTimer);refreshTimer=null;$('connection').textContent='VIEW PAUSED · workers unchanged'}else connect()};
for(const id of ['window','thread-filter','actor-filter','service-filter','resource-filter','capacity','heartbeats','lease-events'])$(id).onchange=()=>{renderCurrent();loadHistory()};
$('load-more').onclick=()=>loadHistory(true);
$('export').onclick=()=>{if(!historyData)return;const data={...historyData,note:'Loaded metadata only; follow next cursor when more pages exist',selected_run:selectedRange($('window').value,Date.now()/1000,last.runs||[]).run};const url=URL.createObjectURL(new Blob([JSON.stringify(data,null,2)],{type:'application/json'}));const a=document.createElement('a');a.href=url;a.download='compute-metadata.json';a.click();URL.revokeObjectURL(url)};
let refreshing = false, initialized = false;
async function connect(){
  if(paused || refreshing)return;
  refreshing=true;
  try{
    const r=await fetch('/api/dashboard',{cache:'no-store',signal:AbortSignal.timeout(15000)});
    if(paused)return;
    if(r.status===401){$('login').hidden=false;$('dashboard').hidden=true;return}
    if(!r.ok)throw Error();
    const next=await r.json();
    if(paused)return;
    $('login').hidden=true;$('dashboard').hidden=false;
    if(!initialized){last=next;renderFilters();void loadHistory();initialized=true}
    acceptState(next);
  }catch{
    $('connection').textContent='Refresh failed · retrying · last update '+age(lastSuccess/1000);
    $('connection').className='bad';
  }finally{refreshing=false}
}
setInterval(connect,5000);
$('history-layout').value = new URLSearchParams(location.hash.slice(1)).get('view') === 'devices' ? 'devices' : 'sources';
$('history-layout').onchange = () => {
  history.replaceState(null, '', location.pathname + ($('history-layout').value === 'devices' ? '#view=devices' : ''));
  renderHistory();
};
const fragment=new URLSearchParams(location.hash.slice(1));const key=fragment.get('key');if(key){history.replaceState(null,'',location.pathname+($('history-layout').value==='devices'?'#view=devices':''));unlock(key).catch(()=>connect())}else connect();setInterval(()=>{if(!paused&&last){$('clock').textContent=new Date().toLocaleTimeString()}},1000);


$('agent-observations').ontoggle=()=>{if(last)renderCurrent()};
