// Exercise the shipped browser freshness function, not a reimplemented rule.
const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const elements=new Map();
function element(tag='div'){return{tag,children:[],value:'',checked:false,style:{setProperty(){}},
  get options(){return this.children.filter(e=>e.tag==='option')},
  append(...items){this.children.push(...items)},replaceChildren(...items){this.children=items},
  click(){},set innerHTML(value){throw Error('Do not inject HTML')}}}
const context=vm.createContext({console,URLSearchParams,Date,JSON,AbortSignal,
  location:{hash:'',pathname:'/'},history:{replaceState(){}},
  document:{createElement:element,getElementById(id){if(!elements.has(id))elements.set(id,element());return elements.get(id)}},
  fetch:async()=>({status:401}),setInterval(){},setTimeout(){},clearTimeout(){},EventSource:class{}});
vm.runInContext(fs.readFileSync(__dirname+'/app-v2.js','utf8'),context);
const now=Date.now()/1000;
vm.runInContext('last='+JSON.stringify({sources:{queue:{mode:'event_stream',ok:true,checked:now,sample:1},
  disconnected:{mode:'event_stream',ok:false,checked:now},
  missing:{mode:'event_stream',ok:true,checked:now-100},
  hardware:{ok:true,sample:now-100}}})+';',context);
assert.equal(vm.runInContext("freshness('queue',90)",context),'connected');
assert.equal(vm.runInContext("freshness('disconnected',90)",context),'coverage lost');
assert.equal(vm.runInContext("freshness('missing',90)",context),'coverage unconfirmed');
assert.equal(vm.runInContext("freshness('hardware',60)",context),'stale');
console.log('4 browser coverage/freshness checks passed');
vm.runInContext('const runs=[{id:"r1",start:10,end:20}];',context);
assert.equal(vm.runInContext("selectedRange('latest',999,runs).end",context),20);
assert.equal(vm.runInContext("selectedRange('all',999,runs).start",context),0);
assert.equal(vm.runInContext("selectedRange('week',1000000,runs).start",context),395200);
console.log('3 run/history range checks passed');
vm.runInContext('last='+JSON.stringify({sources:{resource:{ok:true,sample:now},host:{ok:true,sample:now},
  queue:{mode:'event_stream',ok:true,checked:now},history:{state:'ready'}},current:{resource:{
  last_stats:new Date().toISOString(),utilisation:{compute_pct:1},leases:[{id:'L1',status:'active',service_id:'host/unity-service',memory_mb:8}],queue:[],unsettled:[]}},runs:[{id:'r1',title:'last run',start:10,end:20,status:'closed',results:'recorded result',ref:'https://example.com/run'}]})+';',context);
elements.get('window').value='latest';
vm.runInContext('historyData='+JSON.stringify({events:[{id:'lease',lane:'model',at:10,title:'Unity reserved',
  detail:'not execution',service_id:'host/unity-service',metadata:{lease_id:'L1'}}],counts:{model:1},
  services:['host/unity-service'],coverage:{first:1,last:20},more:false})+';render();',context);
assert.equal(elements.get('timeline').children.length,1);
assert.ok(elements.get('providers').children.some(e=>e.textContent.includes('unity-service')));
assert.ok(elements.get('run-summary').children.some(e=>e.textContent==='recorded result'));
assert.ok(elements.get('history-status').textContent.includes('1 of 1'));
elements.get('window').value='all';
assert.equal(vm.runInContext("historyParams().get('match_counts')",context),'0');
vm.runInContext('historyData.counts=null;renderHistory()',context);
assert.ok(elements.get('history-status').textContent.includes('1 matching event loaded'));
assert.equal(elements.get('timeline').children.length,1);
elements.get('window').value='latest';
console.log('integrated DOM checks passed');

vm.runInContext("historyData.resources=['obelisk/gpu-0','slice/gpu-0'];renderFilters();",context);
elements.get('resource-filter').value='obelisk/gpu-0';
elements.get('heartbeats').checked=true;
assert.equal(vm.runInContext("historyParams().get('resource')",context),'obelisk/gpu-0');
assert.equal(vm.runInContext("historyParams().get('heartbeats')",context),'1');
assert.equal(vm.runInContext("historyParams().get('lease_events')",context),null);
elements.get('lease-events').checked=true;
assert.equal(vm.runInContext("historyParams().get('lease_events')",context),'1');
elements.get('lease-events').checked=false;
assert.ok(elements.get('resource-filter').options.some(x=>x.textContent==='obelisk/gpu-0'));
vm.runInContext('renderFilters()',context);
assert.equal(elements.get('resource-filter').value,'obelisk/gpu-0');
assert.equal(typeof elements.get('resource-filter').onchange,'function');
console.log('5 resource/heartbeat browser checks passed');

vm.runInContext('last='+JSON.stringify({sources:{
  'resource:host-a/gpu':{ok:true,sample:now},'resource:host-b/gpu':{ok:true,sample:now},
  'queue:host-a':{mode:'event_stream',ok:true,checked:now,source_id:'a',resource_ids:['host-a/gpu']},
  'queue:host-b':{mode:'event_stream',ok:true,checked:now,source_id:'b',resource_ids:['host-b/gpu']},
  history:{state:'ready'}},current:{resources:{
    a:{id:'host-a/gpu',utilisation:{memory_used_mb:1024,memory_total_mb:8192},leases:[]},
    b:{id:'host-b/gpu',utilisation:{memory_used_mb:2048,memory_total_mb:16384},leases:[{id:'exclusive',status:'active',memory_mb:null}]}},
    queues:{a:{source_id:'a',executions:{a:{resource_id:'host-a/gpu',state:'running'}}},
    b:{source_id:'b',executions:{b:{resource_id:'host-b/gpu',state:'queued'}}}}},runs:[]})+';',context);
elements.get('resource-filter').value='';
vm.runInContext('renderCurrent()',context);
assert.equal(elements.get('compute-pools').children.length,2);
assert.ok(elements.get('metrics').children[2].children.some(x=>x.textContent==='1 running / 1 queued'));
elements.get('resource-filter').value='host-b/gpu';
vm.runInContext('renderCurrent()',context);
assert.equal(elements.get('compute-pools').children.length,1);
assert.ok(elements.get('metrics').children[2].children.some(x=>x.textContent==='0 running / 1 queued'));
assert.ok(elements.get('compute-pools').children[0].children.some(x=>x.textContent==='1 lease held'));
vm.runInContext("last.sources['queue:host-b'].ok=false;renderCurrent()",context);
assert.ok(elements.get('metrics').children[2].children.some(x=>x.textContent==='Unknown'));
assert.ok(elements.get('compute-pools').children[0].children.some(x=>x.textContent.includes('coverage lost')));
console.log('6 network/filter/coverage browser checks passed');

vm.runInContext('last='+JSON.stringify({sources:{
  'resource:slice/gpu-0':{ok:true,sample:now},'resource:obelisk/gpu-0':{ok:true,sample:now},
  host:{ok:true,sample:now},'host:obelisk':{ok:true,sample:now-200},history:{state:'ready'}},current:{resources:{
    s:{id:'slice/gpu-0',utilisation:{memory_used_mb:1024,memory_total_mb:65536},leases:[]},
    o:{id:'obelisk/gpu-0',utilisation:{memory_used_mb:2048,memory_total_mb:131072},leases:[]}},
  hosts:{host:{source:'host',resource_ids:['slice/gpu-0'],pressure:'1',swap:'vm.swapusage: total = 0.00M  used = 0.00M  free = 0.00M'},
    'host:obelisk':{source:'host:obelisk',resource_ids:['obelisk/gpu-0'],pressure:'2',swap:'vm.swapusage: total = 2048.00M  used = 1536.25M  free = 511.75M'}}},runs:[]})+';',context);
elements.get('resource-filter').value='';
vm.runInContext('renderCurrent()',context);
const cards=elements.get('compute-pools').children.map(c=>c.children.map(x=>x.textContent).join(' | '));
assert.ok(cards.some(c=>c.includes('slice/gpu-0')&&c.includes('Host pressure normal · swap used 0.00M · fresh')));
assert.ok(cards.some(c=>c.includes('obelisk/gpu-0')&&c.includes('Host pressure warning · swap used 1536.25M · stale')));
assert.ok(!cards.some(c=>c.includes('slice/gpu-0')&&c.includes('warning')));
vm.runInContext("delete last.current.hosts;last.current.host={resource_ids:['slice/gpu-0'],pressure:'4',swap:''};renderCurrent()",context);
assert.ok(elements.get('compute-pools').children.map(c=>c.children.map(x=>x.textContent).join(' | ')).some(c=>c.includes('slice/gpu-0')&&c.includes('Host pressure critical · swap used unknown')));
console.log('4 per-host pressure/swap lane checks passed');

const imageJob={id:'job-0001',owner:'caller',state:'running',lease_id:'lease_shared',attempts:1,updated_at:10};
const imageState={queue_kind:'image',source_id:'images',observed_at:now,jobs:{'job-0001':imageJob,
  'job-0002':{...imageJob,id:'job-0002',state:'publishing'}},debt:{'job-0001':'lease_shared','job-0002':'lease_shared'},
  debt_claim_references:['lease_shared'],unresolved_job_ids:[],delivery:{},counts:{total:2,running:1,queued:0,admitting:0,publishing:1,
    debt_jobs:2,debt_claim_references:1,unresolved_admissions:0,pending_delivery:0,publication_reconciliation:0,unsettled_batches:1,historical_claim_references:0}};
vm.runInContext('last='+JSON.stringify({sources:{
  'queue:model':{mode:'event_stream',ok:false,checked:now,source_id:'model',resource_ids:['host/gpu'],queue_kind:'model'},
  'queue:images':{mode:'event_stream',ok:true,checked:now,source_id:'images',resource_ids:['host/gpu'],service_id:'host/image-service',queue_kind:'image'}},
  current:{resources:{a:{id:'host/gpu',leases:[]}},queues:{images:imageState,
    model:{source_id:'model',executions:{old:{state:'running',resource_id:'host/gpu'}}}}},runs:[]})+';',context);
elements.get('resource-filter').value='';
vm.runInContext('renderCurrent()',context);
assert.ok(elements.get('metrics').children[2].children.some(x=>x.textContent==='Unknown'));
assert.ok(elements.get('metrics').children[4].children.some(x=>x.textContent==='1 running / 0 waiting'));
assert.ok(elements.get('metrics').children[4].children.some(x=>x.textContent.includes('1 distinct store-debt refs')));
const imageText=elements.get('image-jobs').children.flatMap(x=>[x.textContent,...x.children.map(y=>y.textContent)]).join('|');
assert.ok(imageText.includes('2 debt jobs → 1 distinct claim refs'));
assert.ok(imageText.includes('HTTP validation refusals may never enter the store'));
vm.runInContext("last.sources['queue:images'].ok=false;renderCurrent()",context);
assert.ok(elements.get('metrics').children[4].children.some(x=>x.textContent==='Unknown'));
assert.ok(elements.get('image-jobs').children.some(x=>x.children.some(y=>y.textContent==='Current image state unknown · prior snapshot retained')));
elements.get('resource-filter').value='another-host/gpu';
vm.runInContext('renderCurrent()',context);
assert.ok(elements.get('metrics').children[4].children.some(x=>x.textContent==='Unknown'));
assert.ok(elements.get('metrics').children[4].children.some(x=>x.textContent==='No image-store coverage for this selection'));
console.log('8 independent image/inference/debt/coverage browser checks passed');

// Resource detail includes both active and queued leases. Only explicit active
// rows reserve memory; a missing registry read must not display current zeros.
vm.runInContext('last='+JSON.stringify({sources:{'resource:host/gpu':{ok:true,checked:now,sample:now}},
  current:{resources:{a:{id:'host/gpu',leases:[{id:'text',status:'active',service_id:'host/model-service'},
    {id:'image',status:'queued',service_id:'host/image-service'}],queue:[{id:'image',service_id:'host/image-service'}],
    unknown_leases:[{id:'unclassified'}],unsettled:[]}}},runs:[]})+';',context);
elements.get('resource-filter').value='';vm.runInContext('renderCurrent()',context);
assert.ok(elements.get('metrics').children[3].children.some(x=>x.textContent==='1 active / 1 waiting'));
assert.ok(elements.get('metrics').children[3].children.some(x=>x.textContent.includes('1 unknown-status')));
assert.equal(elements.get('providers').children.filter(x=>x.textContent.includes('image-service')).length,1);
vm.runInContext("last.sources['resource:host/gpu'].ok=false;renderCurrent()",context);
assert.ok(elements.get('metrics').children[3].children.some(x=>x.textContent==='Unknown'));
assert.ok(elements.get('providers').children.some(x=>x.textContent.includes('Last observed; current unknown')));
vm.runInContext("last.sources['resource:host/gpu'].ok=true;last.sources['resource:host/gpu'].checked=Date.now()/1000-61;renderCurrent()",context);
assert.ok(elements.get('metrics').children[3].children.some(x=>x.textContent==='Unknown'));
console.log('6 registry mixed-status/dedup/coverage browser checks passed');

const timeline=elements.get('timeline');
const currentChildren=timeline.children;
vm.runInContext('acceptState({...last,history_revision:999})',context);
assert.equal(timeline.children,currentChildren,'live SSE leaves rendered history alone');
assert.equal(timeline.children.length,1);

// Lease labels come from the registry, while the journal supplies each caller's offering.
const wallContext=vm.createContext({AbortSignal,
  document:{createElement:element,getElementById(){return {...element(),addEventListener(){}}}},
  fetch:async()=>({status:401}),setInterval(){}
});
vm.runInContext(fs.readFileSync(__dirname+'/wall.js','utf8'),wallContext);
for(const model of ['demo:lane-a','demo:lane-b','demo:bf16']){
  assert.equal(vm.runInContext('who('+JSON.stringify({service_id:'device/service',model,memory_mb:61440})+')',wallContext),
    'device/service · '+model);
}
assert.equal(vm.runInContext("who({service_id:'device/service',memory_mb:61440})",wallContext),'device/service');

vm.runInContext("evals={lanes:[{label:'retrieval',measurements:[{arm:'q4',correct_rows:96}]}]};renderEvals()",wallContext);

vm.runInContext("state={now:100,sources:{'queue:q':{queue_kind:'model',resource_ids:['gpu'],source_id:'q',ok:true,checked:99}},current:{queues:{q:{executions:{}}}}}",wallContext);
assert.equal(vm.runInContext("executionsFor('gpu').length",wallContext),0);
assert.equal(vm.runInContext("state.now=190;executionsFor('gpu')",wallContext),null);
assert.equal(vm.runInContext("executionsFor('other')",wallContext),null);

// A model-service reader source sits beside the journal on one device: its turns show with the lease, journal rows are unchanged.
vm.runInContext("state="+JSON.stringify({now:1000,sources:{
  'queue:old':{queue_kind:'model',resource_ids:['gpu'],source_id:'old',ok:true,checked:999},
  'queue:new':{queue_kind:'model',reader:'model-service-reader',mode:'poll',resource_ids:['gpu'],source_id:'new',ok:true,checked:990},
  'resource:gpu':{ok:true,checked:999}},
  current:{resources:{gpu:{id:'gpu',last_stats:new Date(995000).toISOString(),utilisation:{},
    leases:[{id:'L1',status:'active',service_id:'host/model-service-next',exclusive:true,granted_at:new Date(400000).toISOString()}],queue:[],unsettled:[]}},
  queues:{old:{executions:{e1:{state:'running',owner:'caller-a',model:'demo:lane-a',resource_id:'gpu'}}},
    new:{executions:{
      'turn-7':{state:'running',owner:'seat-a',model:'demo:lane-b',resource_id:'gpu',turn:7,calls:12,calls_seen:12,delivered:11,purpose:'compaction',lease_id:'lease_abcdef',latest_accepted:940},
      'turn-8':{state:'queued',owner:'seat-b',model:'demo:lane-b',resource_id:'gpu',turn:8,calls:1,calls_seen:1,delivered:0,purpose:'foreground',latest_accepted:970},
      'turn-9':{state:'held',owner:'seat-c',model:'demo:lane-b',resource_id:'gpu',turn:9,calls:40,calls_seen:3,delivered:3,purpose:'foreground',lease_id:'lease_abcdef',latest_accepted:880},
      'turn-10':{state:'uncertain',owner:'seat-d',model:'demo:lane-b',resource_id:'gpu',turn:10,calls:1,calls_seen:1,delivered:0}}}}}})+";Date.now=()=>1000000;",wallContext);
assert.equal(vm.runInContext("executionsFor('gpu').length",wallContext),5);
const wallText=tree=>[tree.textContent||'',...(tree.children||[]).map(wallText)].join('\n');
const wallBox={...element(),addEventListener(){}};
wallContext.document.getElementById=()=>wallBox;
vm.runInContext('renderDevices()',wallContext);
const shown=wallText(wallBox);
assert.ok(shown.includes('2 running · 1 queued'));
assert.ok(shown.includes('host/model-service-next · whole device'));
assert.ok(shown.includes('▶ caller-a · demo:lane-a\nrunning\n'));
assert.ok(shown.includes('▶ seat-a · demo:lane-b · turn 7 · 12 calls · 11 delivered · compaction · lease abcdef\nrunning · last call 60s'));
assert.ok(shown.includes('⏸ seat-c · demo:lane-b · turn 9 · 40 calls · 3 of last 3 delivered · lease abcdef\nbetween calls · last call 2m'));
assert.ok(shown.includes('⏸ seat-d · demo:lane-b · turn 10 · 1 call · 0 delivered\nstate unknown'));
assert.ok(shown.includes('calls waiting: seat-b · demo:lane-b'));
vm.runInContext("state.sources['queue:new'].ok=false;renderDevices()",wallContext);
assert.ok(wallText(wallBox).includes('unknown · journal unavailable'));
assert.ok(!wallText(wallBox).includes('seat-a'));
console.log('10 model-service reader wall checks passed');

// A short benchmark can carry a score without a provider prefill measurement.
const evalContext = vm.createContext({
  document: {createElement: element, querySelector() {return {...element(), addEventListener(){}}}},
  fetch: async () => ({status:401}), setTimeout(){}
});
vm.runInContext(fs.readFileSync(__dirname+'/evals.js','utf8'),evalContext);
const partial = vm.runInContext("card({host:'host',label:'benchmark',run_type:'short-benchmark',measurements:[{input_tokens:12,restored_tokens:0,prefill_seconds:null,wall_seconds:3,correct_rows:96}]})",evalContext);
assert.ok(partial.children.some(c => c.textContent.includes('prefill time unavailable · 3.00 s total · 96 correct rows')));

vm.runInContext(`last.current.resources = {a:{id:'host-a/gpu',device_id:'A'},b:{id:'host-b/gpu',device_id:'B'}};
  historyData.resources=[]; $('history-layout').value='devices'; $('resource-filter').value='';
  renderTimeline([{at:120,lane:'model',title:'B at 120',metadata:{resource_id:'host-b/gpu'}},
    {at:60,lane:'plane',title:'A at 60',metadata:{resource_id:'host-a/gpu'}},
    {at:60,lane:'agent',title:'unjoined',metadata:{}}])`,context);
assert.deepEqual(elements.get('column-heads').children.map(e=>e.textContent),['A','B']);
assert.deepEqual(timeline.children.map(row=>row.children.map(cell=>cell.children.length)),[[0,1],[1,0]]);
assert.match(elements.get('history-status').textContent,/1 loaded events have no registered device mapping/);

vm.runInContext(`last.current.resources.b.leases=[{status:'active',exclusive:true}];
  last.sources['resource:host-b/gpu']={ok:true,checked:Date.now()/1000};
  renderTimeline([])`,context);
assert.match(elements.get('column-heads').children[1].children[0].textContent,/Now · 1 lease held/);
// Derived states on the wall: an active holder reads plain, a silent one is marked, unknown is said.
const waitRow={kind:'waiting_behind_turn',resource_id:'obelisk-services/gpu-0',waiting:13,longest_wait_s:6600,
  waiting_owners:{'hermes-producer':5,'hermes-creative':3},held_by:'turn',
  holders:[{owner:'hermes-deepseek',model:'ds41',state:'running',open_s:6660,last_call_s:60}]};
wallContext.A=waitRow;
assert.deepEqual([...vm.runInContext('attentionText({...A,level:"info"})',wallContext)],
  ['Obelisk · 13 waiting, longest 2h · hermes-producer ×5, hermes-creative ×3','held by hermes-deepseek · ds41 · open 2h · this call running 60s']);
assert.match(vm.runInContext('attentionText({...A,level:"attention",holders:[]})[1]',wallContext),/nothing visible is holding the device/);
assert.match(vm.runInContext('attentionText({...A,holders:[{...A.holders[0],state:"held"}]})[1]',wallContext),/open 2h · between calls · last call 60s ago$/);
assert.match(vm.runInContext('attentionText({...A,holders:[{...A.holders[0],open_at_least:true}]})[1]',wallContext),/open at least 2h/);
assert.equal(vm.runInContext('attentionText({kind:"turns_ending_in_error",seat:"producer",thread:"thread-2615",count:5,last_error_s:7200})',wallContext).join(' · '),
  'producer@2615 · 5 turns in a row ended in error, last 2h ago');
vm.runInContext('state.attention={states:[{...A,level:"attention"}],judged:{queues_unknown:["queue:slice-next"],rails_unknown:[]}};renderAttention()',wallContext);
const att=vm.runInContext("document.getElementById('attention')",wallContext);
assert.equal(att.hidden,false);
assert.equal(att.children.length,2);
assert.equal(att.children[0].children[0].className,'warn');
assert.match(wallText(att.children[1]),/queue:slice-next · source not fresh, so nothing is claimed/);
vm.runInContext('state.attention={states:[],judged:{queues_unknown:[],rails_unknown:[]}};renderAttention()',wallContext);
assert.equal(att.hidden,true);
assert.match(vm.runInContext('attentionText({...A,level:"info",holders:[]})[1]',wallContext),/lists calls, not held turns/);
assert.deepEqual([...vm.runInContext('attentionText({kind:"call_uncertain",resource_id:"claude-services-slice/gpu-0",service_id:"s/model-service",call:"d8ddb39151ff",owner:"claude-producer",model:"whisper",uncertain_s:21600,queued_behind:9,queued_owners:{"claude-producer":7,"samclaude-admin":2}})',wallContext)],
  ["Slice · call uncertain for 6h · claude-producer · whisper","s/model-service can't confirm it ended · 9 queued in that service · claude-producer ×7, samclaude-admin ×2 · call d8ddb391"]);
vm.runInContext('state.attention={states:[],judged:{queues_unknown:[],rails_unknown:[],queued_without_time:{"s/model-service":3}}};renderAttention()',wallContext);
assert.equal(att.hidden,false);   // queued calls with no time are said, not dropped
assert.match(wallText(att.children[0]),/Queued, wait unknown\n[\s\S]*s\/model-service ×3/);
vm.runInContext('state.attention={states:[],judged:{queues_unknown:[],rails_unknown:[],queues_incomplete:{"queue:host":{calls:504,turns:504,images:2}}}};renderAttention()',wallContext);
assert.equal(att.hidden,false);   // a reader that left open calls out is said, not shown as clean
assert.match(wallText(att.children[0]),/Incomplete read\n[\s\S]*queue:host · not shown by its reader: 504 open calls · 504 turn summaries · 2 open image jobs/);
assert.doesNotMatch(wallText(att.children[0]),/1008|1010/);   // units are never added
console.log('17 wall derived-state checks passed');
