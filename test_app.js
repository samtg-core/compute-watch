// Exercise the shipped browser freshness function, not a reimplemented rule.
const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const elements=new Map();
function element(tag='div'){return{tag,children:[],value:'',checked:false,
  get options(){return this.children.filter(e=>e.tag==='option')},
  append(...items){this.children.push(...items)},replaceChildren(...items){this.children=items},
  click(){},set innerHTML(value){throw Error('Do not inject HTML')}}}
const context=vm.createContext({console,URLSearchParams,Date,JSON,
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
  last_stats:new Date().toISOString(),utilisation:{compute_pct:1},leases:[{id:'L1',service_id:'host/unity-service',memory_mb:8}],queue:[],unsettled:[]}},runs:[{id:'r1',title:'last run',start:10,end:20,status:'closed',results:'recorded result',ref:'https://example.com/run'}]})+';',context);
elements.get('window').value='latest';
vm.runInContext('historyData='+JSON.stringify({events:[{id:'lease',lane:'model',at:10,title:'Unity reserved',
  detail:'not execution',service_id:'host/unity-service',metadata:{lease_id:'L1'}}],counts:{model:1},
  services:['host/unity-service'],coverage:{first:1,last:20},more:false})+';render();',context);
assert.equal(elements.get('timeline').children.length,1);
assert.ok(elements.get('providers').children.some(e=>e.textContent.includes('unity-service')));
assert.ok(elements.get('run-summary').children.some(e=>e.textContent==='recorded result'));
assert.ok(elements.get('history-status').textContent.includes('1 of 1'));
console.log('4 integrated DOM checks passed');

vm.runInContext("historyData.resources=['obelisk/gpu-0','slice/gpu-0'];renderFilters();",context);
elements.get('resource-filter').value='obelisk/gpu-0';
elements.get('heartbeats').checked=true;
assert.equal(vm.runInContext("historyParams().get('resource')",context),'obelisk/gpu-0');
assert.equal(vm.runInContext("historyParams().get('heartbeats')",context),'1');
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
    b:{id:'host-b/gpu',utilisation:{memory_used_mb:2048,memory_total_mb:16384},leases:[]}},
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
