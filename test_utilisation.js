// Exercise the shipped utilisation page script: window choice, wording and drawing.
const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const elements=new Map();
function element(tag='div'){return{tag,children:[],attrs:{},value:'',hidden:false,textContent:'',className:'',
  get options(){return this.children.filter(e=>e.tag==='option')},
  append(...items){this.children.push(...items)},prepend(...items){this.children.unshift(...items)},replaceChildren(...items){this.children=items},
  setAttribute(k,v){this.attrs[k]=String(v)},addEventListener(){},
  set innerHTML(value){throw Error('Do not inject HTML')}}}
const document={createElement:element,createElementNS:(_,tag)=>element(tag),
  getElementById(id){if(!elements.has(id))elements.set(id,element());return elements.get(id)}};
const context=vm.createContext({console,Date,JSON,Math,Number,Set,AbortSignal,document,
  fetch:async()=>({status:401}),setInterval(){}});
vm.runInContext(fs.readFileSync(__dirname+'/utilisation.js','utf8'),context);
const run=code=>vm.runInContext(code,context);
const same=(code,want)=>assert.equal(run('JSON.stringify('+code+')'),JSON.stringify(want));

// Windows. 2026-12-25 10:00 local; the night that ended at 08:00 today is the last one.
const at=(h,d=25)=>new Date(2026,11,d,h,0,0).getTime()/1000;
context.T={ten:at(10),three:at(3),eight:at(8),six:at(18,24),prevEight:at(8,24)};
same('windowFor("night",T.ten,null)',{start:at(18,24),end:at(8)});
same('windowFor("night",T.three,null)',{start:at(18,24),end:at(8)});  // the night in progress
same('windowFor("night",T.ten,T.prevEight)',{start:at(18,23),end:at(8,24)});  // stepped back one night
same('windowFor("6",T.ten,null)',{start:at(4),end:at(10)});
// Earlier and Later on a night move a whole day; other windows move by their own length.
context.N={start:at(18,24),end:at(8)};
assert.equal(run('stepped("night",N,-1,T.ten)'),at(8,24));
assert.equal(run('stepped("night",{start:0,end:T.prevEight},1,T.ten)'),at(8));
assert.equal(run('stepped("night",N,1,T.ten)'),null);                  // tomorrow night hasn't started
assert.equal(run('stepped("6",{start:T.ten-6*3600,end:T.ten-1},-1,T.ten)'),at(10)-1-(6*3600-1));
assert.equal(run('stepped("6",{start:T.ten-6*3600,end:T.ten},1,T.ten)'),null);
console.log('9 window and step checks passed');

const range={start:at(0),end:at(4),bucket_seconds:3600,buckets:4,now:at(4)};
context.R={resource_id:'obelisk-services/gpu-0',memory_total_mb:null,reserved:[1024,0,0,0],unknown:[0,2048,0,0],
  waiting:[0,1,0,0],reporting:[1,1,0,1],services:{'host/model-service':[1024,0,0,0]},spans:[],spans_omitted:0};
context.RANGE=range;context.OBS=[true,true,true,false];
assert.match(run('bucketText(R,0,RANGE,OBS,"")'),/host\/model-service 1\.0 GB$/);
assert.match(run('bucketText(R,1,RANGE,OBS,"")'),/2\.0 GB lease end not observed · 1 waiting$/);
assert.match(run('bucketText(R,2,RANGE,OBS,"")'),/host not reporting$/);
assert.match(run('bucketText(R,3,RANGE,OBS,"")'),/not observed$/);   // never "no lease held"
assert.match(run('bucketText({...R,reporting:[1,1,1,1]},2,RANGE,OBS,"")'),/no lease held$/);
assert.equal(run('scaleFor(R)'),2048);                                 // unknown device memory: scale to the peak
assert.equal(run('scaleFor({...R,memory_total_mb:8192})'),8192);
assert.equal(run('name(R)'),'Obelisk');
// Colours: stable by name, distinct within a track, the smallest lanes share one.
context.M={services:Object.fromEntries(Array.from({length:10},(_,n)=>['host/lane-'+n,[10-n]]))};
const map=JSON.parse(run('JSON.stringify(colours(M))'));
assert.equal(new Set(Object.values(map).slice(0,7)).size,7);
assert.deepEqual(['host/lane-7','host/lane-8','host/lane-9'].map(s=>map[s]),[7,7,7]);
assert.equal(run('colours({services:{"host/lane-0":[1]}})["host/lane-0"]'),run('hue("host/lane-0")'));  // alone, a lane has its own hue
assert.equal(run('colours({services:{"host/lane-0":[1],"other/x":[9]}})["other/x"]'),run('hue("other/x")'));
console.log('12 wording, scale and colour checks passed');

run('data='+JSON.stringify({range,observed:[true,true,true,false],future:[false,false,false,false],
  resources:[{...context.R,device_id:'obelisk',registry_fresh:true,
    spans:[{lease_id:'lease_abcdef123456',service_id:'host/model-service',holder:null,model:'text',memory_mb:1024,
            queued:null,start:at(0),end:at(1),seen:at(1),state:'released',open:false}]}]})+';chosen="obelisk-services/gpu-0";render();');
const tracks=elements.get('tracks').children;
assert.equal(tracks.length,1);
const groups=tracks[0].children[1].children.filter(e=>e.tag==='g');
assert.equal(groups.length,4);
assert.ok(groups[3].children.some(e=>e.attrs.class==='gap'));          // the unobserved bucket is hatched
assert.ok(!groups[3].children.some(e=>/^s\d$/.test(e.attrs.class)));   // and draws no reservation
assert.ok(groups[0].children.some(e=>/^s[0-6]$/.test(e.attrs.class)));
assert.match(elements.get('status').textContent,/60 min of this window not observed/);
assert.match(tracks[0].children[0].children[0].textContent,/a lease held 33% of observed time · peak 1\.0 GB · device memory unknown/);
const detail=elements.get('detail');
assert.equal(detail.hidden,false);
assert.equal(detail.children[1].children[0].textContent,'host/model-service');
console.log('7 track and lane drawing checks passed');
