const vm = require('node:vm'), fs = require('node:fs'), assert = require('node:assert/strict');
const element = () => ({children: [], append(...c){this.children.push(...c)}, addEventListener(){}, replaceChildren(){}});
const ctx = vm.createContext({document:{querySelector:element, createElement:element},fetch:async()=>({status:401}), setTimeout(){}});
vm.runInContext(fs.readFileSync(__dirname + '/evals.js','utf8'),ctx);
const text = row => ctx.card({host:'host',label:'test',run_type:'provider-control',...row}).children.map(x=>x.textContent).join(' ');
assert.match(text({state:'decode',generated:127,decode_tps:9.99}),/127 generated · 9.99 output tok/);
assert.doesNotMatch(text({state:'stale'}),/released|Exact answer|0 tokens/);
assert.match(text({state:'released',receipt:'a'.repeat(64),exact:false}),/Answer mismatch · lease released/);

const raw=text({measurement:'throughput',state:'released',throughput_receipt:'d'.repeat(64),
  prompt_tokens:4096,generated:256,prefill_tps:20.1,decode_tps:11.0});
assert.match(raw,/Raw speed · released/);
assert.match(raw,/256 generated · 11 output tok/);
assert.match(raw,/No answer graded · lease released · receipt d{12}/);
assert.doesNotMatch(raw,/Exact answer|Answer mismatch/);
assert.doesNotMatch(text({measurement:'throughput',state:'running'}),/lease released|Exact answer|Answer mismatch/);
