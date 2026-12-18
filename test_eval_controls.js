const vm = require('node:vm'), fs = require('node:fs'), assert = require('node:assert/strict');
const element = () => ({children: [], append(...c){this.children.push(...c)}, addEventListener(){}, replaceChildren(){}});
const ctx = vm.createContext({document:{querySelector:element, createElement:element},fetch:async()=>({status:401}), setTimeout(){}});
vm.runInContext(fs.readFileSync(__dirname + '/evals.js','utf8'),ctx);
const text = row => ctx.card({host:'host',label:'test',run_type:'provider-control',...row}).children.map(x=>x.textContent).join(' ');
assert.match(text({state:'decode',generated:127,decode_tps:9.99}),/127 generated · 9.99 output tok/);
assert.doesNotMatch(text({state:'stale'}),/released|Exact answer|0 tokens/);
assert.match(text({state:'released',receipt:'a'.repeat(64),exact:false}),/Answer mismatch · lease released/);
