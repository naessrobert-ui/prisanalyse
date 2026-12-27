/* Node regression tests: node tests/test_nedbor_sammenligning.cjs */
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const include = fs.readFileSync(path.join(__dirname,'../templates/ver/nedbor_sammenligning.html'),'utf8');
let toggle;
const context = {window:{}, document:{addEventListener(event,fn,capture){if(event==='toggle'&&capture)toggle=fn;}}};
vm.runInNewContext(include.split('<script>')[1].split('</script>')[0],context);
const {buildRainComparison:build, renderRainComparison:render}=context.window;
const place={tz:'Europe/Oslo'};
function payload(values,run='2026-12-26T23:00:00Z') {
  return {reference_run:run,generated_at:'2026-12-27T04:23:00+01:00',
    observed:{today:8.8, station:'Bergen - Florida'},
    today:values.map((v,i)=>({time:'2026-12-27T0'+i+':00:00+01:00',past:true,
      obs_rain:v[0],ref_rain:v[1],g_rain:v[2]}))};
}
const full=payload([[1.2,1,1.2],[2,1,1],[4.6,2,3],[1,1,.5]]);
let x=build(full);
assert.equal(x.matched,4);
assert.equal(x.measured,8.8);
assert.equal(x.forecast,5);
assert.equal(x.delta,3.8);
assert.equal(x.percent,76);
assert.equal(x.google,5.7);
assert.equal(x.complete,true);
let html=render(full,place);
assert.match(html,/Yr varslet 5,0 mm til kl\. 04:00/);
assert.match(html,/3,8 mm mer enn varslet/);
assert.match(html,/role="img"/);
assert.match(html,/^<details class="raincmp">/);
assert.doesNotMatch(html,/^<details class="raincmp" open>/);
toggle({target:{isConnected:true,classList:{contains:s=>s==='raincmp'},open:true}});
assert.match(render(full,place),/^<details class="raincmp" open>/);
toggle({target:{isConnected:true,classList:{contains:s=>s==='raincmp'},open:false}});
assert.doesNotMatch(render(full,place),/^<details class="raincmp" open>/);
const partial=payload([[1.2,1],[null,1],[4.6,null],[1,0]]);
x=build(partial);
assert.equal(x.matched,2);
assert.equal(x.measured,2.2);
assert.equal(x.forecast,1);
assert.equal(x.complete,false);
assert.equal(x.google,null);
html=render(partial,place);
assert.match(html,/2\/4 t/);
assert.match(html,/2,2 mm målt mot 1,0 mm varslet/);
assert.match(html,/class="rc-gap"/);
assert.match(html,/Mangler/);
x=build(payload([[0,0],[0,0],[0,0],[0,0]]));
assert.equal(x.complete,true);
assert.equal(x.delta,0);
assert.equal(x.percent,null);
assert.match(render(payload([[0,0],[0,0],[0,0],[0,0]]),place),/som varslet/);
x=build(payload([[1,1],[2,1],[3,2],[4,2]],'2026-12-27T01:00:00+01:00'));
assert.equal(x.matched,3);
assert.equal(x.measured,9);
assert.equal(x.hours[0].reference,null);
x=build(payload([[1,1],[2,1],[3,2],[4,2]],null));
assert.equal(x.matched,0);
assert.match(render(payload([[1,1],[2,1]],null),place),/Ingen sammenlignbare/);
const extra=payload([[1,1],[2,1],[3,2],[4,2],[99,99]]);
x=build(extra);
assert.equal(x.hours.length,4); // 04:00 interval has not finished.
const dup=payload([[1,1],[2,1],[3,2],[4,2]]);
dup.today.push({...dup.today[2],obs_rain:99});
x=build(dup);
assert.equal(x.hours.length,4);
assert.equal(x.matched,3);
assert.equal(x.hours[2].observed,null);
const hostile=payload([[0,0],[0,0],[0,0],[0,0]]);
hostile.observed.station='<img src=x onerror=alert(1)>';
assert.doesNotMatch(render(hostile,place),/<img src=x/);
assert.match(render(hostile,place),/&lt;img/);
console.log('Rain comparison: full, partial, dry, retrospective run, missing, incomplete hour, duplicate, escaped label and open-state OK.');
