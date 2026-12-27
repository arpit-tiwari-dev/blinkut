import http from 'k6/http';
import { Counter, Rate } from 'k6/metrics';
import { sleep, fail } from 'k6';
import exec from 'k6/execution';

const url = __ENV.BASE_URL || 'http://gateway:8080/api';
const stock = Number(__ENV.STOCK || 100);
const users = Number(__ENV.USERS || 500);
const mixed = __ENV.MIXED === 'true';
const sold = new Counter('accepted_units');
const errors = new Rate('unexpected');
const shed = new Counter('shed');
const conflict = new Counter('sold_out');
const confirmed = new Counter('confirmed');
const ramp = __ENV.RAMP === 'true';
export const options = {
  scenarios: { sale: ramp ? {
    executor:'ramping-arrival-rate',startRate:100,timeUnit:'1s',preAllocatedVUs:250,maxVUs:1000,
    stages:[1000,3000,5000].map(target=>({target,duration:'20s'}))
  } : {executor:'shared-iterations',vus:Number(__ENV.VUS||50),iterations:users,maxDuration:'3m'} },
  thresholds:{accepted_units:['count<='+stock,'count>0'],unexpected:['rate==0'],confirmed:['count>0']},
  summaryTrendStats:['avg','p(50)','p(95)','p(99)','max']
};
const base={'Content-Type':'application/json'};
function post(path,body,headers=base){
 return http.post(url+path,JSON.stringify(body),{headers,responseCallback:http.expectedStatuses(200,409,429)});
}
export function setup(){
 const seed={store_id:'hot-'+Date.now(),product_id:'sku'};
 const r=post('/eval/setup',{...seed,stock,users});
 if(r.status!==200)fail(r.body);
 console.log(JSON.stringify(seed));
 return {seed,tokens:r.json().users.map(u=>u.token)};
}
export default function(data){
 const i=exec.scenario.iterationInTest;
 const headers={...base,Authorization:'Bearer '+data.tokens[i%users]};
 if(mixed && i%10!==0){
   const r=http.get(url+'/stores/'+data.seed.store_id+'/products',{headers});
   errors.add(r.status!==200);return;
 }
 const r=post('/cart/reserve',{...data.seed,qty:1},headers);
 errors.add(![200,409,429].includes(r.status));
 if(r.status===409){conflict.add(1);return}
 if(r.status===429){shed.add(1);errors.add(!r.headers['Retry-After']);return}
 if(r.status!==200)return;
 sold.add(1);
 const id=r.json().reservation_id;
 const o=post('/checkout',{reservation_id:id},{...headers,'Idempotency-Key':id});
 errors.add(o.status!==200);
 if(o.status!==200)return;
 for(let j=0;j<50;j++){
  sleep(0.4);
  const q=http.get(url+'/orders/'+o.json().id,{headers,tags:{name:'order'}});
  errors.add(q.status!==200);
  if(q.status===200 && q.json().status==='CONFIRMED'){confirmed.add(1);return}
 }
 errors.add(true);
}
export function handleSummary(data){
 const m=data.metrics, value=(k,f='count')=>m[k]?m[k].values[f]:0;
 const summary={stock,requests:value('http_reqs'),rps:value('http_reqs','rate'),latency_ms:m.http_req_duration.values,error_rate:value('http_req_failed','rate'),unexpected:value('unexpected','rate'),accepted:value('accepted_units'),confirmed:value('confirmed'),sold_out:value('sold_out'),shed:value('shed'),oversell:Math.max(0,value('accepted_units')-stock),dropped:value('dropped_iterations')};
 const json=JSON.stringify(summary,null,2)+'\n';
 return {stdout:json,['/reports/'+(__ENV.REPORT||'local')+'.json']:json};
}
