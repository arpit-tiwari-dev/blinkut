import http from 'k6/http';
import { sleep, fail } from 'k6';
import { Rate } from 'k6/metrics';
import exec from 'k6/execution';

const url=__ENV.BASE_URL || 'http://gateway:8080/api';
const bad=new Rate('bad_catalog');
export const options={
  vus:Number(__ENV.VUS||50), duration:__ENV.DURATION||'15s',
  thresholds:{bad_catalog:['rate==0']},
  summaryTrendStats:['avg','p(50)','p(95)','p(99)','max']
};
export function setup(){
 const store='catalog-'+Date.now();
 const seed=http.post(url+'/eval/setup',JSON.stringify({store_id:store,product_id:'sku',stock:100,users:500}),{headers:{'Content-Type':'application/json'}});
 if(seed.status!==200)fail(seed.body);
 const tokens=seed.json().users.map(u=>u.token);
 const path=url+'/stores/'+store+'/products';
 for(let i=0;i<40;i++){
   const r=http.get(path,{headers:{Authorization:'Bearer '+tokens[0]}});
   if(r.status===200&&r.json().products.length===1)return {path,tokens};
   sleep(0.1);
 }
 fail('catalog projection timed out');
}
export default function({path,tokens}){
 const token=tokens[exec.scenario.iterationInTest%tokens.length];
 const r=http.get(path,{headers:{Authorization:'Bearer '+token}});
 bad.add(r.status!==200||r.json().products[0]?.available!==100);
}
export function handleSummary({metrics:m}){
 const report=JSON.stringify({requests:m.http_reqs.values.count,rps:m.http_reqs.values.rate,
 latency_ms:m.http_req_duration.values,error_rate:m.bad_catalog.values.rate},null,2)+'\n';
 return {stdout:report,'/reports/catalog.json':report};
}
