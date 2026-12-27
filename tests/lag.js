import http from 'k6/http';
import {Trend,Rate} from 'k6/metrics';
import {sleep,fail} from 'k6';
import exec from 'k6/execution';

const api=__ENV.BASE_URL||'http://gateway:8080/api';
const lag=new Trend('visibility_ms',true);
const bad=new Rate('failed_probe');
export const options={vus:10,iterations:100,thresholds:{visibility_ms:['p(95)<2000'],failed_probe:['rate==0']}};
export function setup(){return Date.now()}
export default function(run){
 const fixture={store_id:'lag-'+run+'-'+exec.scenario.iterationInTest,product_id:'p'};
 const seed=http.post(api+'/eval/setup',JSON.stringify({...fixture,stock:3,users:1}),{headers:{'Content-Type':'application/json'}});
 if(seed.status!==200){bad.add(true);fail('setup')}
 const headers={Authorization:'Bearer '+seed.json().users[0].token,'Content-Type':'application/json'};
 const res=http.post(api+'/cart/reserve',JSON.stringify({...fixture,qty:1}),{headers});
 if(res.status!==200){bad.add(true);fail('reserve')}
 const start=Date.now();
 while(Date.now()-start<10000){
  const r=http.get(api+'/stores/'+fixture.store_id+'/products',{headers,tags:{name:'catalog'}});
  if(r.status===200 && r.json().products[0]?.available===2){
   lag.add(Date.now()-start);bad.add(false);return;
  }
  sleep(0.05);
 }
 bad.add(true);
}
export function handleSummary({metrics:m}){
 const body=JSON.stringify({visibility_ms:m.visibility_ms?.values,failed:m.failed_probe.values},null,2)+'\n';
 return {stdout:body,'/reports/lag.json':body}
}
