import http from 'k6/http';
import exec from 'k6/execution';
export const options={scenarios:{seed:{executor:'shared-iterations',vus:10,iterations:10000,maxDuration:'20m'}},thresholds:{http_req_failed:['rate==0']}};
export default function(){
 const i=exec.scenario.iterationInTest;
 http.post((__ENV.BASE_URL||'http://gateway:8080/api')+'/eval/setup',JSON.stringify({
   store_id:'store-'+Math.floor(i/20),product_id:'sku-'+i%20,stock:5,users:1
 }),{headers:{'Content-Type':'application/json'}});
}
