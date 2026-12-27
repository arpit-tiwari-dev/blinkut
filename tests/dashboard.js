async page => {
  await page.setViewportSize({width:1760,height:1450});
  const res=await page.request.post('http://127.0.0.1:3000/login',{data:{user:'admin',password:'admin'}});
  if(!res.ok()) throw Error('Local demo login failed');
  await page.goto('http://127.0.0.1:3000/d/blinkut?from=now-20m&to=now&refresh=1m&kiosk&theme=dark');
  await page.getByText('Gateway requests per second',{exact:true}).first().waitFor({timeout:45000});
  await page.locator('canvas').nth(7).waitFor({state:'attached',timeout:90000});
  await page.waitForTimeout(5000);
  await page.screenshot({path:'reports/dashboard.png'});
  return {title:await page.title(),plots:await page.locator('canvas').count(),empty:await page.getByText('No data',{exact:true}).count()};
}
