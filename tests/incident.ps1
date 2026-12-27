$ErrorActionPreference='Stop'
# Inject a checkout failure by pausing only the inventory service after
# reservation. All holds are retried using their original idempotency keys.
$api='http://127.0.0.1:8080/api'
$store=[guid]::NewGuid().ToString()
function Send-TestRequest($path,$body) {
    Invoke-RestMethod "$api/$path" -Headers $headers -ContentType application/json -Method Post -Body ($body|ConvertTo-Json -Compress) -TimeoutSec 12
}
$headers=@{}
$seed=Send-TestRequest 'eval/setup' @{store_id=$store;product_id='incident';users=1;stock=3}
$headers=@{Authorization="Bearer $($seed.users[0].token)"}
$holds=@(1..3 | ForEach-Object {Send-TestRequest 'cart/reserve' @{store_id=$store;product_id='incident';qty=1}})
$codes=@()
try {
    docker compose pause inventory
    if ($LASTEXITCODE) {throw 'Cannot pause inventory'}
    foreach ($hold in $holds) {
        $headers['Idempotency-Key']=$hold.reservation_id
        $headers['X-Correlation-ID']="incident-$($hold.reservation_id)"
        try {$null=Send-TestRequest checkout $hold} catch {
            $codes+=[int]$_.Exception.Response.StatusCode
        }
    }
} finally {docker compose unpause inventory}
$confirmed=0
foreach ($hold in $holds) {
    $headers['Idempotency-Key']=$hold.reservation_id
    $headers['X-Correlation-ID']="retry-$($hold.reservation_id)"
    $order=Send-TestRequest checkout $hold
    for ($i=0;$i -lt 40;$i++){
        Start-Sleep -Milliseconds 300
        if ((Invoke-RestMethod "$api/orders/$($order.id)" -Headers $headers).status -eq 'CONFIRMED'){$confirmed++;break}
    }
}
# Allow Prometheus two scrapes and Loki time to ingest.
Start-Sleep 15
$at=[datetime]::UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ")
$msg=@{jsonrpc='2.0';id=1;method='tools/call';params=@{name='investigate_checkout';arguments=@{at=$at}}}|ConvertTo-Json -Depth 6 -Compress
for ($attempt=0;$attempt -lt 4;$attempt++){
    $data=(($msg | ./blinkut.exe mcp | ConvertFrom-Json).result.content.text | ConvertFrom-Json)
    $logs=@(foreach ($series in $data.logs.data.result) {
        foreach ($entry in $series.values) {
            if ($entry[1] -like '*incident-*') { $entry[1] | ConvertFrom-Json }
        }
    })
    $metrics=@($data.current.data.result | Where-Object { $_.metric.route -eq '/api/checkout' -and $_.metric.code -like '5*' })
    $previous=@($data.previous.data.result | Where-Object { $_.metric.route -eq '/api/checkout' -and $_.metric.code -like '5*' })
    if ($logs.Count -and $metrics.Count -and $data.previous.status -eq 'success') {break}
    Start-Sleep 3
}
$report=@{at=$at;injected='inventory pause';codes=$codes;confirmed_after_retry=$confirmed;logs=$logs;current=$metrics;previous=$previous}
$report|ConvertTo-Json -Depth 10|Set-Content reports/incident.json -Encoding ascii
if ($codes.Count -ne 3 -or $confirmed -ne 3 -or !$logs.Count -or !$metrics.Count) {throw 'Missing recovery or MCP evidence'}
Write-Output "PASS $codes with $confirmed recovered orders, $($logs.Count) log entries and $($metrics.Count) metric series"
