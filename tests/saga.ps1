$ErrorActionPreference = 'Stop'
$api = 'http://127.0.0.1:8080/api'
function Set-BlinkutScenario([int]$Failures, [int]$Delay, [int]$Seconds) {
    $env:FAIL_PERCENT = "$Failures"
    $env:PAYMENT_DELAY_MS = "$Delay"
    $env:TTL = "$Seconds"
    docker compose up -d --no-deps inventory payment
    if ($LASTEXITCODE) { throw 'Unable to start scenario' }
    Start-Sleep 4
}
function Test-BlinkutSaga($Expected) {
    $store = [guid]::NewGuid().ToString()
    $seed = Invoke-RestMethod "$api/eval/setup" -Method Post -ContentType application/json -Body (@{store_id=$store;product_id='sku';stock=1;users=1}|ConvertTo-Json)
    $h = @{Authorization="Bearer $($seed.users[0].token)"}
    $body = @{store_id=$store;product_id='sku';qty=1}|ConvertTo-Json
    $hold = Invoke-RestMethod "$api/cart/reserve" -Headers $h -Method Post -ContentType application/json -Body $body
    $h['Idempotency-Key']=$hold.reservation_id
    $order = Invoke-RestMethod "$api/checkout" -Headers $h -Method Post -ContentType application/json -Body ($hold|ConvertTo-Json)
    for ($i=0;$i -lt 60;$i++){
        Start-Sleep -Milliseconds 500
        $status = (Invoke-RestMethod "$api/orders/$($order.id)" -Headers $h).status
        $p = (Invoke-RestMethod "$api/stores/$store/products" -Headers $h).products
        if ($status -eq $Expected -and $p.Count -eq 1 -and $p[0].available -eq 1 -and $p[0].version -ge 3) {
            Write-Output "$Expected with inventory restored at version $($p[0].version)"
            return
        }
    }
    throw "Expected $Expected and one available unit, got $status and $($p[0].available)"
}
try {
    Set-BlinkutScenario 100 100 120
    Test-BlinkutSaga FAILED
    Set-BlinkutScenario 0 5000 3
    Test-BlinkutSaga REFUNDED
} finally {
    Remove-Item Env:FAIL_PERCENT,Env:PAYMENT_DELAY_MS,Env:TTL -ErrorAction SilentlyContinue
    docker compose up -d --no-deps inventory payment
}
