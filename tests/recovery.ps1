$ErrorActionPreference = 'Stop'
$base = 'http://127.0.0.1:8080/api'
$store = [guid]::NewGuid().ToString()
function Invoke-Stack {
    docker compose @args
    if ($LASTEXITCODE) { throw "Compose failed $args" }
}
function Invoke-Sale($path,$body) {
    Invoke-RestMethod "$base/$path" -Method Post -ContentType application/json -Headers $headers -Body ($body | ConvertTo-Json -Compress) -TimeoutSec 15
}
function Read-Units {
    $items = (Invoke-RestMethod "$base/stores/$store/products" -Headers $headers -TimeoutSec 6).products
    if ($items.Count) { return $items[0].available }
}
function Wait-Units($units) {
    for ($i=0; $i -lt 80; $i++) {
        if ((Read-Units) -eq $units) { return }
        Start-Sleep -Milliseconds 250
    }
    throw "Catalog did not converge to $units"
}
$headers = @{}
$fixture = @{store_id=$store;product_id='p';stock=8;users=3}
$users = (Invoke-Sale 'eval/setup' $fixture).users
$headers = @{Authorization="Bearer $($users[0].token)"}
Wait-Units 8
$buy = @{store_id=$store;product_id='p';qty=1}
try {
    Invoke-Stack kill -s SIGKILL projector
    $hold = Invoke-Sale 'cart/reserve' $buy
    $headers['Idempotency-Key'] = $hold.reservation_id
    $order = Invoke-Sale checkout $hold
    for ($i=0;$i -lt 50;$i++) {
        $state = (Invoke-RestMethod "$base/orders/$($order.id)" -Headers $headers).status
        if ($state -eq 'CONFIRMED') { break }
        Start-Sleep -Milliseconds 300
    }
    if ($state -ne 'CONFIRMED' -or (Read-Units) -ne 8) { throw 'Expected confirmation with stale catalog' }
} finally { Invoke-Stack start projector }
Wait-Units 7
Write-Output 'PASS confirmed with projector killed, catalog recovered from 8 to 7'
try {
    Invoke-Stack pause inventory
    Start-Sleep 3
    if ((Read-Units) -ne 7) { throw 'Inventory outage broke catalog' }
} finally { Invoke-Stack unpause inventory }
Write-Output 'PASS independent catalog after cache expiry'
try {
    $env:ADMISSION='1'
    Invoke-Stack up -d --no-deps gateway
    Start-Sleep 3
    $headers = @{Authorization="Bearer $($users[1].token)"}
    $blocked = $false
    for ($i=0;$i -lt 5;$i++) {
        try { $null = Invoke-Sale 'cart/reserve' $buy }
        catch {
            if ([int]$_.Exception.Response.StatusCode -ne 429 -or !$_.Exception.Response.Headers['Retry-After']) { throw }
            $blocked = $true
            break
        }
    }
    if (!$blocked) { throw 'Expected 429 with Retry-After' }
    Start-Sleep 1
    $null = Invoke-Sale 'cart/reserve' $buy
    Write-Output 'PASS admission shed with Retry-After then admitted retry'
} finally {
    Remove-Item Env:ADMISSION -ErrorAction SilentlyContinue
    Invoke-Stack up -d --no-deps gateway
}
# Send a uniquely identifiable corrupt message on the local demo stream,
# then exercise the same redrive command as a real dead letter.
$ev = @{event_id=$store;type='notification.sent';aggregate_id=$store;version=1;schema_version=1;timestamp=[datetime]::UtcNow.ToString('o');correlation_id=$store;payload=@{order_id=$order.id;source='order.confirmed'}}
$source = Invoke-Stack exec -T broker redis-cli --raw XADD events '*' body "invalid-$store"
Start-Sleep 3
foreach ($group in 'projector','notification','payment','checkout') {
    $rows = @(Invoke-Stack exec -T broker redis-cli --raw XREVRANGE "dead:$group" + - COUNT 10)
    $pos = [array]::IndexOf($rows,$source)
    if ($pos -lt 4) { throw "Missing dead letter for $group" }
    $id = $rows[$pos-4]
    ($ev | ConvertTo-Json -Compress) | docker compose exec -T $group /blinkut redrive $group $id
    if ($LASTEXITCODE) { throw 'Replay failed' }
    $left = Invoke-Stack exec -T broker redis-cli --raw XRANGE "dead:$group" $id $id
    if ($left) { throw 'Replay did not clear the dead letter' }
}
Write-Output 'PASS all four consumers quarantined and replayed the corrected event'
