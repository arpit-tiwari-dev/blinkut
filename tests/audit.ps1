$ErrorActionPreference = "Stop"
function Read-BlinkutRows($Database,$Query) {
    $rows = docker compose exec -T db psql -U $Database -d $Database -At -v ON_ERROR_STOP=1 -c $Query
    if ($LASTEXITCODE) { throw "Query failed for $Database" }
    return $rows
}
$store = Read-BlinkutRows inventory "SELECT s FROM stock WHERE s LIKE 'hot-%' ORDER BY s DESC LIMIT 1"
if ($store -notmatch '^hot-[0-9]+$') { throw "Missing k6 fixture" }
$stats = Read-BlinkutRows inventory "SELECT total,available,held,sold FROM stock WHERE s='$store'"
$total,$available,$held,$sold = $stats.Split('|') | ForEach-Object { [int]$_ }
$ids = @(Read-BlinkutRows inventory "SELECT id FROM holds JOIN stock USING(s,p,g) WHERE s='$store' AND state='CONFIRMED'")
if (!$ids.Count -or ($ids -match '[^a-zA-Z0-9_-]')) { throw "Expected confirmed reservations" }
$list = "'" + ($ids -join "','") + "'"
$orders = @(Read-BlinkutRows checkout "SELECT id FROM orders WHERE r IN ($list) AND state='CONFIRMED'")
if (!$orders.Count -or ($orders -match '[^a-zA-Z0-9_-]')) { throw "Expected confirmed orders" }
$list = "'" + ($orders -join "','") + "'"
$paid = [int](Read-BlinkutRows payment "SELECT count(*) FROM charges WHERE id IN ($list) AND result='SUCCEEDED'")
$audit = [ordered]@{store=$store;stock=$total;available=$available;held=$held;sold=$sold;confirmed_orders=$orders.Count;payments=$paid;oversell=[Math]::Max(0,$sold-$total)}
$audit | ConvertTo-Json
if ($held -ne 0 -or $available+$sold -ne $total -or $sold -ne $orders.Count -or $sold -ne $paid -or $sold -gt $total) { throw "Reconciliation failed" }
