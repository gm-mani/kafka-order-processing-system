# Day 4 demo for Windows PowerShell (5.1 and 7): create -> confirm -> ship one order,
# try two invalid moves, then print the consumer projection.
# Usage: powershell -ExecutionPolicy Bypass -File scripts/demo-lifecycle.ps1 [-OrderId my-id]
param(
    [string]$OrderId = "lifecycle-$([DateTimeOffset]::UtcNow.ToUnixTimeSeconds())",
    [string]$Api = $(if ($env:API_URL) { $env:API_URL } else { "http://localhost:8080" })
)

function Send-Request([string]$Method, [string]$Path, [string]$Body) {
    try {
        $r = Invoke-WebRequest -UseBasicParsing -Method $Method -Uri "$Api$Path" `
            -ContentType "application/json" -Body $Body -ErrorAction Stop
        Write-Host "  $($r.Content)  -> HTTP $([int]$r.StatusCode)"
    } catch {
        if ($_.Exception.Response) {
            Write-Host "  $($_.ErrorDetails.Message)  -> HTTP $([int]$_.Exception.Response.StatusCode)"
        } else {
            Write-Host "  Could not reach $Api ($($_.Exception.Message)). Is the producer running?" -ForegroundColor Red
            exit 1
        }
    }
}

function Set-Status([string]$Status) {
    Send-Request "PATCH" "/api/orders/$OrderId/status" "{`"status`":`"$Status`"}"
}

Write-Host "== create $OrderId"
Send-Request "POST" "/api/createOrder" "{`"orderId`":`"$OrderId`",`"productName`":`"Laptop`",`"price`":999.99}"

Write-Host "== invalid: CREATED -> SHIPPED (expect 409)"; Set-Status "SHIPPED"
Write-Host "== confirm";                                 Set-Status "CONFIRMED"
Write-Host "== ship";                                    Set-Status "SHIPPED"
Write-Host "== invalid: SHIPPED -> CANCELLED (expect 409)"; Set-Status "CANCELLED"

Write-Host "== waiting for the consumer"
Start-Sleep -Seconds 3

docker exec kafka-postgres psql -U postgres -d processing_db `
  -c "select order_id, status, last_version, updated_at from order_projection where order_id = '$OrderId';"
