param(
    [uri]$BaseUri = 'http://127.0.0.1:8080'
)

$ErrorActionPreference = 'Stop'
if (-not $BaseUri.IsAbsoluteUri -or -not $BaseUri.IsLoopback -or $BaseUri.UserInfo) {
    throw 'Use a loopback HTTP or HTTPS ledger address for the demonstration.'
}
if (-not $env:LEDGER_API_TOKEN -or -not $env:LEDGER_ADMIN_TOKEN) {
    throw 'Set LEDGER_API_TOKEN and LEDGER_ADMIN_TOKEN for the local research service.'
}
$ledgerBase = $BaseUri.AbsoluteUri.TrimEnd('/')
$demo = [guid]::NewGuid().ToString('N')
$clearing = 'demo-clearing-' + $demo
$payer = 'demo-payer-' + $demo
$payee = 'demo-payee-' + $demo

function Submit-DemoPosting {
    param([string]$Path, [hashtable]$Body, [string]$Token, [string]$Key)
    Invoke-RestMethod -UseBasicParsing -Uri ($ledgerBase + $Path) -Method Post -TimeoutSec 30 -ContentType 'application/json' -Headers @{
        Authorization = "Bearer $Token"
        'Idempotency-Key' = $Key
    } -Body ($Body | ConvertTo-Json -Compress)
}

Invoke-RestMethod -UseBasicParsing -Uri ($ledgerBase + '/ready') -TimeoutSec 10 | Out-Null
Submit-DemoPosting '/accounts' @{id=$clearing; kind='system'; currency='USD'} $env:LEDGER_ADMIN_TOKEN "$demo-clearing" | Out-Null
Submit-DemoPosting '/accounts' @{id=$payer; kind='wallet'; currency='USD'} $env:LEDGER_API_TOKEN "$demo-payer" | Out-Null
Submit-DemoPosting '/accounts' @{id=$payee; kind='wallet'; currency='USD'} $env:LEDGER_API_TOKEN "$demo-payee" | Out-Null
Submit-DemoPosting '/deposits' @{source=$clearing; destination=$payer; amount=100} $env:LEDGER_ADMIN_TOKEN "$demo-deposit" | Out-Null

$movement = @{source=$payer; destination=$payee; amount=30}
$posted = Submit-DemoPosting '/transfers' $movement $env:LEDGER_API_TOKEN "$demo-transfer"
$replayed = Submit-DemoPosting '/transfers' $movement $env:LEDGER_API_TOKEN "$demo-transfer"
$headers = @{Authorization = "Bearer $env:LEDGER_API_TOKEN"}
$payerBalance = Invoke-RestMethod -UseBasicParsing -Uri "$ledgerBase/accounts/$payer/balance" -Headers $headers -TimeoutSec 10
$payeeBalance = Invoke-RestMethod -UseBasicParsing -Uri "$ledgerBase/accounts/$payee/balance" -Headers $headers -TimeoutSec 10
if ($posted.transaction_id -ne $replayed.transaction_id -or $payerBalance.posted -ne 70 -or $payeeBalance.posted -ne 30) {
    throw 'The transfer replay or balance verification failed.'
}
[PSCustomObject]@{
    TransferID = $posted.transfer.id
    PayerPosted = $payerBalance.posted
    PayeePosted = $payeeBalance.posted
    ReplayVerified = $true
}
