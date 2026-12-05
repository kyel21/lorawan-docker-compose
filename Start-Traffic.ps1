param(
    [ValidateRange(0, 2147483647)]
    [int]$Count = 0
)

$ErrorActionPreference = 'Stop'
$node = Get-Command node -CommandType Application -ErrorAction SilentlyContinue
if (-not $node) { throw 'Install Node.js 22 or later and reopen PowerShell.' }
$previousToken = $env:LAB_API_TOKEN
if (-not $env:LAB_API_TOKEN) {
    $secureToken = Read-Host 'ChirpStack Network Server API token for this local lab' -AsSecureString
    $env:LAB_API_TOKEN = [System.Net.NetworkCredential]::new('', $secureToken).Password
}
try {
    & $node.Source (Join-Path $PSScriptRoot 'baseline.mjs') $Count
    if ($LASTEXITCODE -ne 0) { throw 'The lab run failed. See the message above.' }
} finally {
    if ($null -eq $previousToken) {
        Remove-Item Env:LAB_API_TOKEN -ErrorAction SilentlyContinue
    } else {
        $env:LAB_API_TOKEN = $previousToken
    }
}
