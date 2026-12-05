$ErrorActionPreference = 'Stop'
$envFile = Join-Path $PSScriptRoot '.env'
if (Test-Path -LiteralPath $envFile) {
    Write-Output '.env already exists.'
    return
}
$generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
try {
    $dbBytes = [byte[]]::new(24)
    $secretBytes = [byte[]]::new(32)
    $generator.GetBytes($dbBytes)
    $generator.GetBytes($secretBytes)
    $dbPassword = [BitConverter]::ToString($dbBytes).Replace('-', '').ToLowerInvariant()
    $apiSecret = [BitConverter]::ToString($secretBytes).Replace('-', '').ToLowerInvariant()
    [IO.File]::WriteAllLines($envFile, @("LAB_DB_PASSWORD=$dbPassword", "LAB_CHIRPSTACK_SECRET=$apiSecret"))
} finally {
    $generator.Dispose()
}
Write-Output 'Created local .env with fresh credentials.'
