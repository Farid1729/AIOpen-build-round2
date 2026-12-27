<#
.SYNOPSIS
Creates evaluation users and saves their bearer tokens locally.

.DESCRIPTION
Calls the deployment's evaluation setup endpoint. Use only with a test
deployment where EVAL_ENABLED is intentionally enabled.

.PARAMETER OutputPath
Local JSON file for the generated test logins. Defaults to the current
Windows user's LocalAppData folder, not the repository.

.EXAMPLE
.\setup-test-logins.ps1 -Users 5 -Stock 100
#>
[CmdletBinding()]
param(
    [string]$BaseUrl = 'https://blinkut-demo-pxdgyhvnbq-uc.a.run.app',
    [string]$StoreId = '',
    [string]$ProductId = 'test-product',
    [ValidateRange(1, 100000)]
    [int]$Stock = 100,
    [ValidateRange(1, 1000)]
    [int]$Users = 5,
    [string]$OutputPath = (Join-Path $env:LOCALAPPDATA 'Blinkut\test-logins.json')
)

$ErrorActionPreference = 'Stop'

if ([string]::IsNullOrWhiteSpace($StoreId)) {
    $StoreId = 'test-logins-' + [guid]::NewGuid().ToString('N')
}

$BaseUrl = $BaseUrl.TrimEnd('/')
$requestBody = [ordered]@{
    store_id   = $StoreId
    product_id = $ProductId
    stock      = $Stock
    users      = $Users
} | ConvertTo-Json -Compress

$response = Invoke-RestMethod -Method Post `
    -Uri "$BaseUrl/api/eval/setup" `
    -ContentType 'application/json' `
    -Body $requestBody

if (-not $response.users -or $response.users.Count -ne $Users) {
    throw "Eval setup returned $($response.users.Count) users; expected $Users."
}

$logins = [ordered]@{
    api_base_url  = $BaseUrl
    store_id      = $StoreId
    product_id    = $ProductId
    generated_at_utc = [DateTime]::UtcNow.ToString('o')
    users         = $response.users
}

$fullOutputPath = [System.IO.Path]::GetFullPath($OutputPath)
$outputDirectory = [System.IO.Path]::GetDirectoryName($fullOutputPath)
[System.IO.Directory]::CreateDirectory($outputDirectory) | Out-Null
[System.IO.File]::WriteAllText(
    $fullOutputPath,
    ($logins | ConvertTo-Json -Depth 5),
    (New-Object System.Text.UTF8Encoding($false))
)

Write-Output "Created $Users test logins at $fullOutputPath"
