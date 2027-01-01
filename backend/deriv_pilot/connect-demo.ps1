param([switch]$Stored)

$ErrorActionPreference = 'Stop'
if ($env:OS -ne 'Windows_NT') {
    throw 'This helper uses Windows user-scoped credential encryption.'
}

$backendDir = Split-Path -Parent $PSScriptRoot
$projectDir = Split-Path -Parent $backendDir
$privateDir = Join-Path $projectDir '.local/deriv-demo-pilot'
$settingsFile = Join-Path $privateDir 'windows-demo-credentials.clixml'
$names = @('DERIV_APP_ID', 'DERIV_DEMO_ACCOUNT_ID', 'DERIV_PILOT_PAT')
$previous = @{}
foreach ($name in $names) {
    $previous[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}

Push-Location -LiteralPath $backendDir
try {
    if ($Stored) {
        $settings = Import-Clixml -LiteralPath $settingsFile
        if ($settings.Pat -isnot [Security.SecureString]) {
            throw 'The stored Deriv token could not be decrypted as this Windows user.'
        }
        $appId = $settings.AppId
        $accountId = [string]$settings.AccountId
        $token = $settings.Pat
    } else {
        $appId = (Read-Host 'Deriv App ID').Trim()
        $token = Read-Host 'Deriv personal access token (input hidden)' -AsSecureString
    }
    if ($appId -notmatch '^[A-Za-z0-9_-]{1,64}$' -or $token.Length -eq 0) {
        throw 'Provide a valid App ID and token.'
    }
    $env:DERIV_APP_ID = $appId
    $env:DERIV_PILOT_PAT = [Net.NetworkCredential]::new('', $token).Password

    if (-not $Stored) {
        $result = python -m deriv_pilot list-demo-accounts
        if ($LASTEXITCODE -ne 0) {
            throw 'Deriv account discovery failed.'
        }
        $accounts = ConvertFrom-Json -InputObject ($result -join "`n") -NoEnumerate
        if ($accounts.Count -eq 0) {
            throw 'Deriv returned no active USD demo Options account for this token.'
        }
        $accountId = [string]$accounts[0]
        if ($accounts.Count -gt 1) {
            for ($i = 0; $i -lt $accounts.Count; $i++) {
                Write-Host ('{0}. {1}' -f ($i + 1), $accounts[$i])
            }
            $choice = 0
            if (-not [int]::TryParse((Read-Host 'Select the USD demo Options account by number'), [ref]$choice) -or
                $choice -lt 1 -or $choice -gt $accounts.Count) {
                throw 'No valid demo account chosen.'
            }
            $accountId = [string]$accounts[$choice - 1]
        }
    }

    $env:DERIV_DEMO_ACCOUNT_ID = $accountId
    python -m deriv_pilot check-account
    if ($LASTEXITCODE -ne 0) {
        throw 'Deriv demo account verification failed. Credentials were not saved.'
    }
    if (-not $Stored) {
        [void][IO.Directory]::CreateDirectory($privateDir)
        [pscustomobject]@{ AppId = $appId; AccountId = $accountId; Pat = $token } |
            Export-Clixml -LiteralPath $settingsFile
        Write-Host 'Verified credentials saved with Windows user-scoped token encryption.'
    }
} finally {
    foreach ($name in $names) {
        [Environment]::SetEnvironmentVariable($name, $previous[$name], 'Process')
    }
    Pop-Location
}
