# Load only the preflight policy. No installation or network requests.
$ErrorActionPreference = 'Stop'
$source = Get-Content -Raw (Join-Path $PSScriptRoot '../install.ps1')
$policy = [scriptblock]::Create(($source -split '(?m)^\$verifier = Test-BootstrapPolicy', 2)[0] + "`nTest-BootstrapPolicy")
$original = $env:PATH
try {
    $env:PATH = ''
    $refused = $false
    try { & $policy } catch {
        if ($_.Exception.Message -notlike 'OpenSSL 3+ required*') { throw }
        $refused = $true
    }
    if (!$refused) { throw 'Unsigned bootstrap was allowed by default' }
    $warning = & $policy -AllowUnverifiedBootstrap 3>&1
    if ("$warning" -notlike '*UNVERIFIED BOOTSTRAP*') { throw 'Missing opt-in warning' }
} finally {
    $env:PATH = $original
}
