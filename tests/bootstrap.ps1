# Offline native Windows qualification with the executable already built by CI.
param([string]$Binary = (Join-Path $PSScriptRoot "../target/release/ctxbus.exe"))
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

$Binary = (Resolve-Path -LiteralPath $Binary).Path
$candidates = @((Get-Command openssl -CommandType Application -All -ErrorAction SilentlyContinue).Source)
$candidates += @("$env:ProgramFiles\Git\usr\bin\openssl.exe", "$env:ProgramFiles\Git\mingw64\bin\openssl.exe")
$tool = $null
foreach ($candidate in $candidates) {
    if (!$candidate -or !(Test-Path -LiteralPath $candidate)) { continue }
    try {
        $reported = & $candidate version
        if ($LASTEXITCODE -eq 0 -and $reported -cmatch '^OpenSSL ([3-9]|[1-9][0-9]+)\.') {
            $tool = $candidate
            break
        }
    } catch { continue }
}
if (!$tool) { throw 'Signed installer qualification requires OpenSSL 3+ with Ed25519 on PATH or in Git for Windows' }

$fixture = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString())
$oldLocal, $oldTemp, $oldTmp, $oldTag = $env:LOCALAPPDATA, $env:TEMP, $env:TMP, $env:CTXBUS_VERSION
New-Item -ItemType Directory -Path $fixture | Out-Null
try {
    # Use real Application matches and prove both candidates ran in PATH order.
    $broken = Join-Path $fixture 'broken'
    $legacy = Join-Path $fixture 'legacy'
    $candidateSource = Join-Path $fixture 'candidate.cs'
    $legacyExe = Join-Path $legacy 'openssl.exe'
    $brokenExe = Join-Path $broken 'openssl.exe'
    $probes = Join-Path $fixture 'probes'
    New-Item -ItemType Directory -Path $broken, $legacy | Out-Null
    @'
using System;
using System.IO;
class Candidate {
    static int Main() {
        var dir = new DirectoryInfo(AppDomain.CurrentDomain.BaseDirectory);
        File.AppendAllText(Path.Combine(dir.Parent.FullName, "probes"), dir.Name + ";");
        if (dir.Name == "broken") return 1;
        Console.WriteLine("OpenSSL 1.1.1");
        return 0;
    }
}
'@ | Set-Content -LiteralPath $candidateSource -Encoding ascii
    Push-Location -LiteralPath $fixture
    try {
        & "$env:WINDIR\Microsoft.NET\Framework64\v4.0.30319\csc.exe" /nologo '/out:legacy\openssl.exe' 'candidate.cs'
        if ($LASTEXITCODE -ne 0) { throw 'Cannot build OpenSSL fixtures' }
    } finally {
        Pop-Location
    }
    Copy-Item -LiteralPath $legacyExe -Destination $brokenExe
    $env:PATH = "$broken;$legacy;" + (Split-Path $tool) + ';' + $original
    if ((& $policy) -ne $tool -or (Get-Content -Raw -LiteralPath $probes) -cne 'broken;legacy;') {
        throw 'Did not skip broken and legacy candidates before selecting OpenSSL 3+'
    }
    $env:LOCALAPPDATA = Join-Path $fixture 'local'
    $env:TEMP = $env:TMP = $fixture
    $built = & $Binary --version
    if ($LASTEXITCODE -ne 0 -or $built -isnot [string] -or $built -cnotmatch '^ctxbus ([0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?)$') { throw 'Invalid build' }
    $env:CTXBUS_VERSION = "v$($Matches[1])"
    $package = "ctxbus-$env:CTXBUS_VERSION-x86_64-pc-windows-msvc"
    $folder = Join-Path $fixture $package
    New-Item -ItemType Directory -Path $folder | Out-Null
    Copy-Item -LiteralPath $Binary -Destination "$folder/ctxbus.exe"
    $bundle = "$folder.zip"
    [IO.Compression.ZipFile]::CreateFromDirectory($folder, $bundle, 'Optimal', $true)
    function Write-Sums {
        $digest = (Get-FileHash $bundle -Algorithm SHA256).Hash.ToLowerInvariant()
        Set-Content "$fixture/SHA256SUMS" "$digest  $package.zip" -Encoding ascii
    }
    Write-Sums
    function Invoke-WebRequest {
        param([string]$Uri, [switch]$UseBasicParsing, [string]$OutFile)
        Copy-Item -LiteralPath (Join-Path $fixture ([IO.Path]::GetFileName($Uri))) -Destination $OutFile
    }

    & $tool genpkey -algorithm ED25519 -out "$fixture/test.pem"
    if ($LASTEXITCODE) { throw 'Ed25519 generation failed' }
    & $tool pkey -in "$fixture/test.pem" -pubout -outform DER -out "$fixture/pub.der"
    if ($LASTEXITCODE) { throw 'Ed25519 public key export failed' }
    $raw = [byte[]]([IO.File]::ReadAllBytes("$fixture/pub.der")[-32..-1])
    $pub = [Convert]::ToHexString($raw).ToLowerInvariant()
    $id = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData($raw)).Substring(0,16).ToLowerInvariant()
    $installer = "$fixture/install.ps1"
    $copy = $source -creplace '(?<=\$key = '')[0-9a-f]{64}', $pub
    $copy = $copy -creplace "(?<=key_id -cne ')[0-9a-f]{16}", $id
    [IO.File]::WriteAllText($installer, $copy)
    $asset = [ordered]@{
        name = "$package.zip"
        sha256 = (Get-FileHash $bundle -Algorithm SHA256).Hash.ToLowerInvariant()
        size_bytes = (Get-Item $bundle).Length
    }
    $manifest = [ordered]@{
        assets = @($asset)
        commit_sha = '0' * 40
        created_at_utc = '2026-01-01T00:00:00Z'
        format_version = 1
        key_id = $id
        tag = $env:CTXBUS_VERSION
    } | ConvertTo-Json -Compress -Depth 5
    [IO.File]::WriteAllText("$fixture/RELEASE_MANIFEST.json", $manifest)
    [IO.File]::WriteAllText("$fixture/message", "ctxbus-release-manifest-v1`n$manifest")
    & $tool pkeyutl -sign -rawin -inkey "$fixture/test.pem" -in "$fixture/message" -out "$fixture/signature"
    if ($LASTEXITCODE) { throw 'Ed25519 signing failed' }
    $signature = [Convert]::ToHexString([IO.File]::ReadAllBytes("$fixture/signature")).ToLowerInvariant()
    $sigFile = "$fixture/RELEASE_MANIFEST.sig"
    [IO.File]::WriteAllText($sigFile, $signature)
    & $installer
    $installed = Join-Path $env:LOCALAPPDATA 'ctxbus/bin/ctxbus.exe'
    $actual = & $installed --version
    if ($LASTEXITCODE -ne 0 -or $actual -cne $built) { throw 'Signed version mismatch' }
    $expectedHash = (Get-FileHash $Binary).Hash
    if ((Get-FileHash $installed).Hash -cne $expectedHash) { throw 'Signed executable mismatch' }

    function Assert-Refused([string]$reason) {
        try {
            & $installer -AllowUnverifiedBootstrap
            throw "Unexpected installation success, expected $reason"
        } catch {
            if (!$_.Exception.Message.StartsWith($reason)) { throw }
        }
        if ((Get-FileHash $installed).Hash -cne $expectedHash) { throw 'Changed existing installation' }
    }
    [IO.File]::WriteAllText($sigFile, ('0' * 128))
    Assert-Refused 'Invalid release signature'
    [IO.File]::WriteAllText($sigFile, $signature)
    [IO.File]::AppendAllText($bundle, 'tamper')
    Assert-Refused 'SHA-256 mismatch'
    Write-Sums
    Assert-Refused 'Signed manifest does not match release or archive'
} finally {
    $env:PATH = $original
    $env:LOCALAPPDATA, $env:TEMP, $env:TMP, $env:CTXBUS_VERSION = $oldLocal, $oldTemp, $oldTmp, $oldTag
    Remove-Item -LiteralPath $fixture -Recurse -Force
}
