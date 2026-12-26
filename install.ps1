$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$arch = $env:PROCESSOR_ARCHITEW6432
if (!$arch) { $arch = $env:PROCESSOR_ARCHITECTURE }
if ($env:OS -ne 'Windows_NT' -or $arch -ne 'AMD64') {
    throw "Unsupported target $($env:OS)/$arch. This installer requires Windows x64."
}
$base = 'https://github.com/kirthi-sagar/ctxbus/releases'
$tag = $env:CTXBUS_VERSION
if ($tag -and $tag -cnotmatch '\Av[0-9][0-9A-Za-z._-]*\z') {
    throw 'Expected a release tag such as v0.6.0'
}
$release = if ($tag) { "download/$tag" } else { 'latest/download' }
$tmp = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString())
$stage = $null
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    $sums = Join-Path $tmp 'SHA256SUMS'
    Invoke-WebRequest -UseBasicParsing "$base/$release/SHA256SUMS" -OutFile $sums
    $pattern = '^([a-fA-F0-9]{64})  ctxbus-(v[0-9][0-9A-Za-z._-]*)-x86_64-pc-windows-msvc\.zip$'
    $entries = @(Select-String -LiteralPath $sums -Pattern $pattern -CaseSensitive)
    if ($entries.Count -ne 1) { throw 'Expected exactly one Windows x64 archive in SHA256SUMS' }
    $groups = $entries[0].Matches[0].Groups
    $version = $groups[2].Value
    if ($tag -and $tag -cne $version) { throw 'Unexpected release version' }
    $name = "ctxbus-$version-x86_64-pc-windows-msvc"
    $archive = Join-Path $tmp "$name.zip"
    Invoke-WebRequest -UseBasicParsing "$base/download/$version/$name.zip" -OutFile $archive
    if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash -ne $groups[1].Value) {
        throw "SHA-256 mismatch for $name.zip"
    }

    $bin = Join-Path $env:LOCALAPPDATA 'ctxbus\bin'
    [IO.Directory]::CreateDirectory($bin) | Out-Null
    $dest = Join-Path $bin 'ctxbus.exe'
    if ([IO.Directory]::Exists($dest)) { throw "$dest is a directory" }
    $stage = Join-Path $bin ([guid]::NewGuid().ToString() + '.exe')
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($archive)
    try {
        $exe = $zip.GetEntry("$name/ctxbus.exe")
        if (!$exe -or !$exe.Length) { throw 'Missing executable' }
        [IO.Compression.ZipFileExtensions]::ExtractToFile($exe, $stage)
    } finally { $zip.Dispose() }
    $probe = New-Object System.Diagnostics.Process
    try {
        $probe.StartInfo.FileName = $stage
        $probe.StartInfo.Arguments = '--version'
        $probe.StartInfo.UseShellExecute = $false
        $probe.StartInfo.RedirectStandardOutput = $true
        if (!$probe.Start()) { throw 'Cannot start staged ctxbus' }
        $stdout = $probe.StandardOutput.ReadToEndAsync()
        if (!$probe.WaitForExit(15000)) {
            $probe.Kill()
            $probe.WaitForExit()
            throw 'Staged ctxbus --version timed out. Existing installation unchanged.'
        }
        $expected = 'ctxbus ' + $version.Substring(1)
        if ($probe.ExitCode -ne 0 -or $stdout.Result.TrimEnd([char[]]"`r`n") -cne $expected) {
            throw "Staged executable failed --version (expected $expected). Existing installation unchanged."
        }
    } finally { $probe.Dispose() }
    Move-Item -LiteralPath $stage -Destination $dest -Force
    Write-Host "Installed ctxbus $version at $dest"
    if (($env:Path -split ';') -notcontains $bin) {
        Write-Host "Add $bin to your user PATH and reopen your terminal."
    }
} finally {
    if ($stage -and (Test-Path -LiteralPath $stage)) { Remove-Item -LiteralPath $stage -Force }
    Remove-Item -LiteralPath $tmp -Recurse -Force
}
