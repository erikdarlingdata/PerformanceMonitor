<#
.SYNOPSIS
  Builds pg-runtime.zip - the bundled PostgreSQL 18 + TimescaleDB runtime that the Darling
  service unpacks, initializes, and manages on first run (see DarlingManagedPostgres).

.DESCRIPTION
  Invoked by PACKAGING/CI before shipping the Darling service. It is NOT run on user machines
  and NOT run at install time: users receive the finished pg-runtime.zip beside
  PerformanceMonitor.Darling.Service.exe, and the service's first start extracts it to
  pg-runtime\pgsql\ and runs initdb/pg_ctl from there (postgres.managed = true in darling.json).
  The binaries are deliberately NOT committed to the repository.

  Steps:
    1. Download the pinned EDB PostgreSQL Windows x64 BINARIES zip (the no-installer, no-admin
       archive) and the pinned TimescaleDB Windows release zip (the GitHub release asset - the
       'gh release download timescale/timescaledb' artifact, fetched by direct URL so the script
       has no gh/auth dependency).
    2. Verify both SHA256 pins. A mismatch deletes the download and fails hard.
    3. Assemble pg-runtime\pgsql\ = EDB's pgsql\{bin,lib,share} only (pgAdmin, StackBuilder,
       doc, include and the extra license baggage are deliberately dropped) with the
       TimescaleDB files merged in per the proven recipe:
         timescaledb*.dll                          -> pgsql\lib\
         timescaledb.control + timescaledb--*.sql  -> pgsql\share\extension\
    4. Zip the assembly to <OutputDirectory>\pg-runtime.zip (archive root = pgsql\, which is
       exactly what DarlingManagedPostgres expects when it extracts beside the service binary).

  Downloads are cached in <WorkDirectory>\downloads and re-verified on every run, so re-runs
  are cheap and a corrupted cache self-heals. Extract/assemble directories are rebuilt from
  scratch every run.

  HASH PROVENANCE: the PostgreSQL pin was computed 2026-11-20 from the EDB PG18.7 zip at the
  exact URL pinned here (389,515,503 bytes); EDB publishes no checksum, so the pin is only as good
  as the download it came from. The TimescaleDB pins match the sha256 digests GitHub publishes for
  those release assets: 2.32.1-for-PG18 (9,874,412 bytes, computed 2026-11-20) and the carried
  2.32.0-for-PG18 (9,639,648 bytes, computed 2026-11-16), 2.30.1-for-PG18 (8,594,902 bytes,
  computed 2026-09-22) and 2.28.1-for-PG18 (7,794,443 bytes, computed 2026-07-08).
  Bumping a version means updating URL + hash TOGETHER, from a fresh download you hashed yourself.

  WHY THESE VERSIONS (#3906): PostgreSQL 18.7 (2026-11-12) fixes about 52 CVEs, among them a
  bypass of view row restrictions by INSERT ... ON CONFLICT and many memory-safety bugs. A PostgreSQL
  minor release is security servicing more often than not, so the pin tracks the newest minor of its
  major; the weekly runtime-currency workflow fails when it falls behind. A minor bump is safe for
  field stores: same data directory, no pg_upgrade.

  TimescaleDB 2.32.1 (#8858, 2026-11-19): it fixes background jobs that fail on PostgreSQL 18.7 and
  later (timescale/timescaledb#11015), and several permission checks that ran as the catalog owner
  instead of the calling user. TimescaleDB 2.32.0 had to stay on PostgreSQL 18.6 for the first reason,
  so the two move together here.

  TimescaleDB 2.30.1 (#3908): 2.29.1 fixed GHSA-hcfx-29v5-2rcw (missing permission checks in the
  internal chunk functions). Moving it moves every field store's extension, which the store upgrade
  does in a quiesced start before the store opens (DarlingStoreUpgrade).

  CARRIED BUILDS ($tsCarried): the versioned libraries of every TimescaleDB release ANY Darling
  release installed on this PostgreSQL major, and nothing else from those archives. The bundle's
  own loader, control file (default_version = $tsVersion) and scripts are untouched. They exist for
  two readers:
    - pg_upgrade. A store upgraded from the previous major is restored at the version it had, and
      `pg_upgrade --check` refuses unless that version's library is in the new runtime. The update
      to $tsVersion follows, before the store opens. Measured: the two DLLs are enough, the
      version's timescaledb--<v>.sql is not needed.
    - A store whose update to $tsVersion fails. Nothing is reverted: the store opens on its own
      version through the carried library, and the service raises a Critical alert and retries
      the update on its next start (DarlingStoreUpgrade.UpdateTimescaleQuiescedAsync). Without
      the carried library that store could not open at all.
  Both DLLs are required for a version to count as carried (the TSL one holds compression and
  continuous aggregates). A carried version stays forever: dropping one breaks both readers for
  every store still on it. Rolling back to an older release is a separate guard, not this one
  (DarlingStoreUpgrade.LegacyRuntimeStampFileName).

.PARAMETER OutputDirectory
  Where pg-runtime.zip lands. Defaults to Darling\artifacts (gitignored). Packaging copies or
  points the zip beside the service's published output.

.PARAMETER WorkDirectory
  Scratch space for downloads (cached) and extraction (rebuilt). Defaults to
  <OutputDirectory>\pg-runtime-work.

.PARAMETER KeepWork
  Keep the extract/assemble directories after a successful run (the downloads cache is always
  kept) - useful for inspecting the assembled tree or pointing DARLING_TEST_PGRUNTIME at
  <WorkDirectory>\assemble\pg-runtime for the gated bootstrap E2E test.

.EXAMPLE
  pwsh -File Darling\tools\fetch-pg-runtime.ps1
#>

# pwsh 7+ only, and not for style: under Windows PowerShell 5.1 this script runs on .NET
# Framework, whose ZipFile.CreateFromDirectory writes BACKSLASH entry separators - a
# non-conformant zip that Info-ZIP/unzip mangles. CI runs this step under `shell: pwsh`;
# requiring 7 here makes a local build byte-behave like the shipped one.
#Requires -Version 7.0
[CmdletBinding()]
param(
    # Defaults resolved in the body rather than in param() so they key off $PSScriptRoot.
    [string]$OutputDirectory = "",
    [string]$WorkDirectory = "",
    [switch]$KeepWork
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $PSScriptRoot '..\artifacts'
}

# ---- Pinned artifacts (update URL + SHA256 together; see HASH PROVENANCE above) -------------
$pgVersion = '18.7'
$pgUrl = 'https://get.enterprisedb.com/postgresql/postgresql-18.7-1-windows-x64-binaries.zip'
$pgSha256 = 'EAD0BBC27FB678FA24DCF86B738981323042ABD073C744103BF7F3AED23F9A33'

$tsVersion = '2.32.1'
$tsUrl = 'https://github.com/timescale/timescaledb/releases/download/2.32.1/timescaledb-postgresql-18-windows-amd64.zip'
$tsSha256 = 'FD0387A77C11080B865E2F584287604AE6EF34C5698721E1202CF0C3D0A0A49C'

# Every TimescaleDB version a Darling release ever installed on PostgreSQL 18 (see CARRIED BUILDS).
$tsCarried = @(
    @{ Version = '2.28.1'; Url = 'https://github.com/timescale/timescaledb/releases/download/2.28.1/timescaledb-postgresql-18-windows-amd64.zip'; Sha256 = '533D1554F3EDFF1E0E86087E8A76A9EEFF253A9FEE17392FC17FAC1C85F7CF0F' }
    @{ Version = '2.30.1'; Url = 'https://github.com/timescale/timescaledb/releases/download/2.30.1/timescaledb-postgresql-18-windows-amd64.zip'; Sha256 = '297EA2C079FF39C1BA6EB310E44717EF60B67EE24DEEECEB34C0C362694B84A9' }
    @{ Version = '2.32.0'; Url = 'https://github.com/timescale/timescaledb/releases/download/2.32.0/timescaledb-postgresql-18-windows-amd64.zip'; Sha256 = '309EBA6BB24C3562B9ECFD279FF1BBE0EB638EAED8B16395C839047C670A9C45' }
)
# ----------------------------------------------------------------------------------------------

Add-Type -AssemblyName System.IO.Compression.FileSystem
# PS 5.1 defaults to TLS 1.0/1.1 on some machines; both hosts require TLS 1.2+.
[System.Net.ServicePointManager]::SecurityProtocol = [System.Net.ServicePointManager]::SecurityProtocol -bor [System.Net.SecurityProtocolType]::Tls12

$OutputDirectory = [System.IO.Path]::GetFullPath($OutputDirectory)
if ([string]::IsNullOrWhiteSpace($WorkDirectory)) {
    $WorkDirectory = Join-Path $OutputDirectory 'pg-runtime-work'
}
$WorkDirectory = [System.IO.Path]::GetFullPath($WorkDirectory)

$downloadDirectory = Join-Path $WorkDirectory 'downloads'
$extractDirectory = Join-Path $WorkDirectory 'extract'
$assembleDirectory = Join-Path $WorkDirectory 'assemble'

New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
New-Item -ItemType Directory -Force -Path $downloadDirectory | Out-Null

foreach ($rebuilt in @($extractDirectory, $assembleDirectory)) {
    if (Test-Path $rebuilt) {
        Remove-Item -Recurse -Force $rebuilt
    }
    New-Item -ItemType Directory -Force -Path $rebuilt | Out-Null
}

function Get-VerifiedDownload {
    param(
        [string]$Url,
        [string]$ExpectedSha256,
        [string]$Destination
    )

    if (Test-Path $Destination) {
        $cachedHash = (Get-FileHash -Algorithm SHA256 -Path $Destination).Hash
        if ($cachedHash -eq $ExpectedSha256) {
            Write-Host "  cached + verified: $Destination"
            return
        }
        Write-Warning "  cached file hash mismatch - deleting and re-downloading: $Destination"
        Remove-Item -Force $Destination
    }

    Write-Host "  downloading $Url"
    $temporary = "$Destination.partial"
    if (Test-Path $temporary) {
        Remove-Item -Force $temporary
    }
    Invoke-WebRequest -Uri $Url -OutFile $temporary -UseBasicParsing

    $actualHash = (Get-FileHash -Algorithm SHA256 -Path $temporary).Hash
    if ($actualHash -ne $ExpectedSha256) {
        Remove-Item -Force $temporary
        throw "SHA256 mismatch for $Url : expected $ExpectedSha256, got $actualHash. Refusing to package an unverified runtime."
    }

    Move-Item -Force $temporary $Destination
    Write-Host "  verified SHA256 $actualHash"
}

Write-Host "PostgreSQL $pgVersion binaries:"
$pgZip = Join-Path $downloadDirectory "postgresql-$pgVersion-windows-x64-binaries.zip"
Get-VerifiedDownload -Url $pgUrl -ExpectedSha256 $pgSha256 -Destination $pgZip

Write-Host "TimescaleDB $tsVersion (PG18, Windows x64):"
$tsZip = Join-Path $downloadDirectory "timescaledb-$tsVersion-postgresql-18-windows-amd64.zip"
Get-VerifiedDownload -Url $tsUrl -ExpectedSha256 $tsSha256 -Destination $tsZip

foreach ($carried in $tsCarried) {
    if ($carried.Version -eq $tsVersion) {
        throw "The carried TimescaleDB list names $tsVersion, the bundle's own version; carried builds are the ones it replaced."
    }
    Write-Host "Carried TimescaleDB $($carried.Version) (PG18, Windows x64):"
    $carried.Zip = Join-Path $downloadDirectory "timescaledb-$($carried.Version)-postgresql-18-windows-amd64.zip"
    Get-VerifiedDownload -Url $carried.Url -ExpectedSha256 $carried.Sha256 -Destination $carried.Zip
}

Write-Host "Extracting..."
$pgExtract = Join-Path $extractDirectory 'pg'
$tsExtract = Join-Path $extractDirectory 'ts'
[System.IO.Compression.ZipFile]::ExtractToDirectory($pgZip, $pgExtract)
[System.IO.Compression.ZipFile]::ExtractToDirectory($tsZip, $tsExtract)

$pgSource = Join-Path $pgExtract 'pgsql'
if (-not (Test-Path (Join-Path $pgSource 'bin\initdb.exe'))) {
    throw "The EDB archive did not contain pgsql\bin\initdb.exe - its layout changed; update this script."
}
$tsSource = Join-Path $tsExtract 'timescaledb'
if (-not (Test-Path (Join-Path $tsSource 'timescaledb.control'))) {
    throw "The TimescaleDB archive did not contain timescaledb\timescaledb.control - its layout changed; update this script."
}

Write-Host "Assembling pg-runtime\pgsql (bin + lib + share, TimescaleDB merged)..."
$runtimeRoot = Join-Path $assembleDirectory 'pg-runtime'
$pgsqlTarget = Join-Path $runtimeRoot 'pgsql'
New-Item -ItemType Directory -Force -Path $pgsqlTarget | Out-Null

foreach ($keep in @('bin', 'lib', 'share')) {
    Copy-Item -Recurse -Path (Join-Path $pgSource $keep) -Destination (Join-Path $pgsqlTarget $keep)
}

# Bundle the Microsoft Visual C++ runtime beside the PG binaries. EDB's PostgreSQL build links the
# MSVC runtime, which a clean Windows Server does NOT ship - without these, postgres.exe/initdb.exe
# fail to launch with 0xC0000135 (STATUS_DLL_NOT_FOUND) and managed mode never starts (verified on a
# fresh Windows Server 2022). App-local deployment (DLLs next to postgres.exe) keeps pg-runtime.zip
# self-sufficient on a bare OS, matching Darling's zero-download deploy model. Sourced from the build
# machine's System32 (the redistributable runtime; CI runners and dev boxes both have it) - fail hard
# if absent so a broken bundle never ships.
$vcRuntimeDlls = @('vcruntime140.dll', 'vcruntime140_1.dll', 'msvcp140.dll')
$binTarget = Join-Path $pgsqlTarget 'bin'
foreach ($dll in $vcRuntimeDlls) {
    $vcSource = Join-Path $env:SystemRoot "System32\$dll"
    if (-not (Test-Path $vcSource)) {
        throw "MSVC runtime $dll not found at $vcSource - install the Visual C++ Redistributable on the build machine; pg-runtime.zip needs it beside postgres.exe."
    }
    Copy-Item -Path $vcSource -Destination $binTarget
}

$extensionTarget = Join-Path $pgsqlTarget 'share\extension'
New-Item -ItemType Directory -Force -Path $extensionTarget | Out-Null
Copy-Item -Path (Join-Path $tsSource 'timescaledb*.dll') -Destination (Join-Path $pgsqlTarget 'lib')
Copy-Item -Path (Join-Path $tsSource 'timescaledb.control') -Destination $extensionTarget
Copy-Item -Path (Join-Path $tsSource 'timescaledb--*.sql') -Destination $extensionTarget

# Carried builds: the two versioned libraries by EXACT name, nothing else. A glob here would also copy
# that release's loader (timescaledb.dll) over the bundle's own, and its control file would move
# default_version back; both are checked below.
$carriedFiles = @()
foreach ($carried in $tsCarried) {
    $carriedExtract = Join-Path $extractDirectory "ts-carried-$($carried.Version)"
    [System.IO.Compression.ZipFile]::ExtractToDirectory($carried.Zip, $carriedExtract)
    foreach ($name in @("timescaledb-$($carried.Version).dll", "timescaledb-tsl-$($carried.Version).dll")) {
        $carriedSource = Join-Path $carriedExtract "timescaledb\$name"
        if (-not (Test-Path $carriedSource)) {
            throw "The carried TimescaleDB $($carried.Version) archive has no timescaledb\$name - its layout changed; update this script."
        }
        Copy-Item -Path $carriedSource -Destination (Join-Path $pgsqlTarget 'lib')
        $carriedFiles += "lib\$name"
    }
}

# Sanity: everything DarlingManagedPostgres and TimescaleSupport depend on must be present.
$requiredFiles = @(
    'bin\initdb.exe',
    'bin\pg_ctl.exe',
    'bin\postgres.exe',
    'bin\libpq.dll',
    'bin\vcruntime140.dll',
    'bin\vcruntime140_1.dll',
    'bin\msvcp140.dll',
    'lib\timescaledb.dll',
    'lib\pg_stat_statements.dll',
    'lib\auto_explain.dll',
    'lib\pg_prewarm.dll',
    "lib\timescaledb-$tsVersion.dll",
    "lib\timescaledb-tsl-$tsVersion.dll",
    'share\extension\timescaledb.control',
    "share\extension\timescaledb--$tsVersion.sql"
) + $carriedFiles
foreach ($required in $requiredFiles) {
    if (-not (Test-Path (Join-Path $pgsqlTarget $required))) {
        throw "Assembled runtime is missing $required - refusing to package."
    }
}

# The bundle's identity survives the carried builds: its own loader, and a control file that still
# installs and updates to $tsVersion.
$bundledLoader = (Get-FileHash -Algorithm SHA256 -Path (Join-Path $pgsqlTarget 'lib\timescaledb.dll')).Hash
$pinnedLoader = (Get-FileHash -Algorithm SHA256 -Path (Join-Path $tsSource 'timescaledb.dll')).Hash
if ($bundledLoader -ne $pinnedLoader) {
    throw "lib\timescaledb.dll is not the TimescaleDB $tsVersion loader - a carried build overwrote it."
}
$controlText = Get-Content -Raw -Path (Join-Path $pgsqlTarget 'share\extension\timescaledb.control')
if ($controlText -notmatch "(?m)^\s*default_version\s*=\s*'$([regex]::Escape($tsVersion))'") {
    throw "timescaledb.control's default_version is not $tsVersion - refusing to package."
}

$zipPath = Join-Path $OutputDirectory 'pg-runtime.zip'
Write-Host "Zipping to $zipPath ..."
if (Test-Path $zipPath) {
    Remove-Item -Force $zipPath
}
[System.IO.Compression.ZipFile]::CreateFromDirectory(
    $runtimeRoot, $zipPath, [System.IO.Compression.CompressionLevel]::Optimal, $false)

$zipInfo = Get-Item $zipPath
$zipHash = (Get-FileHash -Algorithm SHA256 -Path $zipPath).Hash
Write-Host ""
Write-Host "pg-runtime.zip ready:"
Write-Host "  path   : $($zipInfo.FullName)"
Write-Host ("  size   : {0:N1} MB" -f ($zipInfo.Length / 1MB))
Write-Host "  sha256 : $zipHash"
Write-Host "  ship it beside PerformanceMonitor.Darling.Service.exe (postgres.managed = true unpacks it on first run)"

if (-not $KeepWork) {
    Remove-Item -Recurse -Force $extractDirectory
    Remove-Item -Recurse -Force $assembleDirectory
}
else {
    Write-Host "  kept work tree: $runtimeRoot (DARLING_TEST_PGRUNTIME candidate for the gated bootstrap E2E)"
}
