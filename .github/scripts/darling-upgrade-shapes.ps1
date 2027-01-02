<#
.SYNOPSIS
  Runs ONE leg of the Darling upgrade-shape check (#5627): builds an older install the way an operator would
  have, then runs this checkout's install-darling.ps1 or upgrade-darling.ps1 over it and fails the leg, with a
  one-line reason, when the outcome is not the expected one.

.DESCRIPTION
  Called by .github/workflows/darling-upgrade-shapes.yml, one leg per job, on an elevated hosted Windows runner.
  The older install is the REAL release: its zip is downloaded, its own install-darling.ps1 runs, and its
  service is started until it has extracted pg-runtime (pg-runtime.stamp), then stopped. Nothing about the
  base is built by hand, because the owner of the extracted files is whatever account ran the service when it
  extracted them, and that is the thing the install/upgrade pre-lock check has to judge correctly.

  Shapes (the leg name is <shape>-<script>, or <shape>-<script>-pwsh when the script under test runs in PowerShell 7,
  #6982; every other leg runs it in Windows PowerShell 5.1, and the released base installs always run in 5.1):
    U1  current release in C:\Program Files\PerformanceMonitorDarling, service stopped.      must PASS
        The folder also holds a hand-named darling.json.bak-before-edit, service-owned after the
        base install and its service start (#5649); it must not refuse either script.
    U2  as U1 without the backup file, service logon changed to a non-default local account and started once on it.  must PASS
    U3  as U1 without the backup file, service deleted. install-darling.ps1 must PASS; upgrade-darling.ps1 has no
        service to upgrade and must say so, without listing the product's own files.
    U4  pre-3.9 release in C:\PerformanceMonitorDarling. install-darling.ps1 must REFUSE, list only the
        folder's own write entry, and print the move steps.
#>
param(
    [Parameter(Mandatory)][ValidateSet('U1-install', 'U1-upgrade', 'U2-install', 'U2-upgrade', 'U3-install', 'U3-upgrade', 'U4-install', 'U1-install-pwsh', 'U1-upgrade-pwsh', 'U2-upgrade-pwsh')][string]$Leg,
    [Parameter(Mandatory)][string]$Workspace,
    [Parameter(Mandatory)][string]$OldVersion
)
$ErrorActionPreference = 'Continue'
$shape, $which, $shellSuffix = $Leg.Split('-')
# #6982: the shell the script under test runs in. The released base installs stay in Windows PowerShell 5.1 (that is what a
# release's own install did), so only the calls that run the script under test pass this.
$shell = if ($shellSuffix -eq 'pwsh') { 'pwsh' } else { 'powershell' }
$svc = 'PerformanceMonitor Darling'
$HandNamedBackupName = 'darling.json.bak-before-edit'
$work = 'C:\darling-shapes-work'
$repo = if ($env:GITHUB_REPOSITORY) { $env:GITHUB_REPOSITORY } else { 'erikdarlingdata/PerformanceMonitor' }
$tools = Join-Path $Workspace 'Darling\tools'
$clock = [System.Diagnostics.Stopwatch]::StartNew()
New-Item -ItemType Directory -Force -Path $work | Out-Null

function Say([string]$t) { Write-Host ''; Write-Host "##### $t" }

function Fail-Leg([string]$reason) {
    Write-Host "::error title=$Leg::$reason"
    Write-Host "RESULT ${Leg}: FAIL - $reason"
    if ($env:GITHUB_STEP_SUMMARY) { "- $Leg - FAIL - $reason" | Out-File -FilePath $env:GITHUB_STEP_SUMMARY -Append -Encoding utf8 }
    exit 1
}

# A release zip is run elevated, so its SHA-256 is compared with the release's own SHA256SUMS.txt (a release asset
# that lists every zip the release ships) before anything is extracted. A release with no checksum file, one that does
# not list the zip exactly once, or a hash that differs fails the leg, and the zip is deleted.
function Assert-ZipChecksum([string]$version, [string]$zip) {
    $sums = Join-Path $work "SHA256SUMS-$version.txt"
    if (-not (Test-Path $sums)) {
        gh release download "v$version" -R $repo -p 'SHA256SUMS.txt' -O $sums --clobber
        if ($LASTEXITCODE -ne 0) { Fail-Leg "the $version release ships no SHA256SUMS.txt to check its zip against" }
    }
    $name = Split-Path -Leaf $zip
    $expected = @()
    foreach ($line in (Get-Content -LiteralPath $sums)) {
        if ($line -match '^\s*([0-9a-fA-F]{64})\s+\*?(\S+)\s*$' -and $Matches[2] -eq $name) { $expected += $Matches[1] }
    }
    if ($expected.Count -ne 1) { Fail-Leg "SHA256SUMS.txt of the $version release lists $name $($expected.Count) times, expected once" }
    $actual = (Get-FileHash -LiteralPath $zip -Algorithm SHA256).Hash
    if ($actual -ne $expected[0]) {
        Remove-Item -LiteralPath $zip -Force -ErrorAction SilentlyContinue
        Fail-Leg "$name does not match the SHA-256 in the $version release's SHA256SUMS.txt"
    }
    Write-Host "checksum ok: $name $actual"
}

# The newest published full release. One without the zip or its checksum file is passed over, because those are
# uploaded some time after a release is published.
function Select-CurrentRelease($releases) {
    $ready = foreach ($r in $releases) {
        if ($r.draft -or $r.prerelease -or $r.tag_name -notmatch '^v(\d+\.\d+\.\d+)$') { continue }
        $version = $Matches[1]
        # GitHub lists an asset by name while its upload runs or after it failed, so the name alone is not enough.
        $whole = @($r.assets | Where-Object { $_.state -eq 'uploaded' -and $_.size -gt 0 }).name
        if ($whole -contains "PerformanceMonitorDarling-$version.zip" -and $whole -contains 'SHA256SUMS.txt') { [version]$version }
    }
    if ($ready) { ($ready | Sort-Object -Descending | Select-Object -First 1).ToString() }
}

function Get-CurrentRelease {
    $json = gh api "repos/$repo/releases?per_page=30"
    if ($LASTEXITCODE -ne 0) { Fail-Leg 'could not list the published releases' }
    $version = Select-CurrentRelease ($json | ConvertFrom-Json)
    if (-not $version) { Fail-Leg 'no published full release has the Darling zip and its SHA256SUMS.txt' }
    return $version
}

function Get-Zip([string]$version) {
    $zip = Join-Path $work "PerformanceMonitorDarling-$version.zip"
    if (-not (Test-Path $zip)) {
        gh release download "v$version" -R $repo -p "PerformanceMonitorDarling-$version.zip" -D $work --clobber
        if ($LASTEXITCODE -ne 0) { Fail-Leg "could not download the $version release zip" }
    }
    Assert-ZipChecksum $version $zip
    return $zip
}

# Runs a script in Windows PowerShell 5.1 (the engine an operator's elevated prompt starts), or in PowerShell 7 when
# -Shell is pwsh (#6982), and returns its exit code and stdout. A 5.1 child started from pwsh inherits pwsh's
# PSModulePath and then cannot load Get-Acl, so it is given the machine value; a pwsh child keeps the inherited one.
# The code comes back as text so 'TIMEOUT' and a number compare the same way.
function Run-Script([string]$script, [string[]]$scriptArgs, [string]$tag, [int]$timeoutSec = 900, [string]$Shell = 'powershell') {
    $exe = if ($Shell -eq 'pwsh') { 'pwsh.exe' } else { 'powershell.exe' }
    $out = Join-Path $work "$tag.out.txt"; $err = Join-Path $work "$tag.err.txt"
    $argList = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "`"$script`"") + $scriptArgs
    Write-Host "RUN $exe $($argList -join ' ')"
    $savedModulePath = $env:PSModulePath
    if ($Shell -ne 'pwsh') { $env:PSModulePath = [Environment]::GetEnvironmentVariable('PSModulePath', 'Machine') }
    $p = Start-Process -FilePath $exe -ArgumentList $argList -RedirectStandardOutput $out -RedirectStandardError $err -PassThru -NoNewWindow
    $null = $p.Handle
    $env:PSModulePath = $savedModulePath
    if (-not $p.WaitForExit($timeoutSec * 1000)) { try { $p.Kill() } catch { }; $code = 'TIMEOUT' }
    else { $p.WaitForExit(); $code = [string]$p.ExitCode }
    $text = if (Test-Path $out) { (Get-Content $out -Raw) } else { '' }
    Write-Host "----- stdout of $tag (exit code: $code) -----"
    if (Test-Path $out) { Get-Content $out -TotalCount 80 | ForEach-Object { Write-Host $_ } }
    if ((Test-Path $err) -and (Get-Item $err).Length -gt 0) { Write-Host "----- stderr of $tag -----"; Get-Content $err -TotalCount 30 | ForEach-Object { Write-Host $_ } }
    return [pscustomobject]@{ Code = $code; Text = [string]$text }
}

function Stop-Darling {
    $s = Get-Service -Name $svc -ErrorAction SilentlyContinue
    if ($s -and $s.Status -ne 'Stopped') {
        try { Stop-Service -Name $svc -Force -ErrorAction Stop; $s.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(180)) } catch { Write-Host "Stop-Service: $_" }
    }
    Get-Service -Name $svc -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "service now: $($_.Status)" }
}

# Installs <version> into <root> the way an operator does (extract, write darling.json, run its install script) and
# lets the SERVICE extract pg-runtime. A base without pg-runtime.stamp is not the shape under test, so it fails the leg.
function New-Base([string]$version, [string]$root, [bool]$acceptWritable, [bool]$handNamedBackup = $false) {
    Say "BASE: install $version into $root"
    $zip = Get-Zip $version
    New-Item -ItemType Directory -Force -Path $root | Out-Null
    tar -xf $zip -C $root
    $cfg = '{ "postgres": { "managed": true, "port": 5641, "dataDirectory": null, "connectAs": "admin" }, "servers": [ { "name": "nosuch", "host": "nosuch.invalid", "auth": "integrated" } ] }'
    Set-Content -LiteralPath (Join-Path $root 'darling.json') -Value $cfg
    # #5649: a backup the operator named by hand, put there before the base install so the release's own install
    # script and the service (both harden every darling.json.bak-* file) make it service-owned, the way a real one is
    # after a service start. The script under test must then accept it.
    if ($handNamedBackup) { Set-Content -LiteralPath (Join-Path $root $HandNamedBackupName) -Value $cfg }
    $script = Join-Path $root 'install-darling.ps1'
    $declared = @(Select-String -LiteralPath $script -Pattern '^\s*\[switch\]\$(\w+)' | ForEach-Object { $_.Matches[0].Groups[1].Value })
    $a = @(); foreach ($w in 'SkipPreflight', 'NoShortcuts') { if ($declared -contains $w) { $a += "-$w" } }
    if ($acceptWritable -and $declared -contains 'AcceptWritableExtraction') { $a += '-AcceptWritableExtraction' }
    $r = Run-Script $script $a "base-$version-install" 600
    if ($r.Code -ne 0) { Fail-Leg "the $version base install exited with $($r.Code)" }

    $stamp = Join-Path $root 'pg-runtime\pg-runtime.stamp'
    $deadline = (Get-Date).AddMinutes(6)
    while (-not (Test-Path -LiteralPath $stamp) -and (Get-Date) -lt $deadline) { Start-Sleep -Seconds 5 }
    if (-not (Test-Path -LiteralPath $stamp)) {
        Get-ChildItem 'C:\ProgramData\PerformanceMonitorDarling\logs' -ErrorAction SilentlyContinue | Select-Object -Last 2 | ForEach-Object { Write-Host "log $($_.FullName)"; Get-Content $_.FullName -Tail 25 }
        Fail-Leg "the $version service did not extract pg-runtime within 6 minutes"
    }
    Start-Sleep -Seconds 10
    Stop-Darling
    if ($handNamedBackup) {
        # The shape only means something if the file really is the service's now. If the hardening did not make it so,
        # the leg is not testing the refusal it exists to prevent, so it fails here instead of passing for nothing.
        $backup = Join-Path $root $HandNamedBackupName
        if (-not (Test-Path -LiteralPath $backup)) { Fail-Leg "the hand-named backup $HandNamedBackupName is gone from $root after the base install" }
        $owner = (Get-Acl -LiteralPath $backup).GetOwner([System.Security.Principal.SecurityIdentifier])
        $ownerName = try { $owner.Translate([System.Security.Principal.NTAccount]).Value } catch { '(untranslatable)' }
        Write-Host "owner of ${backup}: $ownerName"
        # A 3.10.0 base hardens only the darling.json.bak-yyyyMMdd-HHmmss names (the gap #5649 closes), so it leaves a
        # hand-named backup as it found it. In the field that file is already the service's from an earlier 3.9.0 or
        # older start, so the leg gives it to the service the same way and checks again.
        if ($ownerName -notlike "NT SERVICE\$svc") {
            icacls $backup /setowner "NT SERVICE\$svc" | Out-Host
            $owner = (Get-Acl -LiteralPath $backup).GetOwner([System.Security.Principal.SecurityIdentifier])
            $ownerName = try { $owner.Translate([System.Security.Principal.NTAccount]).Value } catch { '(untranslatable)' }
            Write-Host "owner of ${backup} after setowner: $ownerName"
        }
        if ($ownerName -notlike "NT SERVICE\$svc") { Fail-Leg "the hand-named backup is owned by $ownerName after the base install, not by the service, so the leg would not exercise the check" }
    }
    Write-Host "BASE: $version installed in $root, pg-runtime extracted by its service, service stopped"
}

# The next-release scripts of THIS checkout, laid over the current release's files.
function Add-CurrentBuild([string]$dest) {
    $zip = Get-Zip $CurrentVersion
    tar -xf $zip -C $dest
    foreach ($f in 'install-darling.ps1', 'upgrade-darling.ps1', 'uninstall-darling.ps1', 'darling-install-common.ps1') { Copy-Item -LiteralPath (Join-Path $tools $f) -Destination (Join-Path $dest $f) -Force }
}

# Gives a local account the "Log on as a service" right, which a service needs before it can start under it.
function Grant-ServiceLogonRight([string]$account) {
    $sid = (New-Object System.Security.Principal.NTAccount($account)).Translate([System.Security.Principal.SecurityIdentifier]).Value
    $inf = Join-Path $work 'userrights.inf'; $db = Join-Path $work 'userrights.sdb'
    secedit.exe /export /cfg $inf /areas USER_RIGHTS | Out-Null
    $out = New-Object System.Collections.Generic.List[string]
    $found = $false
    foreach ($line in (Get-Content -LiteralPath $inf)) {
        if ($line -match '^SeServiceLogonRight\s*=') { $out.Add("$line,*$sid"); $found = $true }
        else { $out.Add($line) }
        if (-not $found -and $line -match '^\[Privilege Rights\]') { $out.Add("SeServiceLogonRight = *$sid"); $found = $true }
    }
    Set-Content -LiteralPath $inf -Value $out -Encoding Unicode
    secedit.exe /configure /db $db /cfg $inf /areas USER_RIGHTS | Out-Null
}

function Show-State([string]$root) {
    Say "STATE root=$root"
    icacls $root | Select-Object -First 12
    sc.exe qc $svc
    foreach ($p in @("$root\pg-runtime", "$root\pg-runtime\pg-runtime.stamp", "$root\darling.json")) {
        if (Test-Path -LiteralPath $p) {
            $o = (Get-Acl -LiteralPath $p).GetOwner([System.Security.Principal.SecurityIdentifier])
            $n = try { $o.Translate([System.Security.Principal.NTAccount]).Value } catch { '(untranslatable)' }
            Write-Host "owner of ${p}: $n"
        } else { Write-Host "absent: $p" }
    }
}

function Expect-Success($r, [string]$what) {
    if ($r.Code -ne 0) { Fail-Leg "$what exited with $($r.Code), expected 0" }
    if ($r.Text -match 'Ordinary users can already write|already writable by ordinary users') { Fail-Leg "$what reported an ordinary-user write grant on a folder only administrators can write" }
}

# #6597: both scripts register the service path in quotes, as the MSI does. This reads the real service back
# with sc qc, so it is a check of what Windows holds, not of the script's text.
function Expect-QuotedServicePath([string]$what) {
    $qc = (sc.exe qc $svc | Out-String)
    $line = [regex]::Match($qc, '(?m)^\s*BINARY_PATH_NAME\s*:.*$').Value.Trim()
    Write-Host "after ${what}: $line"
    if ($line -notmatch '^BINARY_PATH_NAME\s*:\s*"') { Fail-Leg "$what left the service path unquoted: $line" }
}

$CurrentVersion = Get-CurrentRelease
Say "LEG $Leg on $([Environment]::OSVersion.VersionString) (current $CurrentVersion, older $OldVersion)"

# -- the base for the shape ----------------------------------------------------------------------------------------
$root = if ($shape -eq 'U4') { 'C:\PerformanceMonitorDarling' } else { 'C:\Program Files\PerformanceMonitorDarling' }
# U1 (both its install and its upgrade leg) carries a hand-named backup in the root (#5649).
New-Base $(if ($shape -eq 'U4') { $OldVersion } else { $CurrentVersion }) $root $false ($shape -eq 'U1')

switch ($shape) {
    'U2' {
        Say 'U2: the service logon becomes a non-default local account and the service runs once on it'
        $account = 'darlingshape'
        $pw = 'Aa1!' + ([guid]::NewGuid().ToString('N'))
        net user $account $pw /add | Out-Null
        Grant-ServiceLogonRight ".\$account"
        # The store's files belong to the previous account. After a logon change the service's own error tells an
        # operator to re-own the store to the new account, so the leg does the same before the service runs on it.
        $store = 'C:\ProgramData\PerformanceMonitorDarling'
        if (Test-Path -LiteralPath $store) {
            icacls $store /setowner ".\$account" /T /C | Select-Object -Last 1 | Out-Host
            icacls $store /grant "${account}:(OI)(CI)F" /T /C | Select-Object -Last 1 | Out-Host
        }
        sc.exe config $svc obj= ".\$account" password= $pw | Out-Host
        try { Start-Service -Name $svc -ErrorAction Stop; (Get-Service -Name $svc).WaitForStatus('Running', [TimeSpan]::FromSeconds(90)) } catch { Write-Host "start on ${account}: $_" }
        Write-Host "service on ${account} after the start attempt: $((Get-Service -Name $svc).Status)"
        Stop-Darling
    }
    'U3' {
        Say 'U3: the service is deleted'
        sc.exe delete $svc | Out-Host
        Start-Sleep -Seconds 3
        if (Get-Service -Name $svc -ErrorAction SilentlyContinue) { Fail-Leg 'the service is still registered after sc.exe delete' }
    }
}

# -- the current build over it, then the script under test ----------------------------------------------------------
if ($which -eq 'install') {
    Add-CurrentBuild $root
    Show-State $root
    Say "RUN this checkout's install-darling.ps1"
    $r = Run-Script (Join-Path $root 'install-darling.ps1') @('-SkipPreflight', '-NoShortcuts') "$Leg-run" -Shell $shell
}
else {
    $stage = 'C:\Program Files\darling-shapes-stage'
    New-Item -ItemType Directory -Force -Path $stage | Out-Null
    Add-CurrentBuild $stage
    Show-State $root
    Say "RUN this checkout's upgrade-darling.ps1"
    $upgradeArgs = @('-SkipHashCheck')
    if ($shape -eq 'U3') {
        # With no service the script cannot find the install root by itself: it must say so and stop.
        $noRoot = Run-Script (Join-Path $stage 'upgrade-darling.ps1') $upgradeArgs "$Leg-noroot" -Shell $shell
        if ($noRoot.Code -eq '0' -or $noRoot.Code -eq 'TIMEOUT') { Fail-Leg "upgrade-darling.ps1 with no service registered and no -InstallRoot exited with $($noRoot.Code), expected a refusal" }
        if ($noRoot.Text -notmatch 'is not installed') { Fail-Leg 'upgrade-darling.ps1 with no service registered and no -InstallRoot did not say the service is not installed' }
        $upgradeArgs += @('-InstallRoot', "`"$root`"")
    }
    if ($shell -eq 'pwsh') {
        # #6982: -Check first. It runs the checks before the service stop plus the backup-folder pre-flight in this shell, changes
        # nothing, and must pass here, where the real upgrade below must then go through the same step.
        $check = Run-Script (Join-Path $stage 'upgrade-darling.ps1') ($upgradeArgs + @('-Check')) "$Leg-check" -Shell $shell
        if ($check.Code -ne 0) { Fail-Leg "upgrade-darling.ps1 -Check under PowerShell 7 exited with $($check.Code), expected 0" }
        if ($check.Text -notmatch 'Pre-flight passed under PowerShell 7\.\S* \(Core edition\)') { Fail-Leg 'upgrade-darling.ps1 -Check under PowerShell 7 did not report a passed pre-flight under PowerShell 7' }
        if ((Get-Service -Name $svc -ErrorAction SilentlyContinue) -and (Get-Service -Name $svc).Status -ne 'Stopped') { Fail-Leg 'upgrade-darling.ps1 -Check started the service' }
        if (Get-ChildItem -LiteralPath $root -Force -Filter '.upgrade-preflight-*' -ErrorAction SilentlyContinue) { Fail-Leg 'upgrade-darling.ps1 -Check left its throwaway folder in the install root' }
    }
    $r = Run-Script (Join-Path $stage 'upgrade-darling.ps1') $upgradeArgs "$Leg-run" -Shell $shell
}

# -- the expectation of the leg ------------------------------------------------------------------------------------
# The expectations are the same in either shell, so the leg's -pwsh suffix is not part of what is switched on.
switch ("$shape-$which") {
    { $_ -in 'U1-install', 'U1-upgrade', 'U2-install', 'U2-upgrade' } {
        Expect-Success $r "$which-darling.ps1"
        # The upgrade legs start from a service a released install script registered bare, so this also proves the upgrade fixes it.
        Expect-QuotedServicePath "$which-darling.ps1"
        if ($shape -eq 'U1') {
            # #5649: the service-owned hand-named backup does not refuse the run (Expect-Success above) and stays where it was.
            if (-not (Test-Path -LiteralPath (Join-Path $root $HandNamedBackupName))) { Fail-Leg "$which-darling.ps1 removed the hand-named backup $HandNamedBackupName" }
        }
    }
    'U3-install' {
        Expect-Success $r 'install-darling.ps1'
        if (-not (Get-Service -Name $svc -ErrorAction SilentlyContinue)) { Fail-Leg 'install-darling.ps1 exited 0 but left no service registered' }
        Expect-QuotedServicePath 'install-darling.ps1'
    }
    'U3-upgrade' {
        # With no service there is nothing to stop and start around the copy: the script says so and exits non-zero.
        if ($r.Code -eq 0 -or $r.Code -eq 'TIMEOUT') { Fail-Leg "upgrade-darling.ps1 with no service registered exited with $($r.Code), expected a refusal" }
        if ($r.Text -notmatch 'not registered on this machine|is not installed') { Fail-Leg 'upgrade-darling.ps1 with no service registered did not say the service is missing' }
        if ($r.Text -match 'owned by NT SERVICE|already writable by ordinary users|Ordinary users can already write') { Fail-Leg 'upgrade-darling.ps1 with no service registered listed the product''s own files or an ordinary-user write grant' }
    }
    'U4-install' {
        if ($r.Code -eq 0 -or $r.Code -eq 'TIMEOUT') { Fail-Leg "install-darling.ps1 over a pre-3.9 folder under C:\ exited with $($r.Code), expected a refusal" }
        if ($r.Text -match 'owned by NT SERVICE') { Fail-Leg 'the refusal lists files owned by the product''s own service account' }
        if ($r.Text -match 'and \d+ more') { Fail-Leg 'the refusal lists more than the folder''s own write entry' }
        $findings = @([regex]::Matches($r.Text, '(?m)^\s{2}\S.* on C:\\PerformanceMonitorDarling\s*$'))
        if ($findings.Count -ne 1) { Fail-Leg "the refusal lists $($findings.Count) write entries on the root folder, expected exactly 1" }
        $otherLines = @([regex]::Matches($r.Text, '(?m)^\s{2}\S.* on [A-Za-z]:\\.*$') | Where-Object { $_.Value -notmatch 'on C:\\PerformanceMonitorDarling\s*$' })
        if ($otherLines.Count -gt 0) { Fail-Leg "the refusal lists an entry other than the root folder: $($otherLines[0].Value.Trim())" }
        if ($r.Text -notmatch [regex]::Escape('C:\Program Files')) { Fail-Leg 'the refusal does not name C:\Program Files as the place to move to' }
        if ($r.Text -notmatch 'darling\.json') { Fail-Leg 'the refusal does not say to carry darling.json over' }
    }
}

$secs = [int]$clock.Elapsed.TotalSeconds
Write-Host "RESULT ${Leg}: PASS (${secs}s)"
if ($env:GITHUB_STEP_SUMMARY) { "- $Leg - PASS (${secs}s)" | Out-File -FilePath $env:GITHUB_STEP_SUMMARY -Append -Encoding utf8 }
# The step's exit code is the last native command's unless the script says otherwise (a leg's sc.exe or icacls call
# can leave a non-zero code behind), and every expectation above has already failed the leg by now.
exit 0
