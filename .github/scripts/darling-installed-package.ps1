<#
.SYNOPSIS
  #12000: installs the Darling zip THIS run built on a hosted Windows runner, points it at a live SQL Server and checks what an
  operator would check by hand: collection, settings that survive a restart and a kill, the command line, secrets in files,
  the Exporter against the store, and uninstall with and without the purge.

.DESCRIPTION
  The workflow (darling-installed-package.yml) builds the zip and the Exporter publish and passes their paths in. This script
  does everything else, in this order:
    1  SQL Server Express silently, a SQL login whose password the job makes and masks
    2  install-darling.ps1 over the zip, a darling.json that names that server
    3  collection rows and no ERROR row in the collection log
    4  settings written through the Web API and MCP, found again after a service restart and after the process is killed
    5  the command line verbs with good and bad values, their exit codes
    6  the passwords and tokens this job made, scanned for in the logs, darling.json and the diagnostics bundle
    7  the Exporter's tests, then an export from this store compared with the store's own row counts
    8  uninstall that keeps the data, install again, the old rows, uninstall with the purge
  A check that fails is recorded and the script goes on, so one run shows every failure. The script exits 1 when any check failed.
  Waits are bounded polls on a condition, never a fixed sleep.
#>
param(
    [Parameter(Mandatory)] [string]$Workspace,
    [Parameter(Mandatory)] [string]$ZipPath,
    [Parameter(Mandatory)] [string]$ExporterDir,
    [string]$WorkDir = 'C:\darling-installed-package',
    # Fails a check on purpose, to show that the job can go red (#12000). Normal runs leave it empty.
    [ValidateSet('', 'row-count')] [string]$Sabotage = ''
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$installDir = 'C:\Program Files\PerformanceMonitorDarling'
$dataDir = 'C:\ProgramData\PerformanceMonitorDarling'
$svcName = 'PerformanceMonitor Darling'
$exe = Join-Path $installDir 'PerformanceMonitor.Darling.Service.exe'
$cfgPath = Join-Path $installDir 'darling.json'
$mcpPort = 5152
$webPort = 5153
$pgPort = 5641

$script:failures = New-Object System.Collections.Generic.List[string]
$script:secrets = [ordered]@{}
$script:mcpSid = $null
$script:webSession = $null

New-Item -ItemType Directory -Force -Path $WorkDir | Out-Null
$cliDir = Join-Path $WorkDir 'cli'
New-Item -ItemType Directory -Force -Path $cliDir | Out-Null

function Say([string]$t) { Write-Host ''; Write-Host "##### $t" }

function Check([string]$what, [object]$ok, [string]$detail = '') {
    # A -match against a list returns the matching items: any item counts as true, none as false.
    if ([bool]$ok) { Write-Host "  [PASS] $what" }
    else {
        Write-Host "  [FAIL] $what $detail"
        $script:failures.Add("$what $detail")
        Write-Host "::error::$what $detail"
    }
}

function New-Secret([int]$len = 32) {
    $chars = [char[]]((48..57) + (65..90) + (97..122))
    $bytes = New-Object byte[] $len
    [System.Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
    $s = -join ($bytes | ForEach-Object { $chars[$_ % $chars.Length] })
    Write-Host "::add-mask::$s"
    $s
}

# Polls a condition on a bound. Returns the condition's last value ($true when it held), never sleeps a fixed time.
function Wait-Until([scriptblock]$Condition, [int]$TimeoutSec, [string]$What, [int]$EverySec = 5) {
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($true) {
        $v = $false
        try { $v = & $Condition } catch { $v = $false }
        if ($v) { Write-Host "  waited $([int]$sw.Elapsed.TotalSeconds)s for $What"; return $true }
        if ($sw.Elapsed.TotalSeconds -ge $TimeoutSec) { Write-Host "  gave up after ${TimeoutSec}s waiting for $What"; return $false }
        Start-Sleep -Seconds $EverySec
    }
}

function Find-Secret([string]$text) {
    foreach ($k in $script:secrets.Keys) {
        $v = $script:secrets[$k]
        if ($v -and $text.Contains($v)) { return $k }
    }
    return $null
}

function Mask([string]$text) {
    foreach ($k in $script:secrets.Keys) {
        $v = $script:secrets[$k]
        if ($v) { $text = $text.Replace($v, "<$k>") }
    }
    $text
}

# ---------- 1. SQL Server ----------

function Install-SqlServer {
    Say '1. SQL Server 2022 Express'
    $dl = Join-Path $WorkDir 'sqlsetup'
    New-Item -ItemType Directory -Force -Path $dl | Out-Null
    # SQL Server 2022 Express RTM, the full offline media on Microsoft's download host (16.0.1000.6, 279293816 bytes). The pin is the
    # file's SHA256, checked below, and the file must also carry a valid Microsoft Authenticode signature. The web installer's own
    # link is not used: it moves to the newest release (it served 17.x in #12000), so it pins nothing. To move to another release,
    # change the URL, the version and the hash together.
    $url = 'https://download.microsoft.com/download/3/8/d/38de7036-2433-4207-8eae-06e247e17b25/SQLEXPR_x64_ENU.exe'
    $pinnedSha256 = '2E61C8BBDE6021F9026C54AD9DB4BBB1227E68761D4C00A6A50A2C70FE7AFE05'
    $pinnedVersion = '16.0.1000.6'
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $media = Get-Item (Join-Path $dl 'SQLEXPR_x64_ENU.exe') -ErrorAction SilentlyContinue
    if (-not $media) {
        Invoke-WebRequest -Uri $url -OutFile (Join-Path $dl 'SQLEXPR_x64_ENU.exe')
        $media = Get-Item (Join-Path $dl 'SQLEXPR_x64_ENU.exe')
    }
    Write-Host "  media download took $([int]$sw.Elapsed.TotalSeconds)s"
    $hash = (Get-FileHash $media.FullName -Algorithm SHA256).Hash
    if ($hash -ne $pinnedSha256) { Remove-Item $media.FullName -Force; throw "SQL Server media hash $hash is not the pinned $pinnedSha256" }
    $msig = Get-AuthenticodeSignature $media.FullName
    if ($msig.Status -ne 'Valid' -or $msig.SignerCertificate.Subject -notmatch 'O=Microsoft Corporation') { throw "media signature not trusted: $($msig.Status)" }
    $ver = (Get-Item $media.FullName).VersionInfo.ProductVersion
    Write-Host "  media $($media.Name) $ver sha256 $hash signed by $($msig.SignerCertificate.Subject)"
    if ($ver -ne $pinnedVersion) { throw "unexpected engine version $ver" }

    $script:secrets['sa-password'] = (New-Secret 24) + 'aZ1'
    Write-Host "::add-mask::$($script:secrets['sa-password'])"
    $sw.Restart()
    $args2 = @('/Q', '/ACTION=Install', '/IACCEPTSQLSERVERLICENSETERMS', '/FEATURES=SQLENGINE', '/INSTANCENAME=MSSQLSERVER', '/SECURITYMODE=SQL',
        "/SAPWD=$($script:secrets['sa-password'])", '/SQLSYSADMINACCOUNTS=BUILTIN\Administrators', '/TCPENABLED=1', '/UPDATEENABLED=0')
    $p = Start-Process -FilePath $media.FullName -ArgumentList $args2 -Wait -PassThru
    Write-Host "  setup exit $($p.ExitCode) after $([int]$sw.Elapsed.TotalSeconds)s"
    if ($p.ExitCode -ne 0 -and $p.ExitCode -ne 3010) {
        Get-ChildItem 'C:\Program Files\Microsoft SQL Server\*\Setup Bootstrap\Log\Summary.txt' -ErrorAction SilentlyContinue | ForEach-Object { Get-Content $_.FullName -TotalCount 60 }
        throw "SQL Server setup failed with $($p.ExitCode)"
    }
    Import-Module SqlServer -ErrorAction Stop
    $up = Wait-Until { (Get-Service MSSQLSERVER).Status -eq 'Running' -and
            (Invoke-Sqlcmd -ServerInstance '127.0.0.1' -Username sa -Password $script:secrets['sa-password'] -TrustServerCertificate -Query 'select 1 as ok').ok -eq 1 } 180 'SQL Server to accept the sa login'
    if (-not $up) { throw 'SQL Server did not come up' }

    $script:secrets['sql-login-password'] = (New-Secret 24) + 'aZ1'
    Write-Host "::add-mask::$($script:secrets['sql-login-password'])"
    $q = "CREATE LOGIN [darling_ci] WITH PASSWORD = N'$($script:secrets['sql-login-password'])', CHECK_POLICY = OFF;"
    Invoke-Sqlcmd -ServerInstance '127.0.0.1' -Username sa -Password $script:secrets['sa-password'] -TrustServerCertificate -Query $q
    Check 'the SQL login exists' $true
}

# ---------- 2. install ----------

function Invoke-Cli {
    # Runs the installed service exe with a verb. Output goes to a file, is scanned for the secrets and shown masked.
    param([string]$Name, [string[]]$CliArgs, [string]$Stdin = $null, [string]$Expect = 'zero', [int]$Show = 12)
    $out = Join-Path $cliDir "$Name.txt"
    if ($null -ne $Stdin) { $raw = $Stdin | & $exe @CliArgs 2>&1 | ForEach-Object { "$_" } }
    else { $raw = & $exe @CliArgs 2>&1 | ForEach-Object { "$_" } }
    $code = $LASTEXITCODE
    $text = ($raw -join "`n")
    Set-Content -Path $out -Value $text -Encoding utf8
    $leak = Find-Secret $text
    Write-Host "=== $Name ($($CliArgs -join ' ')) -> exit $code"
    (Mask $text) -split "`n" | Select-Object -First $Show | ForEach-Object { Write-Host ("    " + $_.Substring(0, [Math]::Min(220, $_.Length))) }
    if ($leak) { Check "$Name prints no secret" $false "(it printed the $leak)" }
    $ok = if ($Expect -eq 'zero') { $code -eq 0 } else { $code -ne 0 }
    Check "$Name exit code is $(if ($Expect -eq 'zero') { '0' } else { 'not 0' })" $ok "(exit $code)"
    [pscustomobject]@{ Code = $code; Text = $text }
}

function Install-Package {
    Say '2. Install the zip'
    if (Test-Path $installDir) { throw "$installDir already exists on this runner" }
    New-Item -ItemType Directory -Force -Path $installDir | Out-Null
    Expand-Archive -Path $ZipPath -DestinationPath $installDir -Force
    Get-ChildItem $installDir -File | Where-Object { $_.Name -notmatch '\.(dll|pdb)$' } | ForEach-Object { Write-Host "  $($_.Name) $($_.Length)" }

    $script:secrets['web-token'] = New-Secret 40
    $script:secrets['mcp-token'] = New-Secret 40
    $sqlBlob = ($script:secrets['sql-login-password'] | & $exe --encrypt-password).Trim()
    Check 'encrypt-password writes a blob' ($LASTEXITCODE -eq 0 -and $sqlBlob.Length -gt 20 -and -not $sqlBlob.Contains($script:secrets['sql-login-password']))
    $webBlob = ($script:secrets['web-token'] | & $exe --encrypt-password).Trim()
    $mcpBlob = ($script:secrets['mcp-token'] | & $exe --encrypt-password).Trim()
    $cfg = [ordered]@{
        postgres = @{ managed = $true; port = $pgPort }
        servers  = @(@{ name = 'ci-sql'; host = '127.0.0.1'; auth = 'sql'; username = 'darling_ci'; encryptedPassword = $sqlBlob; trustServerCertificate = $true; excludedDatabases = @() })
        web      = @{ enabled = $true; port = $webPort; allowAdminWrites = $true; network = @{ encryptedToken = $webBlob } }
        mcp      = @{ enabled = $true; port = $mcpPort; allowWrites = $true; allowServerAdmin = $true; network = @{ encryptedToken = $mcpBlob } }
    }
    $cfg | ConvertTo-Json -Depth 8 | Set-Content -Path $cfgPath -Encoding utf8

    # The grant script the product prints for this login, run as the sysadmin: what an operator does before the first start.
    $grant = Join-Path $WorkDir 'grant.sql'
    & $exe --grant-script --host 127.0.0.1 --auth sql --username darling_ci 2>$null | Set-Content -Path $grant -Encoding utf8
    Check 'grant-script prints a script' ($LASTEXITCODE -eq 0 -and (Get-Item $grant).Length -gt 200) "(exit $LASTEXITCODE)"
    Invoke-Sqlcmd -ServerInstance '127.0.0.1' -Username sa -Password $script:secrets['sa-password'] -TrustServerCertificate -InputFile $grant -QueryTimeout 120
    Check 'the grant script ran' $true

    $log = Join-Path $WorkDir 'install.log'
    $sw = [Diagnostics.Stopwatch]::StartNew()
    Push-Location $installDir
    try { & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $installDir 'install-darling.ps1') -SkipPreflight -NoShortcuts -NoOperatorPrompt *> $log; $code = $LASTEXITCODE }
    finally { Pop-Location }
    Get-Content $log -Tail 15 | ForEach-Object { Write-Host "    $_" }
    Check 'install-darling.ps1 exits 0' ($code -eq 0) "(exit $code after $([int]$sw.Elapsed.TotalSeconds)s)"
    Check 'the service is running' ((Get-Service $svcName -ErrorAction SilentlyContinue).Status -eq 'Running')
    $up = Wait-Until { (Get-NetTCPConnection -State Listen -LocalPort $mcpPort, $webPort -ErrorAction SilentlyContinue | Measure-Object).Count -ge 2 } 300 "ports $mcpPort and $webPort to listen"
    if (-not $up) { throw 'the service never listened on its MCP and web ports' }
    Invoke-Cli -Name 'validate-config' -CliArgs @('--validate-config') | Out-Null
}

# ---------- MCP and web helpers ----------

function Invoke-Mcp([string]$method, $params, [string]$tok = $script:secrets['mcp-token']) {
    $h = @{ Authorization = "Bearer $tok"; Accept = 'application/json, text/event-stream' }
    if ($script:mcpSid) { $h['Mcp-Session-Id'] = $script:mcpSid }
    $body = @{ jsonrpc = '2.0'; id = [int](Get-Random); method = $method; params = $params } | ConvertTo-Json -Depth 12 -Compress
    $r = Invoke-WebRequest -Uri "http://127.0.0.1:$mcpPort/" -Method Post -Headers $h -Body $body -ContentType 'application/json' -SkipHttpErrorCheck
    if ($r.Headers['Mcp-Session-Id']) { $script:mcpSid = [string]($r.Headers['Mcp-Session-Id'] | Select-Object -First 1) }
    $t = [string]$r.Content
    if ($t -match '(?m)^data: (.*)$') { $t = $Matches[1] }
    [pscustomobject]@{ Status = [int]$r.StatusCode; Body = $t }
}

function Open-Mcp {
    $script:mcpSid = $null
    $r = Invoke-Mcp 'initialize' @{ protocolVersion = '2025-03-26'; capabilities = @{}; clientInfo = @{ name = 'ci'; version = '1' } }
    if ($r.Status -ne 200) { throw "MCP initialize returned $($r.Status)" }
    $null = Invoke-Mcp 'notifications/initialized' @{}
}

function Get-Tool([string]$name, $toolArgs = @{}) {
    $r = Invoke-Mcp 'tools/call' @{ name = $name; arguments = $toolArgs }
    if ($r.Status -ne 200) { return [pscustomobject]@{ http = $r.Status; raw = $r.Body } }
    $o = $r.Body | ConvertFrom-Json
    if ($o.error) { return [pscustomobject]@{ rpc_error = $o.error.message } }
    $txt = $o.result.content[0].text
    if ($o.result.isError) { return [pscustomobject]@{ tool_error = $txt } }
    try { $txt | ConvertFrom-Json } catch { [pscustomobject]@{ text = $txt } }
}

function Wait-Mcp {
    Wait-Until { try { Open-Mcp; $true } catch { $false } } 240 'the MCP port to answer'
}

function Open-Web {
    $s = New-Object Microsoft.PowerShell.Commands.WebRequestSession
    $null = Invoke-WebRequest -Uri "http://127.0.0.1:$webPort/auth/login" -Method Post -Body @{ token = $script:secrets['web-token'] } -WebSession $s -SkipHttpErrorCheck
    $script:webSession = $s
    $me = Invoke-WebRequest -Uri "http://127.0.0.1:$webPort/api/me" -WebSession $s -SkipHttpErrorCheck
    Check 'the web token logs in' ([int]$me.StatusCode -eq 200) "(/api/me $([int]$me.StatusCode))"
}

function Invoke-Web([string]$method, [string]$path, $body = $null) {
    $p = @{ Uri = "http://127.0.0.1:$webPort$path"; Method = $method; WebSession = $script:webSession; SkipHttpErrorCheck = $true }
    if ($null -ne $body) { $p.Body = (ConvertTo-Json -InputObject $body -Depth 8 -Compress); $p.ContentType = 'application/json' }
    $r = Invoke-WebRequest @p
    [pscustomobject]@{ Status = [int]$r.StatusCode; Body = [string]$r.Content }
}

function Get-Snapshot {
    Open-Mcp
    $cl = Get-Tool 'get_collection_log' @{ hours_back = 24; limit = 1; server_name = 'ci-sql' }
    [pscustomobject]@{
        Runs      = [int]$cl.runs_total
        Newest    = [string]$cl.newest_returned_collection_time
        Servers   = (Get-Tool 'list_servers' @{}) | ConvertTo-Json -Depth 8 -Compress
        Mute      = (Get-Tool 'get_mute_rules' @{}) | ConvertTo-Json -Depth 8 -Compress
        Routes    = (Get-Tool 'get_notification_routes' @{}) | ConvertTo-Json -Depth 8 -Compress
        Rules     = (Get-Tool 'list_custom_alert_rules' @{}) | ConvertTo-Json -Depth 8 -Compress
        Schedules = (Get-Tool 'get_collector_schedules' @{}) | ConvertTo-Json -Depth 8 -Compress
    }
}

# ---------- 3. collection ----------

function Test-Collection {
    Say '3. The installed service collects'
    Open-Mcp
    $ok = Wait-Until {
        $x = Get-Tool 'get_collection_log' @{ hours_back = 1; limit = 100; server_name = 'ci-sql'; status = 'SUCCESS' }
        ($x.runs | Select-Object -ExpandProperty collector -Unique | Measure-Object).Count -ge 8
    } 600 'eight collectors to have a SUCCESS row'
    Check 'at least eight collectors wrote a SUCCESS row' $ok
    $err = Get-Tool 'get_collection_log' @{ hours_back = 1; limit = 20; server_name = 'ci-sql'; status = 'ERROR'; full_text = $true }
    $errTotal = [int]$err.runs_total
    if ($errTotal -gt 0) { $err.runs | Select-Object -First 10 | ForEach-Object { Write-Host "    ERROR $($_.collector): $($_.error_message)" } }
    Check 'no collector logged an ERROR' ($errTotal -eq 0) "($errTotal rows)"
    $rows = Get-Tool 'get_collection_log' @{ hours_back = 1; limit = 100; server_name = 'ci-sql'; status = 'SUCCESS' }
    $sum = ($rows.runs | Measure-Object rows_collected -Sum).Sum
    Check 'the collectors wrote rows' ($sum -gt 0) "(sum $sum)"
}

# ---------- 4. settings and restarts ----------

function Write-Settings {
    Say '4. Settings through the Web API and MCP'
    Open-Mcp
    $r = Get-Tool 'add_servers' @{ servers_json = (ConvertTo-Json -Compress @(@{ host = '127.0.0.1'; display_name = 'ci-mcp-server'; database = 'master'; auth = 'SQL'; username = 'darling_ci'; password = $script:secrets['sql-login-password']; trust_server_certificate = $true })) }
    Check 'MCP add_servers' (-not ($r.tool_error -or $r.rpc_error -or $r.http)) "($(Mask ($r | ConvertTo-Json -Compress -Depth 3)))"
    $r = Get-Tool 'set_collector_frequency' @{ collector_name = 'wait_stats'; frequency_minutes = 7 }
    Check 'MCP set_collector_frequency' (-not ($r.tool_error -or $r.rpc_error -or $r.http)) "($($r | ConvertTo-Json -Compress -Depth 3))"
    $r = Get-Tool 'create_mute_rule' @{ server_name = 'ci-sql'; metric_name = 'High CPU'; reason = 'ci mute through mcp' }
    Check 'MCP create_mute_rule' (-not ($r.tool_error -or $r.rpc_error -or $r.http)) "($($r | ConvertTo-Json -Compress -Depth 3))"
    $tpl = (Get-Tool 'list_custom_alert_templates' @{}).templates | Where-Object { $_.key -notmatch '^pg-' } | Select-Object -First 1
    $def = $tpl.definition | ConvertTo-Json -Depth 8 -Compress
    $r = Get-Tool 'create_custom_alert_rule' @{ name = 'ci custom rule'; definition = $def; description = 'ci' }
    Check 'MCP create_custom_alert_rule' (-not ($r.tool_error -or $r.rpc_error -or $r.http)) "($($r | ConvertTo-Json -Compress -Depth 3))"

    Open-Web
    $w = Invoke-Web POST '/api/mute-rules' @{ server_name = 'ci-sql'; metric_name = 'Deadlocks Detected'; reason = 'ci mute through web' }
    Check 'web create mute rule' ($w.Status -ge 200 -and $w.Status -lt 300) "($($w.Status) $($w.Body))"
    $w = Invoke-Web POST '/api/notification-routes' @{ metric_match = 'performance'; generic_webhook_url = 'http://127.0.0.1:9099/ci-route' }
    Check 'web create notification route' ($w.Status -ge 200 -and $w.Status -lt 300) "($($w.Status) $($w.Body))"
    $w = Invoke-Web POST '/api/servers' @(@{ host = '127.0.0.1'; display_name = 'ci-web-server'; database = 'tempdb'; auth = 'SQL'; username = 'darling_ci'; password = $script:secrets['sql-login-password']; trust_server_certificate = $true })
    Check 'web add server' ($w.Status -ge 200 -and $w.Status -lt 300) "($($w.Status) $(Mask $w.Body))"
    $w = Invoke-Web POST '/api/mute-rules' @{ reason = 'x'; expires_at = '2020-01-01T00:00:00Z' }
    Check 'web refuses a mute rule that expired already' ($w.Status -ge 400 -and $w.Status -lt 500) "($($w.Status))"
}

function Assert-Settings([string]$when, $before) {
    $now = Get-Snapshot
    Write-Host "  [$when] runs24h=$($now.Runs) newest=$($now.Newest)"
    Write-Host "    servers: $($now.Servers.Substring(0, [Math]::Min(400, $now.Servers.Length)))"
    Write-Host "    routes: $($now.Routes.Substring(0, [Math]::Min(300, $now.Routes.Length)))"
    Check "$when : the earlier collection rows are still there" ($now.Runs -ge $before.Runs) "(before $($before.Runs), now $($now.Runs))"
    Check "$when : the MCP-added server is listed" ($now.Servers -match '127\.0\.0\.1:master')
    Check "$when : the web-added server is listed" ($now.Servers -match '127\.0\.0\.1:tempdb')
    Check "$when : the MCP mute rule is there" ($now.Mute -match 'ci mute through mcp')
    Check "$when : the web mute rule is there" ($now.Mute -match 'ci mute through web')
    Check "$when : the notification route is there" ($now.Routes -match 'performance')
    Check "$when : the custom alert rule is there" ($now.Rules -match 'ci custom rule')
    Check "$when : the wait_stats schedule is kept" ($now.Schedules -match 'wait_stats' -and $now.Schedules -match '"frequency_minutes":7')
    $now
}

function Test-Restarts($baseline) {
    Say '4b. Restart, then kill the process'
    Restart-Service -Name $svcName -WarningAction SilentlyContinue
    Check 'the service is running after Restart-Service' ((Get-Service $svcName).Status -eq 'Running')
    if (-not (Wait-Mcp)) { Check 'the MCP port answers after a restart' $false; return }
    $afterRestart = Assert-Settings 'after restart' $baseline
    $resumed = Wait-Until { (Get-Snapshot).Newest -gt $baseline.Newest } 300 'collection to resume after the restart'
    Check 'collection resumes after a restart' $resumed

    $svcPid = (Get-CimInstance Win32_Service -Filter "Name='$svcName'").ProcessId
    Check 'the service has a process id to kill' ($svcPid -gt 0)
    Stop-Process -Id $svcPid -Force
    # The service's recovery action starts it again. If it has not by the bound, an operator starts it, and the job says so.
    $back = Wait-Until { (Get-Service $svcName).Status -eq 'Running' -and ((Get-CimInstance Win32_Service -Filter "Name='$svcName'").ProcessId -ne $svcPid) } 120 'the service to come back by itself'
    if (-not $back) {
        Write-Host '  the service did not come back by itself: starting it. Its recovery actions:'
        sc.exe qfailure $svcName | ForEach-Object { Write-Host "    $_" }
        Start-Service -Name $svcName
    }
    if (-not (Wait-Mcp)) { Check 'the MCP port answers after a kill' $false; return }
    $before2 = Get-Snapshot
    $null = Assert-Settings 'after kill' $afterRestart
    $resumed = Wait-Until { (Get-Snapshot).Newest -gt $before2.Newest } 300 'collection to resume after the kill'
    Check 'collection resumes after a kill' $resumed
}

# ---------- 5. command line ----------

function Test-CommandLine {
    Say '5. The command line'
    Invoke-Cli -Name 'version' -CliArgs @('--version') -Show 3 | Out-Null
    Invoke-Cli -Name 'help' -CliArgs @('--help') -Show 3 | Out-Null
    # After a kill the service may still be loading its password key, and a verb that needs the key says so and exits 1.
    $ready = Wait-Until { & $exe --test-connection *> $null; $LASTEXITCODE -eq 0 } 180 '--test-connection to pass'
    Check 'test-connection passes once the service has loaded its key' $ready
    Invoke-Cli -Name 'test-connection' -CliArgs @('--test-connection') | Out-Null
    $cs = Invoke-Cli -Name 'check-settings' -CliArgs @('--check-settings') -Show 80
    if ($cs.Code -eq 3) { Write-Host '::error::--check-settings exits 3 on a fresh install: a setting is judged stale (see the table above)' }
    Invoke-Cli -Name 'print-viewer-connection' -CliArgs @('--print-viewer-connection') -Show 3 | Out-Null
    Invoke-Cli -Name 'list-alert-sources' -CliArgs @('--list-alert-sources') | Out-Null
    Invoke-Cli -Name 'add-alert-source' -CliArgs @('--add-alert-source', 'ci_source') -Show 3 | Out-Null
    Invoke-Cli -Name 'add-alert-source-duplicate' -CliArgs @('--add-alert-source', 'ci_source') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'add-alert-source-bad-name' -CliArgs @('--add-alert-source', 'Bad Name!') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'rotate-alert-source' -CliArgs @('--rotate-alert-source', 'ci_source') -Show 1 | Out-Null
    Invoke-Cli -Name 'remove-alert-source' -CliArgs @('--remove-alert-source', 'ci_source') -Show 3 | Out-Null
    Invoke-Cli -Name 'remove-alert-source-unknown' -CliArgs @('--remove-alert-source', 'nosuch') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'bogus-verb' -CliArgs @('--bogus') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'frequency-unknown-collector' -CliArgs @('--set-collector-frequency', 'nosuch_collector', '5') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'frequency-not-a-number' -CliArgs @('--set-collector-frequency', 'query_stats', 'abc') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'frequency-negative' -CliArgs @('--set-collector-frequency', 'query_stats', '-5') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'retention-too-large' -CliArgs @('--set-collector-retention', 'query_stats', '99999') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'run-at-bad-time' -CliArgs @('--set-collector-run-at', 'query_stats', '25:99') -Expect 'nonzero' -Show 3 | Out-Null
    Invoke-Cli -Name 'frequency-good' -CliArgs @('--set-collector-frequency', 'wait_stats', '7') -Show 3 | Out-Null
    $bad = Join-Path $WorkDir 'bad.json'
    Set-Content -Path $bad -Value '{"servers":[{"name":"A","host":"h1","auth":"integrated"},{"name":"A","host":"h2","auth":"integrated"},{"name":"B","host":"","auth":"sql"}],"postgres":{"managed":true,"port":99999}}'
    Invoke-Cli -Name 'validate-bad-config' -CliArgs @('--validate-config', '--config', $bad) -Expect 'nonzero' -Show 6 | Out-Null
    Invoke-Cli -Name 'edit-server-bad-value' -CliArgs @('--edit-server', 'ci-sql', '--set', 'encryptMode=bogus') -Expect 'nonzero' -Show 3 | Out-Null
    $vc = Join-Path $WorkDir 'viewer-config'
    # A loopback-only store has no server certificate, so the viewer export refuses with exit 1 and says why.
    Invoke-Cli -Name 'export-viewer-config-loopback-only' -CliArgs @('--export-viewer-config', $vc) -Expect 'nonzero' -Show 4 | Out-Null
    $script:diag = Join-Path $WorkDir 'diagnostics.txt'
    Invoke-Cli -Name 'diagnostics-bundle' -CliArgs @('--diagnostics-bundle', $script:diag, '--force') -Show 3 | Out-Null
}

# ---------- 6. secrets ----------

function Test-Secrets {
    Say '6. No password or token in a log, darling.json or a diagnostics file'
    $targets = @(Get-ChildItem $dataDir -Recurse -File -Include *.log, *.txt, *.json -ErrorAction SilentlyContinue | Where-Object { $_.Length -lt 200MB })
    $targets += Get-Item $cfgPath
    if (Test-Path $script:diag) { $targets += Get-Item $script:diag }
    if (Test-Path (Join-Path $WorkDir 'viewer-config')) { $targets += Get-ChildItem (Join-Path $WorkDir 'viewer-config') -Recurse -File }
    $targets += Get-ChildItem $cliDir -File
    Write-Host "  scanning $($targets.Count) files"
    $logs = @($targets | Where-Object { $_.FullName -like "$dataDir\logs\*" })
    Check 'the service wrote a log to scan' ($logs.Count -gt 0)
    $diagText = if (Test-Path $script:diag) { Get-Content $script:diag -Raw } else { '' }
    Check 'the diagnostics bundle was written' ($diagText.Length -gt 100)
    foreach ($f in $targets) {
        $t = Get-Content $f.FullName -Raw -ErrorAction SilentlyContinue
        if (-not $t) { continue }
        $k = Find-Secret $t
        if ($k) { Check "no $k in $($f.Name)" $false "($($f.FullName))" }
    }
    Check 'the secret scan is done' $true
}

# ---------- 7. Exporter ----------

function Test-Exporter {
    Say '7. The Exporter against this store'
    $ex = Join-Path $ExporterDir 'darling-export.exe'
    if (-not (Test-Path $ex)) { Check 'the Exporter publish has darling-export.exe' $false; return }
    $pwFile = Join-Path $dataDir 'pg-viewer-credential.dpapi'
    Check 'the viewer credential file exists' (Test-Path $pwFile)
    $psql = (Get-Command psql -ErrorAction SilentlyContinue).Source
    if (-not $psql) { $psql = (Get-ChildItem 'C:\Program Files\PostgreSQL\*\bin\psql.exe' -ErrorAction SilentlyContinue | Select-Object -First 1).FullName }
    if (-not $psql) { Check 'psql is on this runner' $false; return }

    $out = Join-Path $WorkDir 'expout'
    $state = Join-Path $WorkDir 'expstate'
    $logs = Join-Path $WorkDir 'explogs'
    $landing = Join-Path $WorkDir 'landing'
    New-Item -ItemType Directory -Force -Path $out, $state, $logs, $landing | Out-Null
    $cfg = Join-Path $WorkDir 'export.json'
    @{
        config_version = 1
        store          = @{ name = 'store_a'; host = '127.0.0.1'; port = $pgPort; database = 'darling'; user = 'viewer'; password = @{ source = 'dpapi_file'; path = $pwFile }; statement_timeout_seconds = 120 }
        paths          = @{ out = $out; state = $state; logs = $logs }
        destination    = @{ type = 'local'; path = $landing }
        memory_guard   = @{ enabled = $false }
    } | ConvertTo-Json -Depth 6 | Set-Content -Path $cfg -Encoding utf8
    $chk = & $ex check-config --config $cfg 2>&1 | ForEach-Object { "$_" }
    Write-Host "  check-config exit $LASTEXITCODE"
    $chk | Select-Object -First 8 | ForEach-Object { Write-Host "    $_" }
    Check 'the Exporter accepts its config' ($LASTEXITCODE -eq 0)

    $viewerPw = $null
    $enc = [Convert]::FromBase64String((Get-Content $pwFile -Raw).Trim())
    $viewerPw = [Text.Encoding]::UTF8.GetString([Security.Cryptography.ProtectedData]::Unprotect($enc, [Text.Encoding]::UTF8.GetBytes('PerformanceMonitor.Darling.v1'), [Security.Cryptography.DataProtectionScope]::LocalMachine))
    $script:secrets['viewer-password'] = $viewerPw
    Write-Host "::add-mask::$viewerPw"
    $tables = 'wait_stats', 'perfmon_stats', 'file_io_stats', 'cpu_utilization_stats', 'memory_stats'

    # A window that ended a minute ago: rows still arriving cannot move a count between the export and the count.
    # Collection starts only a minute or two before this step, so wait until three tables hold rows before that edge,
    # or a window cut at the minute can hold none of them.
    $deadline = [DateTime]::UtcNow.AddMinutes(4)
    do {
        $to = [DateTime]::UtcNow.AddMinutes(-1)
        $to = New-Object DateTime $to.Year, $to.Month, $to.Day, $to.Hour, $to.Minute, 0, ([DateTimeKind]::Utc)
        $toS = $to.ToString('yyyy-MM-ddTHH:mm:00Z')
        $env:PGPASSWORD = $viewerPw
        $ready = @($tables | Where-Object {
            $c = & $psql -h 127.0.0.1 -p $pgPort -U viewer -d darling -At -c "select count(*) from $_ where collection_time < '$toS'" 2>&1
            "$c".Trim() -match '^[1-9]'
        }).Count
        Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        if ($ready -ge 3) { break }
        Start-Sleep -Seconds 15
    } while ([DateTime]::UtcNow -lt $deadline)
    Write-Host "  $ready tables hold rows before $toS"
    $from = $to.AddHours(-3)
    $fromS = $from.ToString('yyyy-MM-ddTHH:mm:00Z')
    $dest = Join-Path $WorkDir 'exp1'
    $o = & $ex export --config $cfg --store store_a --from $fromS --to $toS --out $dest --tables wait_stats,perfmon_stats,file_io_stats,memory_stats,cpu_utilization_stats --allow-open-window 2>&1 | ForEach-Object { "$_" }
    $code = $LASTEXITCODE
    $o | Select-Object -Last 6 | ForEach-Object { Write-Host "    $_" }
    Check 'the export exits 0' ($code -eq 0) "(exit $code)"
    $manifestFile = Get-ChildItem $landing, $dest -Recurse -Filter '*.json' -ErrorAction SilentlyContinue | Where-Object { $_.FullName -match '_manifests' } | Select-Object -First 1
    if (-not $manifestFile) { Check 'the export wrote a manifest' $false; return }
    $m = Get-Content $manifestFile.FullName -Raw | ConvertFrom-Json
    Write-Host "  manifest: $($m.tables.Count) tables, window $($m.window.from_utc) to $($m.window.to_utc)"

    $compared = 0
    foreach ($name in $tables) {
        $e = @($m.tables) | Where-Object { $_.table -eq $name } | Select-Object -First 1
        if (-not $e) { Write-Host "  $name is not in the manifest"; continue }
        $tc = if ($e.time_column) { [string]$e.time_column } else { 'collection_time' }
        if ($tc -notmatch '^[a-z_]+$') { continue }
        $env:PGPASSWORD = $viewerPw
        $n = & $psql -h 127.0.0.1 -p $pgPort -U viewer -d darling -At -c "select count(*) from $name where $tc >= '$fromS' and $tc < '$toS'" 2>&1
        Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        $store = [int64]"$n".Trim()
        $exported = [int64]$e.row_count
        if ($Sabotage -eq 'row-count') { $exported = $exported + 1 }
        Write-Host "  $name exported $exported, store $store"
        Check "$name : the exported row count equals the store's" ($exported -eq $store) "(exported $exported, store $store)"
        if ($store -gt 0) { $compared++ }
    }
    Check 'at least three tables with rows were compared' ($compared -ge 3) "(compared $compared)"
}

# ---------- 8. uninstall ----------

function Test-Uninstall($baseline) {
    Say '8. Uninstall keeping the data, install again, uninstall with the purge'
    $uninstall = Join-Path $installDir 'uninstall-darling.ps1'
    $log = Join-Path $WorkDir 'uninstall1.log'
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $uninstall *> $log
    Get-Content $log -Tail 6 | ForEach-Object { Write-Host "    $_" }
    Check 'uninstall-darling.ps1 exits 0' ($LASTEXITCODE -eq 0) "(exit $LASTEXITCODE)"
    Check 'the service is gone' (-not (Get-Service $svcName -ErrorAction SilentlyContinue))
    Check 'the data folder is kept' (Test-Path (Join-Path $dataDir 'pg'))
    Check 'darling.json is kept' (Test-Path $cfgPath)
    $gone = Wait-Until { -not (Get-Process postgres -ErrorAction SilentlyContinue | Where-Object { $_.Path -like "$dataDir*" -or $_.Path -like "$installDir*" }) } 60 'the managed PostgreSQL to stop'
    Check 'no managed PostgreSQL process is left' $gone
    if (-not $gone) { Get-Process postgres -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "    postgres pid $($_.Id) started $($_.StartTime) $($_.Path)" } }

    $log = Join-Path $WorkDir 'install2.log'
    Push-Location $installDir
    try { & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $installDir 'install-darling.ps1') -SkipPreflight -NoShortcuts -NoOperatorPrompt *> $log; $code = $LASTEXITCODE }
    finally { Pop-Location }
    Get-Content $log -Tail 6 | ForEach-Object { Write-Host "    $_" }
    Check 'install-darling.ps1 exits 0 over the kept data' ($code -eq 0) "(exit $code)"
    if (-not (Wait-Mcp)) { Check 'the MCP port answers after the install over kept data' $false }
    else {
        $null = Assert-Settings 'after reinstall' $baseline
        $resumed = Wait-Until { (Get-Snapshot).Newest -gt $baseline.Newest } 300 'collection to resume after the reinstall'
        Check 'collection resumes after the reinstall' $resumed
    }

    $log = Join-Path $WorkDir 'uninstall2.log'
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $uninstall -PurgeData -ConfirmPurge *> $log
    Get-Content $log -Tail 25 | ForEach-Object { Write-Host "    $_" }
    Get-Process postgres -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "    postgres pid $($_.Id) started $($_.StartTime) $($_.Path)" }
    Check 'uninstall with -PurgeData exits 0' ($LASTEXITCODE -eq 0) "(exit $LASTEXITCODE)"
    Check 'the service is gone after the purge' (-not (Get-Service $svcName -ErrorAction SilentlyContinue))
    Check 'the data folder is gone after the purge' (-not (Test-Path $dataDir))
}

# ---------- a copy of the logs without the secrets, for the artifact ----------

function Save-ScrubbedLogs {
    $dest = Join-Path $WorkDir 'scrubbed'
    New-Item -ItemType Directory -Force -Path $dest | Out-Null
    $sources = @()
    foreach ($d in (Join-Path $dataDir 'logs'), $cliDir, (Join-Path $WorkDir 'explogs')) {
        if (Test-Path $d) { $sources += Get-ChildItem $d -File -Recurse }
    }
    foreach ($f in @('install.log', 'install2.log', 'uninstall1.log', 'uninstall2.log')) { if (Test-Path (Join-Path $WorkDir $f)) { $sources += Get-Item (Join-Path $WorkDir $f) } }
    $i = 0
    foreach ($f in $sources) {
        $i++
        $t = Get-Content $f.FullName -Raw -ErrorAction SilentlyContinue
        if ($null -eq $t) { continue }
        Set-Content -Path (Join-Path $dest ("{0:D3}-{1}" -f $i, $f.Name)) -Value (Mask $t) -Encoding utf8
    }
    Write-Host "scrubbed copies of $i files are in $dest"
}

# ---------- run ----------

try {
    Install-SqlServer
    Install-Package
    Test-Collection
    Write-Settings
    # An added server is listed once the running service has picked it up. If it never is, the checks below name it.
    $null = Wait-Until { $list = (Get-Snapshot).Servers; $list -match '127\.0\.0\.1:master' -and $list -match '127\.0\.0\.1:tempdb' } 300 'the two added servers to be listed'
    $baseline = Get-Snapshot
    Write-Host "  baseline runs24h=$($baseline.Runs) newest=$($baseline.Newest)"
    $baseline = Assert-Settings 'before restart' $baseline
    Test-Restarts $baseline
    Test-CommandLine
    Test-Secrets
    Test-Exporter
    Test-Uninstall $baseline
}
catch {
    Check 'the script ran to its end' $false "($($_.Exception.Message) at line $($_.InvocationInfo.ScriptLineNumber))"
}
finally {
    Save-ScrubbedLogs
}

Say 'Result'
if ($script:failures.Count -gt 0) {
    Write-Host "$($script:failures.Count) checks failed:"
    $script:failures | ForEach-Object { Write-Host "  - $_" }
    exit 1
}
Write-Host 'every check passed'
exit 0
