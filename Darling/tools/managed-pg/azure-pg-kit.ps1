#Requires -Version 7.0
<#
.SYNOPSIS
  #12286: a throwaway Azure Database for PostgreSQL flexible server for the live collector tests, made and removed with
  the az CLI. Everything a run makes sits in one new resource group, rg-pm-pgtest-<run id>, tagged pm-test=managed-pg-kit
  and pm-test-run=<run id>. The Azure counterpart of managed-pg-kit.ps1 (#12271).

.DESCRIPTION
  -Mode Up       create the run's resource group, then a burstable flexible server in it with public access limited to
                 -AllowIp (a firewall rule per address), TLS required, and -Profile applied. Waits until the server is Ready.
  -Mode Profile  apply -Profile to an existing run: server parameters (azure.extensions, shared_preload_libraries and the
                 rest), a restart when a static parameter changed, and the extension SQL (see -PsqlPath).
  -Mode Env      print the NAME=VALUE lines PgCollectorsOnManagedTargetLiveTests reads. The password is NOT in them: the
                 connection string names a pgpass file (Passfile=), -PassfilePath when the tests run on another machine.
  -Mode Status   the run's resource group, server state, firewall rule count and profile settings.
  -Mode Down     delete the run's resource group (only when it carries both kit tags and the name prefix), then verify.
  -Mode Sweep    the same for every resource group the kit made, whatever its run id.

  State (names, the server's host name, the generated admin password, the pgpass file, the extension SQL) lives under
  -StateDir\<run id>, outside the repository. The password is generated here, written only to that folder, and reaches
  the az CLI as "--admin-password @<file>" (the CLI reads the value from the file), never as a command-line value.

  Extensions: Azure only lets CREATE EXTENSION run for a name listed in azure.extensions. The kit writes the SQL that
  creates (full) or drops (bare) them to <state>\extensions.sql and runs it with psql when -PsqlPath names one or psql is
  on PATH. Otherwise run that file yourself, where psql is, with PGPASSFILE pointing at the pgpass file.

.EXAMPLE
  ./azure-pg-kit.ps1 -Mode Up -Profile full
  foreach ($line in @(./azure-pg-kit.ps1 -Mode Env -RunId <id>)) { $n, $v = $line -split '=', 2; [Environment]::SetEnvironmentVariable($n, $v) }
  ./azure-pg-kit.ps1 -Mode Profile -RunId <id> -Profile bare
  ./azure-pg-kit.ps1 -Mode Down -RunId <id>
  ./azure-pg-kit.ps1 -Mode Sweep
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('Up', 'Profile', 'Env', 'Status', 'Down', 'Sweep')][string] $Mode,
    # Up makes one when empty (printed on the first line). Every other mode but Sweep needs it.
    [string] $RunId,
    # 18 is the newest major Azure offers as generally available (December 2026). 19 is in preview there.
    [string] $EngineVersion = '18',
    [ValidateSet('full', 'bare')][string] $Profile = 'full',
    [string] $Location = 'eastus2',
    # Burstable: Standard_B1ms (1 vCore, 2 GiB) or Standard_B2s (2 vCores, 4 GiB).
    [ValidateSet('Standard_B1ms', 'Standard_B2s')][string] $SkuName = 'Standard_B1ms',
    # 32 GiB is the smallest storage a flexible server takes.
    [int] $StorageSizeGb = 32,
    # Empty: this machine's egress address as https://checkip.amazonaws.com reports it. More than one: comma list of
    # single addresses. 0.0.0.0 (Azure's "allow Azure services" rule) and ranges are refused.
    [string] $AllowIp,
    [string] $StateDir = (Join-Path ([IO.Path]::GetTempPath()) 'pm-azure-pg'),
    # psql that runs the extension SQL. Empty: psql on PATH, else the kit only writes the file.
    [string] $PsqlPath,
    # Env: the Passfile= path to print instead of the state folder's, for tests that run on another machine.
    [string] $PassfilePath
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$KitTagKey = 'pm-test'
$KitTagValue = 'managed-pg-kit'
$RunTagKey = 'pm-test-run'
$GroupPrefix = 'rg-pm-pgtest-'
$AdminUser = 'pmadmin'

function Invoke-Az {
    <# One az CLI call, JSON out. Throws with the CLI's own message on a non-zero exit. #>
    param([Parameter(ValueFromRemainingArguments)][string[]] $Arguments)
    $errFile = [IO.Path]::GetTempFileName()
    try {
        $out = & az @Arguments --only-show-errors --output json 2>$errFile
        if ($LASTEXITCODE -ne 0) {
            throw "az $($Arguments[0..2] -join ' ') failed: $((Get-Content -Raw $errFile).Trim())"
        }
        $text = ($out -join "`n").Trim()
        if ($text) { return $text | ConvertFrom-Json -Depth 20 }
    }
    finally { Remove-Item -LiteralPath $errFile -ErrorAction SilentlyContinue }
}

function Get-RunFolder([string] $Id) { Join-Path $StateDir $Id }

function Read-State([string] $Id) {
    $file = Join-Path (Get-RunFolder $Id) 'state.json'
    if (-not (Test-Path -LiteralPath $file)) { throw "no state for run '$Id' under $StateDir (Up writes it)" }
    return Get-Content -Raw -LiteralPath $file | ConvertFrom-Json -AsHashtable
}

function Save-State([hashtable] $State) {
    $State | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path (Get-RunFolder $State.RunId) 'state.json') -Encoding utf8NoBOM
}

function New-Password {
    <# Letters and digits: three of Azure's four character classes, and nothing to escape in a pgpass line. #>
    $alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789'.ToCharArray()
    do {
        $p = -join (1..32 | ForEach-Object { $alphabet[[Security.Cryptography.RandomNumberGenerator]::GetInt32($alphabet.Length)] })
    } until ($p -cmatch '[A-Z]' -and $p -cmatch '[a-z]' -and $p -match '[0-9]')
    return $p
}

function Get-AllowIps {
    $ips = if ($AllowIp) { @($AllowIp -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ }) }
           else { @((Invoke-RestMethod -Uri 'https://checkip.amazonaws.com' -TimeoutSec 20).Trim()) }
    foreach ($ip in $ips) {
        $parsed = $null
        if (-not [Net.IPAddress]::TryParse($ip, [ref] $parsed) -or $parsed.AddressFamily -ne 'InterNetwork') {
            throw "-AllowIp takes single IPv4 addresses, not '$ip'"
        }
        if ($ip -eq '0.0.0.0' -or $ip -eq '255.255.255.255') { throw "-AllowIp refuses '$ip': it opens the server to more than one caller" }
    }
    return @($ips | Select-Object -Unique)
}

<#
  The profiles. Extensions and preload libraries are intersected with what the server lists as allowed values, and every
  name left out is reported, which is the record #12286 asks for. A $null value resets the parameter to Azure's default.
#>
$ProfileExtensions = @{
    # The extensions the PostgreSQL collectors probe for (PgExtensionDependency and the collectors that read them).
    full = @('pg_stat_statements', 'pg_buffercache', 'pg_qualstats', 'hypopg', 'pg_wait_sampling', 'pg_stat_kcache', 'system_stats')
    bare = @()
}
$ProfilePreload = @{
    full = @('pg_stat_statements', 'auto_explain', 'pg_qualstats', 'pg_wait_sampling', 'pg_stat_kcache')
    bare = @()
}
$ProfileSettings = @{
    full = [ordered]@{
        track_io_timing                    = 'on'
        'pg_stat_statements.track'         = 'all'
        'auto_explain.log_min_duration'    = '1000'
        'auto_explain.log_format'          = 'json'
        log_min_duration_statement         = '1000'
        log_lock_waits                     = 'on'
        log_checkpoints                    = 'on'
        log_temp_files                     = '0'
        log_autovacuum_min_duration        = '10000'
        # Azure's own Query Store and wait sampling, which write to the azure_sys database, not to the target database.
        'pg_qs.query_capture_mode'         = 'top'
        'pgms_wait_sampling.query_capture_mode' = 'all'
    }
    bare = [ordered]@{
        track_io_timing                    = $null
        'pg_stat_statements.track'         = $null
        'auto_explain.log_min_duration'    = $null
        'auto_explain.log_format'          = $null
        log_min_duration_statement         = $null
        log_lock_waits                     = $null
        log_checkpoints                    = $null
        log_temp_files                     = $null
        log_autovacuum_min_duration        = $null
        'pg_qs.query_capture_mode'         = $null
        'pgms_wait_sampling.query_capture_mode' = $null
    }
}


function Get-Parameter([hashtable] $State, [string] $Name) {
    Invoke-Az postgres flexible-server parameter show --resource-group $State.ResourceGroup --server-name $State.Server --name $Name
}

function Set-Parameter([hashtable] $State, [string] $Name, $Value) {
    <# $null resets to the default (the az CLI resets a parameter set without --value). #>
    if ($null -eq $Value) {
        $null = Invoke-Az postgres flexible-server parameter set --resource-group $State.ResourceGroup --server-name $State.Server --name $Name
        Write-Host "  reset $Name"
    }
    else {
        $null = Invoke-Az postgres flexible-server parameter set --resource-group $State.ResourceGroup --server-name $State.Server --name $Name --value $Value
        Write-Host "  set $Name = '$Value'"
    }
}

function Select-Allowed([object] $Parameter, [string[]] $Wanted, [string] $What) {
    $allowed = @("$($Parameter.allowedValues)" -split ',' | ForEach-Object { $_.Trim().ToLowerInvariant() } | Where-Object { $_ })
    $kept = @($Wanted | Where-Object { $allowed -contains $_ })
    $missing = @($Wanted | Where-Object { $allowed -notcontains $_ })
    if ($missing.Count -gt 0) { Write-Warning "$What does not offer: $($missing -join ', ')" }
    return , $kept
}

function Set-Profile([hashtable] $State, [string] $ProfileName) {
    <# Applies the profile's parameters, restarts when one is pending a restart, and writes the extension SQL. #>
    Write-Host "applying profile '$ProfileName'"
    $extParam = Get-Parameter $State 'azure.extensions'
    $preloadParam = Get-Parameter $State 'shared_preload_libraries'
    $extensions = Select-Allowed $extParam $ProfileExtensions[$ProfileName] 'azure.extensions'
    $preload = Select-Allowed $preloadParam $ProfilePreload[$ProfileName] 'shared_preload_libraries'
    $State.OfferedExtensions = "$($extParam.allowedValues)"
    $State.OfferedPreload = "$($preloadParam.allowedValues)"

    $sqlFile = Join-Path (Get-RunFolder $State.RunId) 'extensions.sql'
    if (-not $extensions.Count) {
        # bare drops what full created, so a bare run sees the extensions missing, not left over from the last profile. It
        # runs BEFORE azure.extensions is reset: Azure refuses DROP EXTENSION for a name the allow list no longer holds.
        Set-Content -LiteralPath $sqlFile -Value (($ProfileExtensions.full | ForEach-Object { "DROP EXTENSION IF EXISTS $_ CASCADE;" }) -join "`n") -Encoding utf8NoBOM
        if (-not (Invoke-ExtensionSql $State $sqlFile)) {
            Write-Warning "run $sqlFile BEFORE this profile switch next time: once azure.extensions is reset, Azure refuses the DROP and the extensions stay created"
        }
    }

    # The extensions first: a library the preload list names must be loadable, and CREATE EXTENSION needs the allow list.
    Set-Parameter $State 'azure.extensions' $(if ($extensions.Count) { $extensions -join ',' } else { $null })
    # bare resets the preload list to Azure's default (the az CLI passes no empty value), which holds pg_cron and
    # pg_stat_statements beside Azure's own libraries.
    Set-Parameter $State 'shared_preload_libraries' $(if ($preload.Count) { $preload -join ',' } else { $null })
    Set-Parameter $State 'require_secure_transport' 'on'
    foreach ($name in $ProfileSettings[$ProfileName].Keys) {
        try { Set-Parameter $State $name $ProfileSettings[$ProfileName][$name] }
        catch { Write-Warning "Azure refused $name, the run goes on without it: $($_.Exception.Message)" }
    }

    $pending = @(Invoke-Az postgres flexible-server parameter list --resource-group $State.ResourceGroup --server-name $State.Server --query '[?isConfigPendingRestart].name')
    if ($pending.Count -gt 0) {
        Write-Host "restarting the server (pending: $($pending -join ', '))"
        $null = Invoke-Az postgres flexible-server restart --resource-group $State.ResourceGroup --name $State.Server
        Wait-Ready $State
    }

    $State.Profile = $ProfileName
    Save-State $State
    if ($extensions.Count) {
        Set-Content -LiteralPath $sqlFile -Value (($extensions | ForEach-Object { "CREATE EXTENSION IF NOT EXISTS $_;" }) -join "`n") -Encoding utf8NoBOM
        $null = Invoke-ExtensionSql $State $sqlFile
    }
}

function Invoke-ExtensionSql([hashtable] $State, [string] $SqlFile) {
    <# $true when psql ran the file, $false when there is no psql here (the caller says what to run by hand). #>
    $psql = if ($PsqlPath) { $PsqlPath } else { (Get-Command psql -ErrorAction SilentlyContinue)?.Source }
    if (-not $psql) {
        Write-Warning "no psql here: run $SqlFile in database postgres yourself (PGPASSFILE=$(Join-Path (Get-RunFolder $State.RunId) 'pgpass'), sslmode=require)"
        return $false
    }
    $env:PGPASSFILE = Join-Path (Get-RunFolder $State.RunId) 'pgpass'
    & $psql "host=$($State.HostName) port=5432 dbname=postgres user=$AdminUser sslmode=require" -v ON_ERROR_STOP=1 -q -f $SqlFile | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "psql failed running $SqlFile" }
    Write-Host "  ran $SqlFile"
    return $true
}

function Wait-Ready([hashtable] $State) {
    $deadline = (Get-Date).AddMinutes(20)
    while ((Get-Date) -lt $deadline) {
        $s = Invoke-Az postgres flexible-server show --resource-group $State.ResourceGroup --name $State.Server --query state
        if ($s -eq 'Ready') { return }
        Start-Sleep -Seconds 15
    }
    throw "server $($State.Server) did not reach Ready in 20 minutes"
}

function Write-Pgpass([hashtable] $State) {
    $password = (Get-Content -Raw -LiteralPath (Join-Path (Get-RunFolder $State.RunId) 'password')).Trim()
    Set-Content -LiteralPath (Join-Path (Get-RunFolder $State.RunId) 'pgpass') -Value "*:*:*:${AdminUser}:$password" -Encoding utf8NoBOM -NoNewline
}

function Invoke-Up {
    if (-not $RunId) { $script:RunId = (Get-Date).ToUniversalTime().ToString('yyyyMMddHHmm') + '-' + ([Guid]::NewGuid().ToString('N').Substring(0, 4)) }
    Write-Output "run id: $RunId"
    $ips = @(Get-AllowIps)
    $folder = Get-RunFolder $RunId
    $null = New-Item -ItemType Directory -Force -Path $folder
    $state = @{
        RunId = $RunId; Location = $Location; EngineVersion = $EngineVersion; SkuName = $SkuName
        ResourceGroup = "$GroupPrefix$RunId"; Server = "pmpgtest-$RunId"; HostName = $null; Profile = $null
    }
    Save-State $state   # before anything is made, so Down finds a run whose Up dies part way
    $passwordFile = Join-Path $folder 'password'
    Set-Content -LiteralPath $passwordFile -Value (New-Password) -Encoding utf8NoBOM -NoNewline

    # A subscription that never made a flexible server refuses the create with MissingSubscriptionRegistration until the
    # resource provider is registered. Registering is free and subscription wide, and it is the only thing the kit does
    # outside its own resource group.
    if ((Invoke-Az provider show --namespace Microsoft.DBforPostgreSQL --query registrationState) -ne 'Registered') {
        Write-Host 'registering the Microsoft.DBforPostgreSQL resource provider on the subscription (once per subscription)'
        $null = Invoke-Az provider register --namespace Microsoft.DBforPostgreSQL --wait
    }

    Write-Host "creating resource group $($state.ResourceGroup) in $Location"
    $null = Invoke-Az group create --name $state.ResourceGroup --location $Location --tags "$KitTagKey=$KitTagValue" "$RunTagKey=$RunId"

    Write-Host "creating flexible server $($state.Server) (PostgreSQL $EngineVersion, $SkuName, $StorageSizeGb GiB), several minutes"
    $server = Invoke-Az postgres flexible-server create --resource-group $state.ResourceGroup --name $state.Server `
        --location $Location --tier Burstable --sku-name $SkuName --storage-size $StorageSizeGb --storage-auto-grow Disabled `
        --version $EngineVersion --admin-user $AdminUser --admin-password "@$passwordFile" `
        --public-access $ips[0] --tags "$KitTagKey=$KitTagValue" "$RunTagKey=$RunId" --yes
    $state.HostName = (Invoke-Az postgres flexible-server show --resource-group $state.ResourceGroup --name $state.Server).fullyQualifiedDomainName
    Save-State $state
    Write-Pgpass $state
    $null = $server
    foreach ($i in 1..($ips.Count - 1)) {
        if ($i -ge $ips.Count) { break }
        $null = Invoke-Az postgres flexible-server firewall-rule create --resource-group $state.ResourceGroup --name $state.Server `
            --rule-name "pm-allow-$i" --start-ip-address $ips[$i] --end-ip-address $ips[$i]
    }
    Wait-Ready $state
    Set-Profile $state $Profile
    Write-Host "up: run $RunId, profile $Profile"
}

function Test-KitGroup($Group, [string] $Id) {
    <# Only a group with the name prefix, the kit tag and a run tag (the given run's, when $Id is set) is the kit's. #>
    if (-not $Group.name.StartsWith($GroupPrefix, [StringComparison]::Ordinal)) { return $false }
    $tags = $Group.tags
    if ($null -eq $tags) { return $false }
    $kit = $tags.PSObject.Properties[$KitTagKey]
    $run = $tags.PSObject.Properties[$RunTagKey]
    if ($null -eq $kit -or $kit.Value -ne $KitTagValue -or $null -eq $run -or -not $run.Value) { return $false }
    if ($Id) { return $run.Value -eq $Id -and $Group.name -eq "$GroupPrefix$Id" }
    return $true
}

function Get-KitGroups([string] $Id) {
    @(Invoke-Az group list --tag "$KitTagKey=$KitTagValue") | Where-Object { Test-KitGroup $_ $Id }
}

function Remove-KitGroups([string] $Id) {
    $groups = @(Get-KitGroups $Id)
    foreach ($g in $groups) {
        Write-Host "deleting resource group $($g.name), several minutes"
        $null = Invoke-Az group delete --name $g.name --yes
    }
    $left = @(Get-KitGroups $Id)
    $label = if ($Id) { "run $Id" } else { 'every run' }
    Write-Output "verify ($label, by tag): ResourceGroups=$($left.Count)"
    if ($left.Count -gt 0) { throw "still there: $(($left | ForEach-Object name) -join ', ')" }
}

function Invoke-Env {
    $state = Read-State $RunId
    $passfile = if ($PassfilePath) { $PassfilePath } else { Join-Path (Get-RunFolder $RunId) 'pgpass' }
    Write-Output "DARLING_TEST_PG_MANAGED_TARGET=Host=$($state.HostName);Port=5432;Username=$AdminUser;Database=postgres;SSL Mode=Require;Passfile=$passfile"
    Write-Output 'DARLING_TEST_PG_MANAGED_KIND=azure'
    Write-Output "DARLING_TEST_PG_MANAGED_PROFILE=$($state.Profile)"
}

function Invoke-Status {
    $state = Read-State $RunId
    $groups = @(Get-KitGroups $RunId)
    Write-Output "resource group $($state.ResourceGroup): $(if ($groups.Count) { 'present' } else { 'gone' })"
    if (-not $groups.Count) { return }
    $s = Invoke-Az postgres flexible-server show --resource-group $state.ResourceGroup --name $state.Server
    Write-Output "server $($state.Server): $($s.state), PostgreSQL $($s.version), $($s.sku.name), profile $($state.Profile)"
    $rules = @(Invoke-Az postgres flexible-server firewall-rule list --resource-group $state.ResourceGroup --name $state.Server)
    Write-Output "firewall rules: $($rules.Count)"
    foreach ($n in @('azure.extensions', 'shared_preload_libraries', 'require_secure_transport', 'track_io_timing')) {
        Write-Output "$n = '$((Get-Parameter $state $n).value)'"
    }
}

switch ($Mode) {
    'Up' { Invoke-Up }
    'Profile' { if (-not $RunId) { throw '-RunId is required' }; $st = Read-State $RunId; Set-Profile $st $Profile }
    'Env' { if (-not $RunId) { throw '-RunId is required' }; Invoke-Env }
    'Status' { if (-not $RunId) { throw '-RunId is required' }; Invoke-Status }
    'Down' {
        if (-not $RunId) { throw '-RunId is required' }
        Remove-KitGroups $RunId
        foreach ($f in @('password', 'pgpass')) { Remove-Item -LiteralPath (Join-Path (Get-RunFolder $RunId) $f) -ErrorAction SilentlyContinue }
    }
    'Sweep' { Remove-KitGroups '' }
}
