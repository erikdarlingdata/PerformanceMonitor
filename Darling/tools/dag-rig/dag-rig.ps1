#Requires -Version 7.0
<#
.SYNOPSIS
  #12342: a throwaway distributed availability group (DAG) in two SQL Server 2022 containers, for the live DAG collector
  tests. Every container and the network carry the label pm-test=dag-rig.

.DESCRIPTION
  -Mode Up    a Docker network (pm-dag-net) and two containers, pm-dag-a and pm-dag-b. Each hosts one single-replica
              clusterless availability group (CLUSTER_TYPE = NONE): ag_a on pm-dag-a with the database DagDb, ag_b on pm-dag-b
              with none. The mirroring endpoints authenticate with one shared certificate. dag_ab joins them: ag_a is the
              global primary, ag_b the forwarder, and DagDb reaches the forwarder through automatic seeding.
  -Mode Env   print the one NAME=VALUE line the live test reads, DARLING_TEST_DAG_SETTINGS=<path to connection.json>. The
              settings file names both servers, their published ports and the sa password FILE next to it (sa-password). The
              password is never printed and never on a command line.
  -Mode Down  remove every container and network labelled pm-test=dag-rig, nothing else, then verify none is left and delete
              the state folder.

  State (the sa password, the settings file) lives in .\state, which is gitignored. The sa password is generated per Up. It
  reaches the containers through an --env-file, and sqlcmd inside a container reads it from SQLCMDPASSWORD, so no docker
  command line carries it. Every T-SQL batch goes to sqlcmd on stdin.

  The containers publish 1433 on a random host port on -BindAddress (default all interfaces, because the test runs on another
  machine). Use -BindAddress 127.0.0.1 when the test runs here.

.EXAMPLE
  ./dag-rig.ps1 -Mode Up
  ./dag-rig.ps1 -Mode Env
  ./dag-rig.ps1 -Mode Down
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('Up', 'Env', 'Down')][string] $Mode,
    [string] $Image = 'mcr.microsoft.com/mssql/server:2022-latest',
    [string] $DockerPath = 'docker',
    [string] $BindAddress = '0.0.0.0',
    # The name the test machine reaches the published ports by. Empty: this machine's name.
    [string] $ConnectHost,
    [int] $ReadyTimeoutSeconds = 240,
    [string] $StateDir = (Join-Path $PSScriptRoot 'state')
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$KitLabel = 'pm-test=dag-rig'
$NetworkName = 'pm-dag-net'
$NameA = 'pm-dag-a'
$NameB = 'pm-dag-b'
$AgA = 'ag_a'
$AgB = 'ag_b'
$DagName = 'dag_ab'
$DatabaseName = 'DagDb'
$Sqlcmd = '/opt/mssql-tools18/bin/sqlcmd'
$CertDir = '/var/opt/mssql/data'

function Invoke-Docker {
    param([Parameter(Mandatory)][string[]] $Arguments, [switch] $IgnoreExitCode)
    $out = & $DockerPath @Arguments 2>&1
    if ($LASTEXITCODE -ne 0 -and -not $IgnoreExitCode) {
        throw "docker $($Arguments[0]) $($Arguments[1]) failed with exit code ${LASTEXITCODE}: $(($out | Out-String).Trim())"
    }
    return $out
}

function Invoke-Sql {
    <# One T-SQL batch through the container's own sqlcmd on stdin. -b fails the call on a T-SQL error. The sa password is
       SQLCMDPASSWORD in the container's environment (set from the env file), so it is not an argument here. #>
    param([Parameter(Mandatory)][string] $Container, [Parameter(Mandatory)][string] $Sql)
    $out = $Sql | & $DockerPath exec -i $Container $Sqlcmd -S localhost -U sa -C -b -l 60 -W -w 1024 2>&1
    if ($LASTEXITCODE -ne 0) { throw "sqlcmd on $Container failed: $(($out | Out-String).Trim())" }
    return $out
}

function Get-KitContainers { @(Invoke-Docker @('ps', '-a', '--filter', "label=$KitLabel", '--format', '{{.Names}}') | Where-Object { $_ }) }
function Get-KitNetworks { @(Invoke-Docker @('network', 'ls', '--filter', "label=$KitLabel", '--format', '{{.Name}}') | Where-Object { $_ }) }

function New-Password {
    $upper = 'ABCDEFGHJKLMNPQRSTUVWXYZ'.ToCharArray(); $lower = 'abcdefghijkmnopqrstuvwxyz'.ToCharArray(); $digit = '23456789'.ToCharArray()
    $all = $upper + $lower + $digit
    $pick = { param($set) $set[[Security.Cryptography.RandomNumberGenerator]::GetInt32($set.Length)] }
    $chars = @((& $pick $upper), (& $pick $lower), (& $pick $digit)) + @(1..21 | ForEach-Object { & $pick $all })
    -join ($chars | Sort-Object { [Security.Cryptography.RandomNumberGenerator]::GetInt32(1000000) })
}

function Wait-Ready([string] $Container) {
    $deadline = [DateTime]::UtcNow.AddSeconds($ReadyTimeoutSeconds)
    while ([DateTime]::UtcNow -lt $deadline) {
        $null = 'SELECT 1;' | & $DockerPath exec -i $Container $Sqlcmd -S localhost -U sa -C -b -l 5 2>&1
        if ($LASTEXITCODE -eq 0) { return }
        Start-Sleep -Seconds 3
    }
    throw "$Container did not accept a sqlcmd connection within $ReadyTimeoutSeconds seconds"
}

function Get-PublishedPort([string] $Container) {
    foreach ($line in (Invoke-Docker @('port', $Container, '1433/tcp'))) {
        if ($line -match ':(\d+)\s*$') { return [int]$Matches[1] }
    }
    throw "no published port for $Container"
}

function Invoke-Down {
    $containers = @(Get-KitContainers)
    foreach ($name in $containers) {
        # The label filter is the guard, the name check a second one: nothing outside the kit's two names is ever removed.
        if ($name -notin @($NameA, $NameB)) { throw "refusing to remove '$name': labelled for the kit but not one of its containers" }
        $null = Invoke-Docker @('rm', '-f', '-v', $name)
    }
    foreach ($net in @(Get-KitNetworks)) {
        if ($net -ne $NetworkName) { throw "refusing to remove network '$net'" }
        $null = Invoke-Docker @('network', 'rm', $net)
    }
    $left = @(Get-KitContainers) + @(Get-KitNetworks)
    if ($left.Count -gt 0) { throw "teardown left resources behind: $($left -join ', ')" }
    if (Test-Path -LiteralPath $StateDir) { Remove-Item -LiteralPath $StateDir -Recurse -Force }
    Write-Host "down: no container or network labelled $KitLabel remains"
}

function Invoke-Up {
    if (@(Get-KitContainers).Count -gt 0 -or @(Get-KitNetworks).Count -gt 0) { throw "a dag-rig run already exists: run -Mode Down first" }
    New-Item -ItemType Directory -Force -Path $StateDir | Out-Null
    $saPassword = New-Password
    $certPassword = New-Password
    Set-Content -LiteralPath (Join-Path $StateDir 'sa-password') -Value $saPassword -NoNewline -Encoding utf8NoBOM
    $envFile = Join-Path $StateDir 'container.env'
    Set-Content -LiteralPath $envFile -Value @("MSSQL_SA_PASSWORD=$saPassword", "SQLCMDPASSWORD=$saPassword") -Encoding utf8NoBOM

    $null = Invoke-Docker @('network', 'create', '--label', $KitLabel, $NetworkName)
    try {
        foreach ($name in @($NameA, $NameB)) {
            # hostname = container name: @@SERVERNAME is then the replica name the endpoint URLs and replica names use.
            $null = Invoke-Docker @('run', '-d', '--name', $name, '--hostname', $name, '--network', $NetworkName, '--label', $KitLabel,
                '--env-file', $envFile, '-e', 'ACCEPT_EULA=Y', '-e', 'MSSQL_PID=Developer', '-e', 'MSSQL_ENABLE_HADR=1',
                '-e', 'MSSQL_MEMORY_LIMIT_MB=1536', '--memory', '2g', '--cpus', '1.0', '-p', "${BindAddress}::1433", $Image)
        }
        Wait-Ready $NameA
        Wait-Ready $NameB
        Write-Host 'both containers accept connections'

        # One shared certificate (the shape tools/ag-fixture uses): dbo owns it on both sides, and dbo in master is sa, so
        # no endpoint login or GRANT CONNECT is needed.
        Invoke-Sql $NameA @"
USE master;
CREATE MASTER KEY ENCRYPTION BY PASSWORD = '$certPassword';
CREATE CERTIFICATE dag_rig_cert WITH SUBJECT = 'dag-rig mirroring endpoint', EXPIRY_DATE = '2099-12-31';
BACKUP CERTIFICATE dag_rig_cert TO FILE = '$CertDir/dag_rig_cert.cer'
    WITH PRIVATE KEY (FILE = '$CertDir/dag_rig_cert.pvk', ENCRYPTION BY PASSWORD = '$certPassword');
"@ | Out-Null
        $certState = Join-Path $StateDir 'cert'
        New-Item -ItemType Directory -Force -Path $certState | Out-Null
        foreach ($file in @('dag_rig_cert.cer', 'dag_rig_cert.pvk')) {
            $null = Invoke-Docker @('cp', "${NameA}:$CertDir/$file", (Join-Path $certState $file))
            $null = Invoke-Docker @('cp', (Join-Path $certState $file), "${NameB}:$CertDir/$file")
        }
        $null = Invoke-Docker @('exec', '-u', '0', $NameB, 'chown', 'mssql:mssql', "$CertDir/dag_rig_cert.cer", "$CertDir/dag_rig_cert.pvk")
        Remove-Item -LiteralPath $certState -Recurse -Force
        Invoke-Sql $NameB @"
USE master;
CREATE MASTER KEY ENCRYPTION BY PASSWORD = '$certPassword';
CREATE CERTIFICATE dag_rig_cert AUTHORIZATION dbo FROM FILE = '$CertDir/dag_rig_cert.cer'
    WITH PRIVATE KEY (FILE = '$CertDir/dag_rig_cert.pvk', DECRYPTION BY PASSWORD = '$certPassword');
"@ | Out-Null

        # LISTENER_IP = ALL: the docs require it for a DAG, and it is what lets the other container reach the endpoint.
        $endpointSql = @'
USE master;
CREATE ENDPOINT dag_rig_endpoint STATE = STARTED
    AS TCP (LISTENER_PORT = 5022, LISTENER_IP = ALL)
    FOR DATABASE_MIRRORING (ROLE = ALL, AUTHENTICATION = CERTIFICATE dag_rig_cert, ENCRYPTION = REQUIRED ALGORITHM AES);
'@
        Invoke-Sql $NameA $endpointSql | Out-Null
        Invoke-Sql $NameB $endpointSql | Out-Null
        Write-Host 'endpoints up'

        # The database must be in FULL recovery with a full backup before an availability group can take it.
        Invoke-Sql $NameA @"
USE master;
CREATE DATABASE [$DatabaseName];
ALTER DATABASE [$DatabaseName] SET RECOVERY FULL;
GO
CREATE TABLE [$DatabaseName].dbo.Orders (OrderId integer IDENTITY PRIMARY KEY, Note nvarchar(50) NOT NULL);
INSERT [$DatabaseName].dbo.Orders (Note) VALUES (N'seed');
BACKUP DATABASE [$DatabaseName] TO DISK = '$CertDir/$DatabaseName.bak' WITH INIT;
GO
CREATE AVAILABILITY GROUP [$AgA] WITH (CLUSTER_TYPE = NONE)
    FOR DATABASE [$DatabaseName]
    REPLICA ON N'$NameA' WITH (ENDPOINT_URL = N'tcp://${NameA}:5022', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT,
        FAILOVER_MODE = MANUAL, SEEDING_MODE = AUTOMATIC);
"@ | Out-Null
        # The forwarder's group is created with no database: automatic seeding through the DAG creates it.
        Invoke-Sql $NameB @"
USE master;
CREATE AVAILABILITY GROUP [$AgB] WITH (CLUSTER_TYPE = NONE)
    FOR REPLICA ON N'$NameB' WITH (ENDPOINT_URL = N'tcp://${NameB}:5022', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT,
        FAILOVER_MODE = MANUAL, SEEDING_MODE = AUTOMATIC);
ALTER AVAILABILITY GROUP [$AgB] GRANT CREATE ANY DATABASE;
"@ | Out-Null
        Write-Host 'single-replica availability groups created'

        $members = @"
'$AgA' WITH (LISTENER_URL = 'tcp://${NameA}:5022', AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT, FAILOVER_MODE = MANUAL, SEEDING_MODE = AUTOMATIC),
'$AgB' WITH (LISTENER_URL = 'tcp://${NameB}:5022', AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT, FAILOVER_MODE = MANUAL, SEEDING_MODE = AUTOMATIC)
"@
        Invoke-Sql $NameA "USE master; CREATE AVAILABILITY GROUP [$DagName] WITH (DISTRIBUTED) AVAILABILITY GROUP ON $members;" | Out-Null
        Invoke-Sql $NameB "USE master; ALTER AVAILABILITY GROUP [$DagName] JOIN AVAILABILITY GROUP ON $members;" | Out-Null
        Write-Host "$DagName created and joined"

        $deadline = [DateTime]::UtcNow.AddSeconds($ReadyTimeoutSeconds)
        $seeded = $false
        while ([DateTime]::UtcNow -lt $deadline) {
            $rows = Invoke-Sql $NameB "SET NOCOUNT ON; SELECT COUNT(*) FROM sys.databases AS d JOIN sys.dm_hadr_database_replica_states AS s ON s.database_id = d.database_id WHERE d.name = N'$DatabaseName' AND s.is_local = 1;"
            if (($rows | Where-Object { $_ -match '^\d+$' } | Select-Object -First 1) -gt 0) { $seeded = $true; break }
            Start-Sleep -Seconds 3
        }
        if (-not $seeded) { throw "$DatabaseName did not seed to the forwarder within $ReadyTimeoutSeconds seconds" }
        Write-Host "$DatabaseName seeded to the forwarder"

        $hostName = if ($ConnectHost) { $ConnectHost } else { [Net.Dns]::GetHostName() }
        [ordered]@{
            dag = $DagName; database = $DatabaseName; endpoint = 'dag_rig_endpoint'; user = 'sa'; passwordFile = 'sa-password'
            a = [ordered]@{ container = $NameA; ag = $AgA; host = $hostName; port = (Get-PublishedPort $NameA) }
            b = [ordered]@{ container = $NameB; ag = $AgB; host = $hostName; port = (Get-PublishedPort $NameB) }
        } | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $StateDir 'connection.json') -Encoding utf8NoBOM
        Write-Host "up: settings at $(Join-Path $StateDir 'connection.json')"
    }
    catch {
        Write-Warning "Up failed: $($_.Exception.Message). Tearing the run down."
        Invoke-Down
        throw
    }
}

switch ($Mode) {
    'Up' { Invoke-Up }
    'Down' { Invoke-Down }
    'Env' {
        $settings = Join-Path $StateDir 'connection.json'
        if (-not (Test-Path -LiteralPath $settings)) { throw "no settings at $settings (-Mode Up writes it)" }
        Write-Output "DARLING_TEST_DAG_SETTINGS=$settings"
    }
}
