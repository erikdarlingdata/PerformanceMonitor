#Requires -Version 7.0
<#
.SYNOPSIS
  #12271: a throwaway Aurora PostgreSQL or RDS PostgreSQL target for the live collector tests, made and removed with the
  AWS CLI. Every resource it makes carries the tags pm-test=managed-pg-kit and pm-test-run=<run id>.

.DESCRIPTION
  -Mode Up       create the target: security group (5432 open to -AllowCidr only), DB subnet group in the default VPC,
                 parameter group(s) with -Profile applied, then the Aurora cluster with a Serverless v2 writer (and a
                 reader with -Reader) or one RDS PostgreSQL instance. Waits until every instance is available. With
                 -WithApiIdentity it then does what -Mode Identity does.
  -Mode Identity #12288: give an existing run a read-only AWS identity for the AWS-routed collectors: a tagged IAM user
                 with one inline policy (only the read actions in $ApiIdentityActions) and one access key, written to
                 <run folder>\aws-key. -Mode Env then names that file (DARLING_TEST_PG_MANAGED_AWS_KEYFILE), never the key.
  -Mode Profile  apply -Profile to an existing run: parameter group values, Performance Insights per instance, and a
                 reboot of every instance when a static parameter (shared_preload_libraries) changed.
  -Mode Env      print the NAME=VALUE lines PgCollectorsOnManagedTargetLiveTests reads, the shape start-test-pg.ps1
                 -Mode Env prints. The password is NOT in them: the connection string names a pgpass file (Passfile=).
  -Mode Status   one line per resource of the run.
  -Mode Down     delete every resource tagged with -RunId (the IAM user first, with its key and policy), wait, then verify
                 by tag that none is left.
  -Mode Sweep    the same for every run: anything tagged pm-test=managed-pg-kit, whatever its run id.

  State (resource names, endpoints, the generated master password, the pgpass file) lives under -StateDir\<run id>,
  outside the repository. The password is generated here, written only to that folder, and reaches the AWS CLI through a
  --cli-input-json file that is deleted after the call, never through a command-line argument.

.EXAMPLE
  ./managed-pg-kit.ps1 -Mode Up -Engine aurora -Reader -Profile full
  foreach ($line in @(./managed-pg-kit.ps1 -Mode Env -RunId <id>)) { $n, $v = $line -split '=', 2; [Environment]::SetEnvironmentVariable($n, $v) }
  ./managed-pg-kit.ps1 -Mode Profile -RunId <id> -Profile bare
  ./managed-pg-kit.ps1 -Mode Down -RunId <id>
  ./managed-pg-kit.ps1 -Mode Sweep
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('Up', 'Identity', 'Profile', 'Env', 'Status', 'Down', 'Sweep')][string] $Mode,
    # #12288: Up also makes the run's read-only AWS identity (what -Mode Identity makes for a run that is already up).
    [switch] $WithApiIdentity,
    # Up makes one when empty (printed on the first line). Every other mode but Sweep needs it.
    [string] $RunId,
    [ValidateSet('aurora', 'rds')][string] $Engine = 'aurora',
    # Empty: the newest version AWS offers for the engine in the region.
    [string] $EngineVersion,
    [switch] $Reader,
    [ValidateSet('full', 'bare')][string] $Profile = 'full',
    # Empty: the AWS CLI's configured region, else us-east-1.
    [string] $Region,
    [double] $MinAcu = 0.5,
    [double] $MaxAcu = 2,
    # RDS only. Performance Insights is not offered on the micro and small burstable classes, so the default is medium.
    [string] $InstanceClass = 'db.t4g.medium',
    # Empty: this machine's egress address as https://checkip.amazonaws.com reports it, as a /32. More than one: comma list.
    [string] $AllowCidr,
    [string] $StateDir = (Join-Path ([IO.Path]::GetTempPath()) 'pm-managed-pg')
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$KitTagKey = 'pm-test'
$KitTagValue = 'managed-pg-kit'
$RunTagKey = 'pm-test-run'
$MasterUser = 'pmadmin'
# #12288: the IAM user -WithApiIdentity makes lives under this path, so Down and Sweep list only kit users before the tag check.
$IamPath = '/pm-test/'
$ApiPolicyName = 'pmk-collector-reads'
# Every AWS action the AWS-routed PostgreSQL collectors call (Darling.Service/Targets), and nothing else.
$ApiIdentityActions = @(
    'rds:DescribeDBInstances', 'rds:DescribeDBClusters',                     # endpoint to instance, Performance Insights resource id
    'rds:DescribeDBLogFiles', 'rds:DownloadDBLogFilePortion',                # pg_deadlocks, pg_log_events, pg_plan_capture
    'pi:GetResourceMetrics', 'pi:DescribeDimensionKeys',                     # pg_cpu_utilization, pg_wait_insights
    'rds:DescribeEvents', 'rds:DescribePendingMaintenanceActions',           # pg_instance_events, pg_instance_cluster
    'cloudwatch:GetMetricData')                                              # pg_instance_metrics

if (-not $Region) {
    $Region = (& aws configure get region 2>$null)
    if (-not $Region) { $Region = 'us-east-1' }
}

function Invoke-Aws {
    <# One AWS CLI call in the kit's region, JSON out. Throws with the CLI's own message on a non-zero exit. #>
    param([Parameter(ValueFromRemainingArguments)][string[]] $Arguments)
    $errFile = [IO.Path]::GetTempFileName()
    try {
        $out = & aws @Arguments --region $Region --output json 2>$errFile
        if ($LASTEXITCODE -ne 0) {
            throw "aws $($Arguments[0]) $($Arguments[1]) failed: $((Get-Content -Raw $errFile).Trim())"
        }
        $text = ($out -join "`n").Trim()
        if ($text) { return $text | ConvertFrom-Json -Depth 20 }
    }
    finally { Remove-Item -LiteralPath $errFile -ErrorAction SilentlyContinue }
}

function Invoke-AwsWithJson {
    <# A call whose input carries the password: it goes through a file that is deleted after the call. #>
    param([string] $Service, [string] $Operation, [hashtable] $Body, [string] $Folder)
    $file = Join-Path $Folder ("input-" + [Guid]::NewGuid().ToString('N') + '.json')
    try {
        $Body | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $file -Encoding utf8NoBOM
        return Invoke-Aws $Service $Operation --cli-input-json "file://$file"
    }
    finally { Remove-Item -LiteralPath $file -ErrorAction SilentlyContinue }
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
    <# Letters and digits only: RDS refuses / @ " and space, and nothing here needs escaping in a pgpass line. #>
    $alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789'.ToCharArray()
    -join (1..32 | ForEach-Object { $alphabet[[Security.Cryptography.RandomNumberGenerator]::GetInt32($alphabet.Length)] })
}

function Get-TagList([string] $Id) {
    @(@{ Key = $KitTagKey; Value = $KitTagValue }, @{ Key = $RunTagKey; Value = $Id })
}

function Get-TagArgs([string] $Id) { @('--tags', "Key=$KitTagKey,Value=$KitTagValue", "Key=$RunTagKey,Value=$Id") }

<#
  The profiles. Static = applied only after a reboot (pending-reboot). A $null value resets the parameter to the engine
  default. Values follow what the collectors read: pg_stat_statements for pg_statement_stats and friends, auto_explain
  for plan capture, track_io_timing for the I/O columns, and the log settings the log readers parse (#12271).
#>
$Profiles = @{
    full = [ordered]@{
        Parameters = @(
            @{ Name = 'shared_preload_libraries'; Value = 'pg_stat_statements,auto_explain'; Static = $true }
            @{ Name = 'track_io_timing'; Value = '1'; Static = $false }
            @{ Name = 'pg_stat_statements.track'; Value = 'all'; Static = $false }
            @{ Name = 'auto_explain.log_min_duration'; Value = '1000'; Static = $false }
            @{ Name = 'auto_explain.log_format'; Value = 'json'; Static = $false }
            @{ Name = 'log_min_duration_statement'; Value = '1000'; Static = $false }
            @{ Name = 'log_lock_waits'; Value = '1'; Static = $false }
            @{ Name = 'log_temp_files'; Value = '0'; Static = $false }
            @{ Name = 'log_autovacuum_min_duration'; Value = '10000'; Static = $false }
            @{ Name = 'log_checkpoints'; Value = '1'; Static = $false }
            @{ Name = 'log_destination'; Value = 'csvlog'; Static = $false }
            @{ Name = 'rds.force_ssl'; Value = '1'; Static = $false }
        )
        PerformanceInsights = $true
    }
    bare = [ordered]@{
        Parameters = @(
            # Empty preloads nothing. If AWS refuses an empty value the kit resets it to the engine default and says so.
            @{ Name = 'shared_preload_libraries'; Value = ''; Static = $true }
            @{ Name = 'track_io_timing'; Value = $null; Static = $false }
            @{ Name = 'pg_stat_statements.track'; Value = $null; Static = $false }
            @{ Name = 'auto_explain.log_min_duration'; Value = $null; Static = $false }
            @{ Name = 'auto_explain.log_format'; Value = $null; Static = $false }
            @{ Name = 'log_min_duration_statement'; Value = $null; Static = $false }
            @{ Name = 'log_lock_waits'; Value = $null; Static = $false }
            @{ Name = 'log_temp_files'; Value = $null; Static = $false }
            @{ Name = 'log_autovacuum_min_duration'; Value = $null; Static = $false }
            @{ Name = 'log_checkpoints'; Value = $null; Static = $false }
            @{ Name = 'log_destination'; Value = $null; Static = $false }
            @{ Name = 'rds.force_ssl'; Value = '1'; Static = $false }
        )
        PerformanceInsights = $false
    }
}

function Get-ParameterGroupKind([hashtable] $State) {
    # Aurora keeps every profile setting in the cluster parameter group; RDS in the instance's DB parameter group.
    if ($State.Engine -eq 'aurora') { 'cluster' } else { 'db' }
}

function Get-UserParameterValues([hashtable] $State) {
    $values = @{}
    if ((Get-ParameterGroupKind $State) -eq 'cluster') {
        $r = Invoke-Aws rds describe-db-cluster-parameters --db-cluster-parameter-group-name $State.ClusterParameterGroup --source user
        foreach ($p in @($r.Parameters)) { $values[$p.ParameterName] = $p.PSObject.Properties['ParameterValue']?.Value }
    }
    else {
        $r = Invoke-Aws rds describe-db-parameters --db-parameter-group-name $State.DbParameterGroup --source user
        foreach ($p in @($r.Parameters)) { $values[$p.ParameterName] = $p.PSObject.Properties['ParameterValue']?.Value }
    }
    return $values
}

function Set-ProfileParameters([hashtable] $State, [string] $ProfileName) {
    <# Applies the profile's values. Returns $true when a static parameter's value changed (a reboot is needed). #>
    $kind = Get-ParameterGroupKind $State
    $current = Get-UserParameterValues $State
    $staticChanged = $false
    $set = @()
    $reset = @()
    foreach ($p in $Profiles[$ProfileName].Parameters) {
        $have = $current[$p.Name]
        $method = if ($p.Static) { 'pending-reboot' } else { 'immediate' }
        if ($null -eq $p.Value) {
            # Reset whatever the user-source listing says: on the first run's switch to bare it left out
            # track_io_timing, log_destination and log_autovacuum_min_duration, which full had set. A reset of a
            # parameter already at its default is harmless.
            $reset += @{ ParameterName = $p.Name; ApplyMethod = $method }
            if ($p.Static -and $current.ContainsKey($p.Name)) { $staticChanged = $true }
        }
        elseif ($have -ne $p.Value -or -not $current.ContainsKey($p.Name)) {
            $set += @{ ParameterName = $p.Name; ParameterValue = $p.Value; ApplyMethod = $method }
            if ($p.Static) { $staticChanged = $true }
        }
    }

    $folder = Get-RunFolder $State.RunId
    foreach ($param in $set) {
        $body = if ($kind -eq 'cluster') { @{ DBClusterParameterGroupName = $State.ClusterParameterGroup; Parameters = @($param) } }
                else { @{ DBParameterGroupName = $State.DbParameterGroup; Parameters = @($param) } }
        $operation = if ($kind -eq 'cluster') { 'modify-db-cluster-parameter-group' } else { 'modify-db-parameter-group' }
        try {
            $null = Invoke-AwsWithJson rds $operation $body $folder
            Write-Host "  set $($param.ParameterName) = '$($param.ParameterValue)' ($($param.ApplyMethod))"
        }
        catch {
            if ($param.ParameterValue -eq '') {
                # An empty value is refused: fall back to the engine default, which the Env and test output then show.
                Write-Warning "AWS refused an empty $($param.ParameterName); resetting it to the engine default instead: $($_.Exception.Message)"
                $reset += @{ ParameterName = $param.ParameterName; ApplyMethod = $param.ApplyMethod }
            }
            elseif ($param.ParameterName -eq 'shared_preload_libraries') { throw }
            else {
                # A setting this engine version does not offer in this group: the run goes on without it, and says so.
                Write-Warning "AWS refused $($param.ParameterName) = '$($param.ParameterValue)', the run goes on without it: $($_.Exception.Message)"
            }
        }
    }
    # #12288: one reset per parameter. A single call with every name failed whole on the first one the group does not
    # define (log_checkpoints in an Aurora cluster group), which left track_io_timing and the log settings at the full values.
    $operation = if ($kind -eq 'cluster') { 'reset-db-cluster-parameter-group' } else { 'reset-db-parameter-group' }
    foreach ($param in $reset) {
        $body = if ($kind -eq 'cluster') { @{ DBClusterParameterGroupName = $State.ClusterParameterGroup; Parameters = @($param) } }
                else { @{ DBParameterGroupName = $State.DbParameterGroup; Parameters = @($param) } }
        try {
            $null = Invoke-AwsWithJson rds $operation $body $folder
            Write-Host "  reset $($param.ParameterName) to default ($($param.ApplyMethod))"
        }
        catch {
            if ($_.Exception.Message -notmatch 'not defined for the specified group') { throw }
            Write-Warning "the parameter group does not define $($param.ParameterName), so there is nothing to reset"
        }
    }
    return $staticChanged
}

function Wait-Instances([string[]] $Ids) {
    foreach ($id in $Ids) {
        Write-Host "  waiting for $id to be available..."
        & aws rds wait db-instance-available --db-instance-identifier $id --region $Region
        if ($LASTEXITCODE -ne 0) { throw "waiting for $id failed" }
    }
}

function Get-InstanceIds([hashtable] $State) {
    $ids = @($State.WriterInstance)
    if ($State.ReaderInstance) { $ids += $State.ReaderInstance }
    return $ids
}

function Set-PerformanceInsights([hashtable] $State, [bool] $On) {
    foreach ($id in Get-InstanceIds $State) {
        $d = (Invoke-Aws rds describe-db-instances --db-instance-identifier $id).DBInstances[0]
        if ([bool]($d.PSObject.Properties['PerformanceInsightsEnabled']?.Value) -eq $On) { continue }
        $flag = if ($On) { '--enable-performance-insights' } else { '--no-enable-performance-insights' }
        $null = Invoke-Aws rds modify-db-instance --db-instance-identifier $id $flag --apply-immediately
        Write-Host "  Performance Insights $(if ($On) { 'on' } else { 'off' }) for $id"
    }
}

function Wait-ParameterApply([hashtable] $State) {
    <# A reboot right after a parameter group change can come before the change reaches the instance. Wait until every
       instance reports pending-reboot or in-sync for its group, up to 5 minutes. #>
    $deadline = (Get-Date).AddMinutes(5)
    while ((Get-Date) -lt $deadline) {
        $statuses = @()
        if ($State.Engine -eq 'aurora') {
            $c = (Invoke-Aws rds describe-db-clusters --db-cluster-identifier $State.Cluster).DBClusters[0]
            $statuses = @($c.DBClusterMembers | ForEach-Object DBClusterParameterGroupStatus)
        }
        else {
            $d = (Invoke-Aws rds describe-db-instances --db-instance-identifier $State.WriterInstance).DBInstances[0]
            $statuses = @($d.DBParameterGroups | ForEach-Object ParameterApplyStatus)
        }
        if (@($statuses | Where-Object { $_ -notin @('pending-reboot', 'in-sync') }).Count -eq 0) { return }
        Start-Sleep -Seconds 10
    }
    Write-Warning 'parameter group status did not settle in 5 minutes; rebooting anyway'
}

function Test-PendingReboot([hashtable] $State) {
    <# #12288: true when an instance still reports pending-reboot for its parameter group. A Profile run that failed after
       setting a static parameter leaves it pending, and the next run sees the value already set, so it would not reboot. #>
    if ($State.Engine -eq 'aurora') {
        $statuses = @((Invoke-Aws rds describe-db-clusters --db-cluster-identifier $State.Cluster).DBClusters[0].DBClusterMembers | ForEach-Object DBClusterParameterGroupStatus)
    }
    else {
        $statuses = @((Invoke-Aws rds describe-db-instances --db-instance-identifier $State.WriterInstance).DBInstances[0].DBParameterGroups | ForEach-Object ParameterApplyStatus)
    }
    return @($statuses | Where-Object { $_ -eq 'pending-reboot' }).Count -gt 0
}

function Invoke-Reboot([hashtable] $State) {
    Wait-ParameterApply $State
    foreach ($id in Get-InstanceIds $State) {
        $null = Invoke-Aws rds reboot-db-instance --db-instance-identifier $id
        Write-Host "  rebooting $id"
    }
    Start-Sleep -Seconds 20
    Wait-Instances (Get-InstanceIds $State)
}

function Get-Endpoints([hashtable] $State) {
    if ($State.Engine -eq 'aurora') {
        $c = (Invoke-Aws rds describe-db-clusters --db-cluster-identifier $State.Cluster).DBClusters[0]
        $State.WriterEndpoint = $c.Endpoint
        $State.ReaderEndpoint = if ($State.ReaderInstance) {
            # The reader instance's own endpoint, not the cluster reader endpoint, so the test reaches the replica for sure.
            (Invoke-Aws rds describe-db-instances --db-instance-identifier $State.ReaderInstance).DBInstances[0].Endpoint.Address
        } else { $null }
        $State.Port = [int]$c.Port
    }
    else {
        $d = (Invoke-Aws rds describe-db-instances --db-instance-identifier $State.WriterInstance).DBInstances[0]
        $State.WriterEndpoint = $d.Endpoint.Address
        $State.ReaderEndpoint = $null
        $State.Port = [int]$d.Endpoint.Port
    }
}

function Invoke-Up {
    if (-not $RunId) { $script:RunId = 'r' + (Get-Date -Format 'MMddHHmmss') }
    if ($RunId -notmatch '^[a-z][a-z0-9]{0,15}$') { throw "-RunId must be a lowercase letter then up to 15 lowercase letters or digits, not '$RunId'" }
    $folder = Get-RunFolder $RunId
    if (Test-Path -LiteralPath (Join-Path $folder 'state.json')) { throw "run '$RunId' already has state under $folder" }
    $null = New-Item -ItemType Directory -Force -Path $folder
    Write-Output "run id: $RunId (region $Region, engine $Engine, profile $Profile)"

    $engineName = if ($Engine -eq 'aurora') { 'aurora-postgresql' } else { 'postgres' }
    if (-not $EngineVersion) {
        $versions = Invoke-Aws rds describe-db-engine-versions --engine $engineName --default-only
        $script:EngineVersion = @($versions.DBEngineVersions)[0].EngineVersion
    }
    $family = (Invoke-Aws rds describe-db-engine-versions --engine $engineName --engine-version $EngineVersion).DBEngineVersions[0].DBParameterGroupFamily
    if (-not $AllowCidr) { $script:AllowCidr = ((Invoke-RestMethod -Uri 'https://checkip.amazonaws.com').Trim()) + '/32' }
    foreach ($cidr in $AllowCidr -split ',') {
        if ($cidr.Trim() -eq '0.0.0.0/0') { throw '-AllowCidr must not open 5432 to the world' }
    }

    $name = "pmk-$RunId"
    $state = @{
        RunId = $RunId; Region = $Region; Engine = $Engine; EngineVersion = $EngineVersion; Profile = $Profile
        SecurityGroupName = $name; SubnetGroup = $name
        ClusterParameterGroup = if ($Engine -eq 'aurora') { "$name-cpg" } else { $null }
        DbParameterGroup = "$name-pg"
        Cluster = if ($Engine -eq 'aurora') { $name } else { $null }
        WriterInstance = "$name-w"
        ReaderInstance = if ($Engine -eq 'aurora' -and $Reader) { "$name-r" } else { $null }
    }
    $password = New-Password
    Set-Content -LiteralPath (Join-Path $folder 'password.txt') -Value $password -NoNewline -Encoding utf8NoBOM
    Set-Content -LiteralPath (Join-Path $folder 'pgpass') -Value "*:*:*:${MasterUser}:$password" -Encoding utf8NoBOM
    Save-State $state

    $vpc = @((Invoke-Aws ec2 describe-vpcs --filters 'Name=isDefault,Values=true').Vpcs)
    if ($vpc.Count -eq 0) { throw "region $Region has no default VPC; the kit uses its public subnets" }
    $vpcId = $vpc[0].VpcId
    $subnets = @((Invoke-Aws ec2 describe-subnets --filters "Name=vpc-id,Values=$vpcId" "Name=default-for-az,Values=true").Subnets | ForEach-Object SubnetId)
    if ($subnets.Count -lt 2) { throw "the default VPC has $($subnets.Count) default subnet(s); a DB subnet group needs two zones" }

    Write-Host "creating security group $name"
    $sg = Invoke-Aws ec2 create-security-group --group-name $name --description "pm managed-pg-kit $RunId" --vpc-id $vpcId `
        --tag-specifications "ResourceType=security-group,Tags=[{Key=$KitTagKey,Value=$KitTagValue},{Key=$RunTagKey,Value=$RunId}]"
    $state.SecurityGroupId = $sg.GroupId
    Save-State $state
    foreach ($cidr in $AllowCidr -split ',') {
        $null = Invoke-Aws ec2 authorize-security-group-ingress --group-id $sg.GroupId `
            --ip-permissions "IpProtocol=tcp,FromPort=5432,ToPort=5432,IpRanges=[{CidrIp=$($cidr.Trim()),Description=pm-managed-pg-kit}]"
    }

    # Splatted, not passed as @(...): Invoke-Aws takes [string[]], which would join a nested array into one argument.
    $tagArgs = Get-TagArgs $RunId
    Write-Host "creating DB subnet group $name"
    $null = Invoke-Aws rds create-db-subnet-group --db-subnet-group-name $name --db-subnet-group-description "pm managed-pg-kit $RunId" `
        --subnet-ids @subnets @tagArgs

    Write-Host "creating parameter group(s) in family $family"
    if ($Engine -eq 'aurora') {
        $null = Invoke-Aws rds create-db-cluster-parameter-group --db-cluster-parameter-group-name $state.ClusterParameterGroup `
            --db-parameter-group-family $family --description "pm managed-pg-kit $RunId" @tagArgs
    }
    $null = Invoke-Aws rds create-db-parameter-group --db-parameter-group-name $state.DbParameterGroup `
        --db-parameter-group-family $family --description "pm managed-pg-kit $RunId" @tagArgs
    $null = Set-ProfileParameters $state $Profile
    $pi = [bool]$Profiles[$Profile].PerformanceInsights

    if ($Engine -eq 'aurora') {
        Write-Host "creating Aurora cluster $name ($EngineVersion, Serverless v2 $MinAcu-$MaxAcu ACU)"
        $null = Invoke-AwsWithJson rds create-db-cluster @{
            DBClusterIdentifier = $name; Engine = $engineName; EngineVersion = $EngineVersion
            MasterUsername = $MasterUser; MasterUserPassword = $password
            DBClusterParameterGroupName = $state.ClusterParameterGroup; DBSubnetGroupName = $name
            VpcSecurityGroupIds = @($sg.GroupId); StorageEncrypted = $true; BackupRetentionPeriod = 1; DeletionProtection = $false
            ServerlessV2ScalingConfiguration = @{ MinCapacity = $MinAcu; MaxCapacity = $MaxAcu }
            Tags = @(Get-TagList $RunId)
        } $folder
        foreach ($instance in Get-InstanceIds $state) {
            Write-Host "creating instance $instance (db.serverless, Performance Insights $(if ($pi) { 'on' } else { 'off' }))"
            $body = @{
                DBInstanceIdentifier = $instance; DBClusterIdentifier = $name; Engine = $engineName; DBInstanceClass = 'db.serverless'
                PubliclyAccessible = $true; DBParameterGroupName = $state.DbParameterGroup; EnablePerformanceInsights = $pi
                Tags = @(Get-TagList $RunId)
            }
            if ($pi) { $body.PerformanceInsightsRetentionPeriod = 7 }
            $null = Invoke-AwsWithJson rds create-db-instance $body $folder
        }
    }
    else {
        Write-Host "creating RDS PostgreSQL instance $($state.WriterInstance) ($EngineVersion, $InstanceClass)"
        $body = @{
            DBInstanceIdentifier = $state.WriterInstance; Engine = $engineName; EngineVersion = $EngineVersion; DBInstanceClass = $InstanceClass
            AllocatedStorage = 20; StorageType = 'gp3'; MasterUsername = $MasterUser; MasterUserPassword = $password
            DBParameterGroupName = $state.DbParameterGroup; DBSubnetGroupName = $name; VpcSecurityGroupIds = @($sg.GroupId)
            PubliclyAccessible = $true; MultiAZ = $false; BackupRetentionPeriod = 0; StorageEncrypted = $true; DeletionProtection = $false
            EnablePerformanceInsights = $pi; Tags = @(Get-TagList $RunId)
        }
        if ($pi) { $body.PerformanceInsightsRetentionPeriod = 7 }
        $null = Invoke-AwsWithJson rds create-db-instance $body $folder
    }
    Wait-Instances (Get-InstanceIds $state)
    Get-Endpoints $state
    Save-State $state
    if ($WithApiIdentity) { New-ApiIdentity $state }
    Write-Output "run $RunId is up. Next: -Mode Env -RunId $RunId"
}

function Invoke-Profile {
    $state = Read-State $RunId
    Write-Host "applying profile $Profile to run $RunId"
    $staticChanged = Set-ProfileParameters $state $Profile
    Set-PerformanceInsights $state ([bool]$Profiles[$Profile].PerformanceInsights)
    Start-Sleep -Seconds 15
    Wait-Instances (Get-InstanceIds $state)
    if (-not $staticChanged) {
        # The status reads 'applying' for a while after the change, so wait for it to settle before asking.
        Wait-ParameterApply $state
        if (Test-PendingReboot $state) { $staticChanged = $true }
    }
    if ($staticChanged) { Invoke-Reboot $state }
    $state.Profile = $Profile
    Save-State $state
    Write-Output "run $RunId now has profile $Profile$(if ($staticChanged) { ' (rebooted)' })"
}

function New-ApiIdentity([hashtable] $State) {
    <# #12288: the AWS identity the AWS-routed collectors read under. One IAM user per run, tagged like everything else, with
       one inline policy holding only the read actions the service's code paths call: the RDS log API (pg_deadlocks,
       pg_log_events, pg_plan_capture), Performance Insights (pg_cpu_utilization, pg_wait_insights), the RDS control plane
       (pg_instance_events, pg_instance_cluster) and CloudWatch (pg_instance_metrics). The secret goes to <run folder>\aws-key
       and nowhere else: it is never printed and never passed on a command line. #>
    $user = "pmk-$($State.RunId)-api"
    $folder = Get-RunFolder $State.RunId
    Write-Host "creating IAM user $user (read-only AWS identity for the collectors)"
    $tagArgs = Get-TagArgs $State.RunId
    $null = Invoke-Aws iam create-user --user-name $user --path $IamPath @tagArgs
    $State.ApiUser = $user
    Save-State $State
    $policy = @{
        Version   = '2012-10-17'
        Statement = @(@{
            Sid      = 'PmManagedPgKitCollectorReads'
            Effect   = 'Allow'
            Action   = $ApiIdentityActions
            Resource = '*'
        })
    }
    $policyFile = Join-Path $folder 'api-policy.json'
    $policy | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $policyFile -Encoding utf8NoBOM
    try { $null = Invoke-Aws iam put-user-policy --user-name $user --policy-name $ApiPolicyName --policy-document "file://$policyFile" }
    finally { Remove-Item -LiteralPath $policyFile -ErrorAction SilentlyContinue }
    $key = (Invoke-Aws iam create-access-key --user-name $user).AccessKey
    Set-Content -LiteralPath (Join-Path $folder 'aws-key') -Encoding utf8NoBOM -Value @(
        "AWS_ACCESS_KEY_ID=$($key.AccessKeyId)",
        "AWS_SECRET_ACCESS_KEY=$($key.SecretAccessKey)")
    $key = $null
    Write-Output "run $($State.RunId) has an AWS identity ($user, $(@($ApiIdentityActions).Count) read actions). -Mode Env names its key file."
}

function Invoke-Env {
    $state = Read-State $RunId
    $passfile = Join-Path (Get-RunFolder $RunId) 'pgpass'
    $c = { param($endpoint) "Host=$endpoint;Port=$($state.Port);Username=$MasterUser;Database=postgres;SSL Mode=Require;Passfile=$passfile" }
    $vars = [ordered]@{
        DARLING_TEST_PG_MANAGED_TARGET  = & $c $state.WriterEndpoint
        DARLING_TEST_PG_MANAGED_KIND    = $state.Engine
        DARLING_TEST_PG_MANAGED_PROFILE = $state.Profile
    }
    if ($state.ReaderEndpoint) { $vars.DARLING_TEST_PG_MANAGED_READER = & $c $state.ReaderEndpoint }
    # #12288: the path of the key file, never the key, the same way the connection strings name the pgpass file.
    $keyFile = Join-Path (Get-RunFolder $RunId) 'aws-key'
    if (Test-Path -LiteralPath $keyFile) { $vars.DARLING_TEST_PG_MANAGED_AWS_KEYFILE = $keyFile }
    foreach ($k in $vars.Keys) { Write-Output "$k=$($vars[$k])" }
}

function Test-HasKitTag($tags, [string] $Id) {
    $list = @($tags)
    $kit = @($list | Where-Object { $_.Key -eq $KitTagKey -and $_.Value -eq $KitTagValue }).Count -gt 0
    if (-not $kit) { return $false }
    if (-not $Id) { return $true }
    return @($list | Where-Object { $_.Key -eq $RunTagKey -and $_.Value -eq $Id }).Count -gt 0
}

function Get-KitResources([string] $Id) {
    <# Every kit resource that still exists, found by tag (all runs when $Id is empty). Only resources that carry
       pm-test=managed-pg-kit are ever returned, so Down and Sweep cannot reach anything the kit did not make. #>
    $found = [ordered]@{ Instances = @(); Clusters = @(); ClusterParameterGroups = @(); DbParameterGroups = @(); SubnetGroups = @(); SecurityGroups = @(); IamUsers = @() }
    # #12288: IAM users under the kit's path, then the tags decide, the same two steps as the parameter groups below.
    foreach ($u in @((Invoke-Aws iam list-users --path-prefix $IamPath).Users)) {
        if (Test-HasKitTag (Invoke-Aws iam list-user-tags --user-name $u.UserName).Tags $Id) { $found.IamUsers += $u.UserName }
    }
    foreach ($d in @((Invoke-Aws rds describe-db-instances).DBInstances)) {
        if (Test-HasKitTag $d.TagList $Id) { $found.Instances += $d.DBInstanceIdentifier }
    }
    foreach ($c in @((Invoke-Aws rds describe-db-clusters).DBClusters)) {
        if (Test-HasKitTag $c.TagList $Id) { $found.Clusters += $c.DBClusterIdentifier }
    }
    # Parameter and subnet groups carry no tags in their describe output: the kit's name prefix narrows the list, then
    # list-tags-for-resource decides.
    foreach ($g in @((Invoke-Aws rds describe-db-cluster-parameter-groups).DBClusterParameterGroups | Where-Object { $_.DBClusterParameterGroupName -like 'pmk-*' })) {
        if (Test-HasKitTag (Invoke-Aws rds list-tags-for-resource --resource-name $g.DBClusterParameterGroupArn).TagList $Id) { $found.ClusterParameterGroups += $g.DBClusterParameterGroupName }
    }
    foreach ($g in @((Invoke-Aws rds describe-db-parameter-groups).DBParameterGroups | Where-Object { $_.DBParameterGroupName -like 'pmk-*' })) {
        if (Test-HasKitTag (Invoke-Aws rds list-tags-for-resource --resource-name $g.DBParameterGroupArn).TagList $Id) { $found.DbParameterGroups += $g.DBParameterGroupName }
    }
    foreach ($g in @((Invoke-Aws rds describe-db-subnet-groups).DBSubnetGroups | Where-Object { $_.DBSubnetGroupName -like 'pmk-*' })) {
        if (Test-HasKitTag (Invoke-Aws rds list-tags-for-resource --resource-name $g.DBSubnetGroupArn).TagList $Id) { $found.SubnetGroups += $g.DBSubnetGroupName }
    }
    $filters = @("Name=tag:$KitTagKey,Values=$KitTagValue")
    if ($Id) { $filters += "Name=tag:$RunTagKey,Values=$Id" }
    foreach ($g in @((Invoke-Aws ec2 describe-security-groups --filters @filters).SecurityGroups)) { $found.SecurityGroups += $g.GroupId }
    return $found
}

function Invoke-UntilReleased([string] $What, [scriptblock] $Delete) {
    <# A group stays in use for a while after the last instance or cluster that used it is gone (the security group until
       the network interfaces are released). Retry the delete on that refusal for up to 10 minutes. #>
    $deadline = (Get-Date).AddMinutes(10)
    while ($true) {
        try { $null = & $Delete; Write-Host "deleted $What"; return }
        catch {
            if ((Get-Date) -gt $deadline -or $_.Exception.Message -notmatch 'DependencyViolation|InvalidDB\w*State|in use') { throw }
            Start-Sleep -Seconds 15
        }
    }
}

function Remove-KitResources([string] $Id) {
    $scope = if ($Id) { "run $Id" } else { 'every kit run' }
    $r = Get-KitResources $Id
    # #12288: the AWS identity first, so its key stops working before anything else is torn down. A user cannot be deleted
    # while it holds a key or an inline policy, so those go first.
    foreach ($user in $r.IamUsers) {
        foreach ($k in @((Invoke-Aws iam list-access-keys --user-name $user).AccessKeyMetadata)) {
            $null = Invoke-Aws iam delete-access-key --user-name $user --access-key-id $k.AccessKeyId
        }
        foreach ($p in @((Invoke-Aws iam list-user-policies --user-name $user).PolicyNames)) {
            $null = Invoke-Aws iam delete-user-policy --user-name $user --policy-name $p
        }
        $null = Invoke-Aws iam delete-user --user-name $user
        Write-Host "deleted IAM user $user, its access key(s) and inline policy"
    }
    foreach ($instance in $r.Instances) {
        Write-Host "deleting instance $instance"
        $d = (Invoke-Aws rds describe-db-instances --db-instance-identifier $instance).DBInstances[0]
        # An Aurora member has no snapshot or automated backup of its own (the cluster does), so it takes neither flag.
        $extra = if ($d.PSObject.Properties['DBClusterIdentifier']?.Value) { @() } else { @('--skip-final-snapshot', '--delete-automated-backups') }
        try { $null = Invoke-Aws rds delete-db-instance --db-instance-identifier $instance @extra }
        catch { if ($_.Exception.Message -notmatch 'already being deleted|InvalidDBInstanceState') { throw } }
    }
    foreach ($instance in $r.Instances) {
        & aws rds wait db-instance-deleted --db-instance-identifier $instance --region $Region
    }
    foreach ($cluster in $r.Clusters) {
        Write-Host "deleting cluster $cluster"
        try { $null = Invoke-Aws rds delete-db-cluster --db-cluster-identifier $cluster --skip-final-snapshot }
        catch { if ($_.Exception.Message -notmatch 'already being deleted|InvalidDBClusterStateFault') { throw } }
    }
    foreach ($cluster in $r.Clusters) {
        $deadline = (Get-Date).AddMinutes(20)
        while ((Get-Date) -lt $deadline) {
            & aws rds describe-db-clusters --db-cluster-identifier $cluster --region $Region --output text --query 'DBClusters[0].Status' 2>$null | Out-Null
            if ($LASTEXITCODE -ne 0) { break }
            Start-Sleep -Seconds 15
        }
    }
    foreach ($g in $r.DbParameterGroups) { Invoke-UntilReleased "DB parameter group $g" { Invoke-Aws rds delete-db-parameter-group --db-parameter-group-name $g } }
    foreach ($g in $r.ClusterParameterGroups) { Invoke-UntilReleased "cluster parameter group $g" { Invoke-Aws rds delete-db-cluster-parameter-group --db-cluster-parameter-group-name $g } }
    foreach ($g in $r.SubnetGroups) { Invoke-UntilReleased "DB subnet group $g" { Invoke-Aws rds delete-db-subnet-group --db-subnet-group-name $g } }
    foreach ($g in $r.SecurityGroups) { Invoke-UntilReleased "security group $g" { Invoke-Aws ec2 delete-security-group --group-id $g } }

    $left = Get-KitResources $Id
    $counts = ($left.Keys | ForEach-Object { "$_=$(@($left[$_]).Count)" }) -join ' '
    Write-Output "verify ($scope, by tag): $counts"
    $total = ($left.Values | ForEach-Object { @($_).Count } | Measure-Object -Sum).Sum
    if ($total -gt 0) { throw "$total kit resource(s) are still there for $scope; run -Mode Down or -Mode Sweep again" }
    if ($Id -and (Test-Path -LiteralPath (Get-RunFolder $Id))) {
        Remove-Item -LiteralPath (Join-Path (Get-RunFolder $Id) 'password.txt'), (Join-Path (Get-RunFolder $Id) 'pgpass'), (Join-Path (Get-RunFolder $Id) 'aws-key') -ErrorAction SilentlyContinue
    }
}

function Invoke-Status {
    $r = Get-KitResources $RunId
    foreach ($k in $r.Keys) { Write-Output "$k ($(@($r[$k]).Count)): $(@($r[$k]) -join ', ')" }
}

switch ($Mode) {
    'Up' { Invoke-Up }
    'Identity' {
        if (-not $RunId) { throw '-Mode Identity needs -RunId' }
        $state = Read-State $RunId
        if ($state.ContainsKey('ApiUser') -and $state.ApiUser) { throw "run '$RunId' already has an AWS identity ($($state.ApiUser))" }
        New-ApiIdentity $state
    }
    'Profile' { if (-not $RunId) { throw '-Mode Profile needs -RunId' }; Invoke-Profile }
    'Env' { if (-not $RunId) { throw '-Mode Env needs -RunId' }; Invoke-Env }
    'Status' { Invoke-Status }
    'Down' { if (-not $RunId) { throw '-Mode Down needs -RunId (use -Mode Sweep for every run)' }; Remove-KitResources $RunId }
    'Sweep' { Remove-KitResources $null }
}
