<#
.SYNOPSIS
    #14304: reports what a leg of darling-msi.yml is waiting for when it runs past its normal time.
.DESCRIPTION
    The workflow starts this beside darling-msi.ps1 and stops it when the leg ends. It writes one report at each of the
    two times, to the job log and to C:\darling-msi-work\hang-report.txt, which the workflow uploads.
#>
param(
    [Parameter(Mandatory)][double]$FirstReportMinutes,
    [Parameter(Mandatory)][double]$LastReportMinutes
)
$ErrorActionPreference = 'Continue'
$work = 'C:\darling-msi-work'
$report = Join-Path $work 'hang-report.txt'
$since = (Get-Process -Id $PID).StartTime
$secret = 'PASSWORD|PASSWD|PWD|TOKEN|SECRET'
New-Item -ItemType Directory -Force -Path $work | Out-Null

function Hide-Secret([string]$line) {
    if ($line -match $secret) { return '(left out: it can hold a secret)' }
    # The package's custom action passes its whole script as one -EncodedCommand argument.
    if ($line.Length -gt 500) { return $line.Substring(0, 500) + '...' }
    $line
}

function Get-Report([double]$minutes) {
    "##### the leg is still running after $minutes minutes ($([DateTime]::UtcNow.ToString('u')))"

    '----- processes started since the leg began'
    Get-CimInstance Win32_Process -OperationTimeoutSec 20 |
        Where-Object { $_.CreationDate -ge $since -and $_.ProcessId -ne $PID } |
        Sort-Object CreationDate |
        ForEach-Object { "{0,6}  parent {1,6}  {2:HH:mm:ss}  {3}  {4}" -f $_.ProcessId, $_.ParentProcessId, $_.CreationDate, $_.Name, (Hide-Secret $_.CommandLine) }

    '----- open windows'
    Get-Process | Where-Object { $_.MainWindowTitle } | ForEach-Object { "{0,6}  {1}  {2}" -f $_.Id, $_.ProcessName, (Hide-Secret $_.MainWindowTitle) }

    '----- services'
    Get-CimInstance Win32_Service -Filter "Name LIKE 'PerformanceMonitor%' OR Name = 'msiserver'" -OperationTimeoutSec 20 |
        ForEach-Object { "$($_.Name): $($_.State), process $($_.ProcessId)" }

    # By creation time: NTFS can leave the write time of a file stale while a process holds it open.
    $log = Get-ChildItem -Path (Join-Path $work '*') -Include '*.log', '*.out.txt' -File | Sort-Object CreationTime | Select-Object -Last 1
    if ($log) {
        "----- end of $($log.FullName)"
        Get-Content -LiteralPath $log.FullName -Tail 60 | ForEach-Object { Hide-Secret $_ }
    }
    else { '----- no log yet' }
    '##### end of the report'
}

foreach ($minutes in $FirstReportMinutes, $LastReportMinutes) {
    $wait = $since.AddMinutes($minutes) - (Get-Date)
    if ($wait -gt [TimeSpan]::Zero) { Start-Sleep -Duration $wait }
    Get-Report $minutes 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath $report -Append
}
