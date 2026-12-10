<#
.SYNOPSIS
  Waits until a just-started throwaway PostgreSQL accepts connections (#10015).
.DESCRIPTION
  `pg_ctl -w start` printed "server started" and the very next `createdb` was still refused with "the database system is
  not yet accepting connections" (run 46218310780, port 5544). This asks the server itself, with pg_isready, once a second
  for up to -Tries seconds. If it never answers it prints the last 50 lines of the server log and throws.
#>
param(
    [Parameter(Mandatory)][string]$Bin,
    [Parameter(Mandatory)][int]$Port,
    [string]$LogFile,
    [int]$Tries = 60
)
$ErrorActionPreference = 'Stop'
for ($i = 1; $i -le $Tries; $i++) {
    & "$Bin\pg_isready.exe" -h 127.0.0.1 -p $Port | Out-Null
    if ($LASTEXITCODE -eq 0) { $global:LASTEXITCODE = 0; return }
    Start-Sleep -Seconds 1
}
if ($LogFile -and (Test-Path $LogFile)) { Get-Content $LogFile -Tail 50 }
throw "PostgreSQL on port $Port still not accepting connections after $Tries seconds"
