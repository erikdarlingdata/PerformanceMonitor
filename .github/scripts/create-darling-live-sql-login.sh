#!/usr/bin/env bash
# Makes the login the nightly live SQL leg's product connections use (#10276), with the product's own grant script: the one
# `PerformanceMonitor.Darling.Service --grant-script` prints, with the FinOps per-database grants and the column_stats grant in the seed
# database, run against the container as sa. sa is for scaffolding only (databases, Extended Events sessions, the blocker workload), so a
# collector that needs a permission the script does not give fails the leg here, as it would on an install.
#
#   create-darling-live-sql-login.sh <login>
#
# Environment: LIVE_SQL_ADMIN_PASSWORD (sa), LIVE_SQL_MONITOR_PASSWORD (the new login, replaces the script's password placeholder),
# LIVE_SQL_CONTAINER (default darling-live-sql), DOTNET (default dotnet). Run from the repository root, after Darling.Tests was built in
# Release, which builds the Service project the script comes from.
set -euo pipefail

login="${1:?login name}"
: "${LIVE_SQL_ADMIN_PASSWORD:?LIVE_SQL_ADMIN_PASSWORD}"
: "${LIVE_SQL_MONITOR_PASSWORD:?LIVE_SQL_MONITOR_PASSWORD}"
# The password is spliced into the grant script's T-SQL as text, inside N'...', and bash's replacement reads & as the matched text. Letters,
# digits and hyphens can neither end that literal nor be read by the replacement, so the step refuses any other character before it runs.
if [[ ! "${LIVE_SQL_MONITOR_PASSWORD}" =~ ^[A-Za-z0-9-]+$ ]]; then
  echo "::error::LIVE_SQL_MONITOR_PASSWORD holds a character other than a letter, a digit or a hyphen. It is spliced into the grant script's T-SQL, so the login step refuses it."
  exit 1
fi
container="${LIVE_SQL_CONTAINER:-darling-live-sql}"
dotnet_cmd="${DOTNET:-dotnet}"
service="Darling/PerformanceMonitor.Darling.Service/bin/Release/net10.0/PerformanceMonitor.Darling.Service.dll"
placeholder='<strong password>'

script="$("${dotnet_cmd}" "${service}" --grant-script --host localhost --auth sql --username "${login}" --finops --column-stats-databases darling_live_sql_seed)"
if [[ "${script}" != *"${placeholder}"* ]]; then
  echo "::error::The grant script holds no password placeholder, so the login would not get the leg's password."
  exit 1
fi
script="${script//${placeholder}/${LIVE_SQL_MONITOR_PASSWORD}}"

sqlcmd=(docker exec -i -e SQLCMDPASSWORD "${container}" /opt/mssql-tools18/bin/sqlcmd -C -No -S localhost)
printf '%s\n' "${script}" | SQLCMDPASSWORD="${LIVE_SQL_ADMIN_PASSWORD}" "${sqlcmd[@]}" -U sa -b

# The login connects, and it is not a sysadmin: a sysadmin would hold every permission whatever the script gave, and every collector would
# pass. The step fails unless the login reads back as itself with IS_SRVROLEMEMBER('sysadmin') = 0 (NULL, an unknown role, fails too).
check="$(SQLCMDPASSWORD="${LIVE_SQL_MONITOR_PASSWORD}" "${sqlcmd[@]}" -U "${login}" -b -h -1 -W \
  -Q "SET NOCOUNT ON; SELECT 'monitoring login: ' + SUSER_SNAME() + ', sysadmin: ' + ISNULL(CAST(IS_SRVROLEMEMBER('sysadmin') AS varchar(2)), 'unknown');")"
check="$(printf '%s\n' "${check}" | tr -d '\r' | tail -n 1)"
echo "${check}"
if [ "${check}" != "monitoring login: ${login}, sysadmin: 0" ]; then
  echo "::error::The monitoring login made by the grant script is not a plain login (\"${check}\"), so the leg would not test the script's permissions."
  exit 1
fi
