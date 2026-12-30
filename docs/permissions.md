# Permissions

Audience: operators.

Part of the [Performance Monitor documentation](../README.md#documentation).

### Lite / Darling (On-Premises)

Nothing is installed on the target server. Below is the full least-privilege grant set, verified live against SQL Server 2025 with a scratch login ([#1823](https://github.com/erikdarlingdata/PerformanceMonitor/issues/1823)). **This block is the authoritative copy** — Lite and Darling need the identical grants, so the Darling operator guide points here rather than keeping a second list that can drift out of step:

```sql
USE [master];

/* Create the login first. Skip this statement if the login already exists. For Windows
   authentication use CREATE LOGIN [DOMAIN\account] FROM WINDOWS; instead. In Darling with integrated
   authentication, the account is the one the service runs as (see the Darling operator guide). */
CREATE LOGIN [YourLogin] WITH PASSWORD = N'<strong password>';

/* Server-scoped DMVs - the required core. Also implies VIEW DATABASE STATE in every database. */
GRANT VIEW SERVER STATE TO [YourLogin];

/* Enter every current and future database, with no per-database users to maintain. The
   per-database collectors (database scoped config, index/object stats, database size,
   Query Store) skip databases the login cannot enter. */
GRANT CONNECT ANY DATABASE TO [YourLogin];

/* Catalog visibility. Catalog views enforce permissions by HIDING ROWS, not by erroring:
   without this, sys.tables / sys.indexes (the index and object collectors), sys.identity_columns
   (the identity column capacity collector) and the AG catalog views return zero rows that look exactly like "no data" (see the AG note below). */
GRANT VIEW ANY DEFINITION TO [YourLogin];

/* The deadlock, blocked-process and attention Extended Events sessions, the opt-in long-query trace session and the schema-changes session of the opt-in schema tracking.
   A login without this shows PERMISSIONS for the collector instead of an error. */
GRANT ALTER ANY EVENT SESSION TO [YourLogin];

/* Optional: the default-trace collector reads sys.traces, which requires ALTER TRACE -
   VIEW SERVER STATE does not cover it. Note ALTER TRACE is not read-only (it also permits
   creating and altering traces, and implies SHOWPLAN in every database); withhold it and
   the collector records a PERMISSIONS skip instead. */
GRANT ALTER TRACE TO [YourLogin];

/* Optional: lets the login change any server option. Needed only if you want the app to set
   'blocked process threshold (s)' to 5 itself when it is still 0, because the block below sets it.
   sp_configure + RECONFIGURE require ALTER SETTINGS; without it the app logs the statement to run
   and skips the bootstrap. Blocking stays visible either way through the DMV blocking snapshot. */
-- GRANT ALTER SETTINGS TO [YourLogin];

/* Sets 'blocked process threshold (s)' to 5 when it is 0, so the blocked-process Extended Events
   session raises reports. A threshold you have already set is left alone. Run it as an administrator;
   RDS has no sp_configure for it (use the DB parameter group).
   sp_configure is per instance, so run this block on every availability group replica and failover partner.
   RECONFIGURE also applies any other pending sp_configure change. */
DECLARE
    @threshold integer,
    @show_advanced integer;

SELECT
    @threshold = CONVERT(integer, c.value_in_use)
FROM sys.configurations AS c
WHERE c.name = N'blocked process threshold (s)';

SELECT
    @show_advanced = CONVERT(integer, c.value_in_use)
FROM sys.configurations AS c
WHERE c.name = N'show advanced options';

IF @threshold = 0
BEGIN
    IF @show_advanced = 0
    BEGIN
        EXECUTE sys.sp_configure
            N'show advanced options',
            1;

        RECONFIGURE;
    END;

    EXECUTE sys.sp_configure
        N'blocked process threshold (s)',
        5;

    RECONFIGURE;

    IF @show_advanced = 0
    BEGIN
        EXECUTE sys.sp_configure
            N'show advanced options',
            0;

        RECONFIGURE;
    END;
END;

/* Optional: SQL Agent job monitoring + failed-job alerts. Direct table grants, deliberately
   NOT SQLAgentReaderRole: that role gates the sp_help_job* procedures, which this product
   never calls, and grants NO SELECT on the tables the collectors actually read - with only
   the role, every Agent collector fails with error 229. */
USE [msdb];
CREATE USER [YourLogin] FOR LOGIN [YourLogin];
GRANT SELECT ON dbo.sysjobs         TO [YourLogin];
GRANT SELECT ON dbo.sysjobsteps     TO [YourLogin];  -- names the Agent job and step on a Long-Running Query alert
GRANT SELECT ON dbo.sysjobactivity  TO [YourLogin];
GRANT SELECT ON dbo.sysjobhistory   TO [YourLogin];
GRANT SELECT ON dbo.sysjobschedules TO [YourLogin];
GRANT SELECT ON dbo.syscategories   TO [YourLogin];
GRANT SELECT ON dbo.sysalerts       TO [YourLogin];  -- Agent alert definitions and counters (SQL Server only)
GRANT SELECT ON dbo.sysnotifications TO [YourLogin]; -- the operators each Agent alert notifies
GRANT SELECT ON dbo.syssessions     TO [YourLogin];
GRANT EXECUTE ON dbo.agent_datetime TO [YourLogin];
GRANT SELECT ON dbo.backupset      TO [YourLogin];  -- Darling: the last full and log backup per database

/* Optional: the query snapshots collector reads cdc_jobs to leave CDC capture jobs out of the Long-Running
   Query alert. msdb grants public no SELECT on it (it does on backupset), so without this the read fails with
   error 229 on every cycle on a server with CDC configured, and the collector matches capture jobs by name
   instead. msdb creates the table the first time CDC is configured, and a GRANT on a missing object raises
   error 15151, so the guard skips it on a server that has never used CDC. Run this block again after CDC is
   first enabled. */
IF OBJECT_ID(N'dbo.cdc_jobs') IS NOT NULL
BEGIN
    GRANT SELECT ON dbo.cdc_jobs TO [YourLogin];
END;
```

Two operational notes. The msdb grants live inside a system database that SQL Server setup can rewrite — re-check them after a CU or version upgrade. And if a security review rejects `CONNECT ANY DATABASE`, the documented fallback is a real user per database (the same shape as the [FinOps loop below](#finops-index-analysis-per-database-grants), minus the `sql_expression_dependencies` grant) — at the cost of not covering databases created later.

**Availability Groups need a second grant.** The `ag_replica_states` / `ag_database_replica_states` collectors read the AG *catalog views* (`sys.availability_groups`, `sys.availability_replicas`) alongside the `sys.dm_hadr_*` DMVs. The DMVs are covered by `VIEW SERVER STATE`, but [the catalog views require `VIEW ANY DEFINITION`](https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/monitor-availability-groups-transact-sql) — and catalog views enforce that by *hiding rows*, not by raising an error. So on a real AG cluster a login with only `VIEW SERVER STATE` gets zero rows, which looks exactly like a server with no availability groups. If your AG dashboards are empty, this grant is why.

Darling can print this script for you. `PerformanceMonitor.Darling.Service.exe --grant-script <server-name>` prints the login and the grants below for a server that Darling monitors. `--grant-script --host <host>` does the same for a host that you did not add yet. On Docker Compose, run it from the compose folder as `docker compose exec darling dotnet PerformanceMonitor.Darling.Service.dll --grant-script <server-name>`, with the same options after it. In the Viewer, the Add Server dialog has a **Copy grant script** button that copies the same text. An Amazon RDS host gets the RDS form, see [AWS RDS for SQL Server](#aws-rds-for-sql-server).

On the machine that runs the service, the Copy grant script button and `--grant-script` read the account the service runs as. On any other machine they cannot read that. The script then names a placeholder account (`DOMAIN\your-service-account`) and says so. Run `--grant-script` on the service's machine for the real account, or pass `--service-account <account>` to name it yourself.

The principal is the SQL login that the server entry uses. With Windows authentication, it is the account that the service runs as:

- For a SQL Server on the same machine, it is `NT SERVICE\PerformanceMonitor Darling`.
- For a remote SQL Server, it is the machine account (`DOMAIN\MACHINE$`).

`--finops` adds the FinOps per-database grants. `--column-stats-databases <db>`, once per database, adds the optional per-database `SELECT` for the column_stats collector, in the databases you list (see [Column selectivity](#column-selectivity-per-database-select-optional)). `--azure` prints the Azure SQL Database form, and a `name.database.windows.net` host does too. An Azure SQL Managed Instance host has a zone label before `database.windows.net`, so it gets the on-premises form. The script has no password, only a placeholder. You can run it a second time with no harm.

The connection test also names each of the four required grants that the login does not have: `VIEW SERVER STATE`, `CONNECT ANY DATABASE`, `VIEW ANY DEFINITION` and `ALTER ANY EVENT SESSION`. On Amazon RDS it checks the other three, because RDS refuses `CONNECT ANY DATABASE`. Beside a successful test, it shows a warning with the statement that adds each missing grant. With Windows authentication, only the service's own test does this check: the Viewer, the MCP tools and `test_connect`. `--test-connection` runs as the console user, so it skips the check.

Darling uses the same target-server grants. Its bundled PostgreSQL store and service account are covered in the [Darling operator guide](../Darling/README.md). Darling can also monitor PostgreSQL servers, which need different grants (see [PostgreSQL targets](#postgresql-targets-darling)), and it has two optional extra logins (see [Optional Darling logins](#optional-darling-logins)). The deprecated Full edition's install/least-privilege grants are in the Dashboard README inside the [frozen source zip](../deprecated/README.md).

### FinOps Index Analysis (per-database grants)

Applies to **all editions**. The FinOps Index Analysis tab runs `sp_IndexCleanup` against each user database you ask it to inspect, executing as your app login. The server-level grants above (`VIEW SERVER STATE` and friends) are *not* sufficient on their own — the login also needs a user mapping in every user database it will analyze, plus `VIEW DATABASE STATE`, `VIEW DEFINITION`, and `SELECT` on `sys.sql_expression_dependencies` in each.

The same `SELECT` on `sys.sql_expression_dependencies` also feeds Darling's optional view usage evidence. The daily `object_dependencies` collector reads that catalog view, so `get_object_usage` can tell when a view is used only through another view or an inline function. Without the grant, the collector checks first and stores no rows for that database instead of failing. Views no statement named are then reported as `Not tracked`, never as unused.

The third grant is the easy one to miss: by default only members of `db_owner` have `SELECT` on `sys.sql_expression_dependencies`, and `VIEW DEFINITION` does not include it. `sp_IndexCleanup` queries that catalog view (via three-part name to the target database) when checking for computed columns and check constraints that reference UDFs, so the failure only surfaces on databases that actually have those — which is why a smoke-test database may pass and a real workload database fails with `Msg 229`.

For each target user database:

```sql
USE [YourTargetDatabase];
CREATE USER [YourLogin] FOR LOGIN [YourLogin];
GRANT VIEW DATABASE STATE                       TO [YourLogin];
GRANT VIEW DEFINITION                           TO [YourLogin];
GRANT SELECT ON sys.sql_expression_dependencies TO [YourLogin];
```

Or apply it to every online, writable user database with a cursor over `sys.databases`. It skips single-user databases and databases your login cannot open. If a database still fails, the script prints a `Skipped` message for it and goes on to the next. Set `@login` to your login's name at the top, and double any `'` in the name inside `N'...'`. Each database receives the name as a parameter, so a bracket or a question mark in the name needs no other escaping:

```sql
DECLARE
    @login sysname = N'YourLogin',
    @database_name sysname,
    @procedure nvarchar(600),
    @sql nvarchar(max) = N'
DECLARE
    @statement nvarchar(max) = N'''';

IF NOT EXISTS
(
    SELECT
        1/0
    FROM sys.database_principals AS dp
    WHERE dp.name = @login
)
BEGIN
    SET @statement += N''CREATE USER '' + QUOTENAME(@login) + N'' FOR LOGIN '' + QUOTENAME(@login) + N'';'';
END;

SET @statement += N''GRANT VIEW DATABASE STATE TO '' + QUOTENAME(@login) + N'';'';
SET @statement += N''GRANT VIEW DEFINITION TO '' + QUOTENAME(@login) + N'';'';
SET @statement += N''GRANT SELECT ON sys.sql_expression_dependencies TO '' + QUOTENAME(@login) + N'';'';

EXECUTE sys.sp_executesql
    @statement;';

DECLARE
    database_cursor CURSOR LOCAL FAST_FORWARD FOR
    SELECT
        d.name
    FROM sys.databases AS d
    WHERE d.database_id > 4
    AND   d.state = 0
    AND   DATABASEPROPERTYEX(d.name, N'Updateability') = N'READ_WRITE'
    AND   d.user_access <> 1
    AND   HAS_DBACCESS(d.name) = 1
    ORDER BY
        d.database_id;

OPEN database_cursor;

FETCH NEXT
FROM database_cursor
INTO @database_name;

WHILE @@FETCH_STATUS = 0
BEGIN
    PRINT N'Granting in ' + QUOTENAME(@database_name);
    SET @procedure = QUOTENAME(@database_name) + N'.sys.sp_executesql';
    BEGIN TRY
        EXECUTE @procedure
            @sql,
            N'@login sysname',
            @login = @login;
    END TRY
    BEGIN CATCH
        PRINT N'Skipped ' + QUOTENAME(@database_name) + N': ' + ERROR_MESSAGE();
    END CATCH;

    FETCH NEXT
    FROM database_cursor
    INTO @database_name;
END;

CLOSE database_cursor;
DEALLOCATE database_cursor;
```

**Symptoms if missing.** Two distinct failure modes depending on which grant is absent:

- *No user mapping in the target database* — `sp_IndexCleanup` can hang at 100% CPU with no waits and never return, instead of failing fast with `Msg 916`. It's a SQL Server engine bug where a permission check at execute time is misclassified as "this plan needs to be recompiled," producing an infinite recompile loop. Reproduces on SQL Server 2016 SP3 through 2025 CU4.
- *User is mapped with `VIEW DATABASE STATE` + `VIEW DEFINITION` but no `SELECT` on `sys.sql_expression_dependencies`* — fails fast with `Msg 229, Level 14, State 5: The SELECT permission was denied on the object 'sql_expression_dependencies'` the moment a database with a UDF-bound computed column or check constraint is reached.

Adding all three grants eliminates both. See issue [#915](https://github.com/erikdarlingdata/PerformanceMonitor/issues/915) for the full diagnosis.

### Column selectivity (per-database SELECT, optional)

Darling only. Applies to SQL Server and Azure SQL Database targets. Optional, for the column_stats collector (column selectivity). This grant lets the monitoring login read every row of the databases listed here. Darling copies into its store only statistic and column names, densities, row and sample counts and update times; it never copies column values, and it never reads histograms or filter expressions.

The collector is off by default, and so is this grant: nothing in the base script or the FinOps block gives it. It needs `SELECT` because `DBCC SHOW_STATISTICS` requires it on the table's columns, and SQL Server has no narrower grant that also covers tables created later. Give it only in the databases where you turn the collector on. The grant is never made in every database by default: an empty database list for the collector means "every database" for collection, but the script leaves the block out when you list no database, and the connection test checks nothing for it.

For each database you list (the user is created only when the login has none there; a bare `GRANT SELECT` fails with error 15151 then):

```sql
USE [YourTargetDatabase];
IF DATABASE_PRINCIPAL_ID(N'YourLogin') IS NULL
    CREATE USER [YourLogin] FOR LOGIN [YourLogin];
GRANT SELECT TO [YourLogin];
```

On Azure SQL Database there are no server logins and the monitoring user is a contained user of each database, so the grant is `GRANT SELECT TO [YourUser];` run in each listed database. `--grant-script --azure --column-stats-databases <db>` adds that statement to the Azure script, which you run in each of them.

Or let Darling print the block. `--column-stats-databases <db>`, given once for each database, adds one guarded block for each listed database to the script from `--grant-script`. It creates the login's user in the database when it is missing and grants `SELECT` there, and it skips a database that does not exist with a message. Each value is one database name taken whole, so a name that holds a comma or a space works when you quote it; a comma does not separate names. With no list the script has no such block:

```
PerformanceMonitor.Darling.Service.exe --grant-script <server-name> --column-stats-databases SalesDb --column-stats-databases Hr
```

The service's connection test (`test_connect`) checks the grant only when `column_stats` is enabled for that server with an explicit database list, and only on SQL Server targets. It then names each listed database where the login has no `SELECT`, with the statements that add it. The CLI's `--test-connection` does not check it, because it reads no collector settings, and neither does the Viewer's Add Server dialog, which has none yet.

### Report server execution log (optional)

Darling only. Applies to SQL Server targets that host a Reporting Services or Power BI Report Server catalog database. Optional, for the `ssrs_execution_log` collector, which is off by default. The collector reads the view `dbo.ExecutionLog3` in each catalog database. With no database list for the collector it looks at the online databases whose name starts with `ReportServer` (not the `...TempDB` ones); with a list it looks only at the listed ones. Without a list it reads every such database that has the view, so on an instance that holds a `ReportServer` database that is not yours, list the databases to read.

The view reads the catalog's own tables through ownership chaining, so `SELECT` on the view is enough. In each catalog database:

```sql
USE [YourReportServerDatabase];
IF DATABASE_PRINCIPAL_ID(N'YourLogin') IS NULL
    CREATE USER [YourLogin] FOR LOGIN [YourLogin];
GRANT SELECT ON dbo.ExecutionLog3 TO [YourLogin];
```

Without a user in the catalog database, the collection run notes that the login has no user there. With a user but without the grant, the run records a permissions failure (error 229). A database without the view is skipped.

The view holds the report path, the user name and, for a failed execution, the report's parameters. Darling stores `parameters` and `additional_info` only for executions whose status is not `rsSuccess`, and judges each `name=value` pair of the parameters with the same filter that withholds sensitive statement text: a pair it names keeps its name and its value becomes `(withheld)`. A parameter whose name contains `pass`, `pwd`, `secret`, `token`, `credential`, `connectionstring`, `connstr`, `apikey`, `accesskey`, `privatekey`, `signingkey` or `encryptionkey`, or whose whole name is `key` (case and the separators `_`, `-`, `.` and space ignored, so `ProductKey` and `KeyDate` stay visible), has its value withheld whatever the value is, because that filter reads SQL text and does not recognise a bare secret. The same filter judges `additional_info` (the execution's `AdditionalInfo` XML, which can carry a data source's connection details) whole: a document it names is stored as `(withheld)`.

### Agent alert for error 825 (optional)

Darling only. Applies to SQL Server with SQL Server Agent. Optional, for the [Agent Alert Fired](alerts.md) alert, which is off by default.

Error 825 means that a read succeeded only after a retry, an early sign of a storage problem. SQL Server does not write it to system_health or to the default trace, so the Severe Error alert cannot see it. Its severity is 10, so an Agent alert for severities 19 to 25 does not catch it either. An Agent alert for the error number counts it, and Darling reads the count.

Turn on Agent Alert Fired first. The script creates the alert without an operator, and without Agent Alert Fired that is a gap of its own (an alert that tells no operator).

An administrator runs the script once on the monitored server, as a member of `sysadmin`. Darling never runs it, and the monitoring login needs no new permission. A second run changes nothing.

```sql
/* Any alert for error 825 is enough, whatever its name. */
IF EXISTS
(
    SELECT
        1/0
    FROM msdb.dbo.sysalerts AS a
    WHERE a.message_id = 825
)
BEGIN
    PRINT N'An alert for error 825 already exists. Nothing was changed. Check that it is enabled and not limited to one database.';
END
ELSE IF EXISTS
(
    SELECT
        1/0
    FROM msdb.dbo.sysalerts AS a
    WHERE a.name = N'Error 825 - Read retry'
)
BEGIN
    PRINT N'Another alert already has the name Error 825 - Read retry. Nothing was changed. Use another name in this script.';
END
ELSE
BEGIN
    EXECUTE msdb.dbo.sp_add_alert
        @name = N'Error 825 - Read retry',
        @message_id = 825,
        @severity = 0,
        @enabled = 1,
        @delay_between_responses = 0,
        @include_event_description_in = 0;
END;
```

To remove it:

```sql
IF EXISTS
(
    SELECT
        1/0
    FROM msdb.dbo.sysalerts AS a
    WHERE a.name = N'Error 825 - Read retry'
    AND   a.message_id = 825
)
BEGIN
    EXECUTE msdb.dbo.sp_delete_alert
        @name = N'Error 825 - Read retry';
END;
```

### Error log read (CHECKDB)

The CHECKDB part of the protection collector reads the SQL Server error log with `sp_readerrorlog` and `sp_enumerrorlogs`. Both run under `VIEW SERVER STATE`, which the grants above already include, so there is no new grant. A login without `VIEW SERVER STATE` cannot run the protection collector's main query at all. On SQL Server 2022, a login that has only `VIEW SERVER PERFORMANCE STATE` reads the backups but gets the error log read refused (error 27219). The database protection row then shows a `precondition` that names `VIEW SERVER STATE`. See [CHECKDB Overdue and Availability Groups](darling/alerts-and-notifications.md#checkdb-overdue-and-availability-groups).

### Azure SQL Database (Lite / Darling)

To monitor one database, create a **contained database user** directly on it. A server login that has a user in the database also works. The statements for a contained user:

```sql
-- Connect to your target database (not master)
CREATE USER [YourLogin] WITH PASSWORD = 'YourStrongPassword';
GRANT VIEW DATABASE STATE TO [YourLogin];
GRANT VIEW DEFINITION     TO [YourLogin];
GRANT ALTER ANY DATABASE EVENT SESSION TO [YourLogin];
```

The third grant, `ALTER ANY DATABASE EVENT SESSION`, lets the monitor create its Extended Events sessions in the database. Without it, the Extended Events collectors have no session to read.

Azure restricts one view on the Basic, S0 and S1 service objectives and in elastic pools. There only an administrator or a member of the `##MS_ServerStateReader##` server role can read [`sys.dm_os_waiting_tasks`](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-objects/sys-dm-os-waiting-tasks-transact-sql). On these databases the `waiting_tasks` and `dmv_blocking_snapshot` collectors need a server login in that role. The steps below create one.

The contained user cannot read the tempdb space DMVs, and no grant changes that. The `tempdb_stats` collector is refused on every run, and Collection Health shows `NO_PERMISSIONS` for it. A contained user also cannot be put in the server role that can read them, `##MS_ServerStateReader##`. To collect tempdb data, use a server login instead:

1. In `master`, create the login and add it to the `##MS_ServerStateReader##` server role.
2. In `master`, run `CREATE USER [YourLogin] FOR LOGIN [YourLogin];`. Without that user, the login cannot open `master`.
3. Map the login into the database that you monitor.

For [Managed Identity or Service Principal](authentication.md#authentication) authentication, create the contained user from the identity's display name instead of a password — an Azure AD admin must already be configured on the logical server:

```sql
-- Connect to your target database (not master)
CREATE USER [your-managed-identity-or-app-registration-name] FROM EXTERNAL PROVIDER;
GRANT VIEW DATABASE STATE TO [your-managed-identity-or-app-registration-name];
GRANT VIEW DEFINITION     TO [your-managed-identity-or-app-registration-name];
GRANT ALTER ANY DATABASE EVENT SESSION TO [your-managed-identity-or-app-registration-name];
```

For a large fleet, grant an Entra **group** instead of provisioning each identity individually where your architecture allows it. SQL Agent and msdb are not available on Azure SQL Database — those collectors are skipped automatically.

> `VIEW DEFINITION` is the database-scoped form of the catalog-visibility grant explained above: without it, `sys.tables` / `sys.indexes` return zero rows to the index and object collectors — silently, not as an error. `VIEW DATABASE STATE` is what lets the `sys.dm_os_*` DMVs return server hardware inventory (CPU count, physical memory, socket and core topology) and memory metrics on each monitored database. If the contained user lacks it, edition, version, and storage still resolve from permission-free scalars, so the FinOps **Server Inventory** grid keeps the server's row and shows a non-alarming "Hardware Note" that hardware inventory is unavailable, instead of dropping the entire row (#1535).

### Azure SQL Managed Instance

Works like on-premises. Use server-level logins and run the on-premises grant block above unchanged. It has the four required server grants and the optional msdb reads. SQL Agent is available. One exception: the `agent_alerts` collector does not run on Managed Instance, and it is the only reader of `sysalerts` and `sysnotifications`, so those two grants are never used there. You can leave those two lines out, and granting them does no harm.

### AWS RDS for SQL Server

RDS has no sysadmin. The master user is the most powerful login you have, and RDS refuses it some grants, so the on-premises block above cannot be run as written. Measured on an RDS for SQL Server 2022 instance, run one statement at a time as the master user:

| Statement | On RDS |
|---|---|
| `CREATE LOGIN`, `GRANT VIEW SERVER STATE`, `VIEW ANY DEFINITION`, `ALTER ANY EVENT SESSION`, `ALTER TRACE` | Works |
| `GRANT CONNECT ANY DATABASE` | Refused: "Grantor does not have GRANT permission." |
| `GRANT ALTER SETTINGS` | Refused: "Grantor does not have GRANT permission." |
| msdb `CREATE USER`, and `SELECT` on `sysjobs`, `sysjobactivity`, `sysjobhistory` | Works |
| msdb `SELECT` on `sysjobsteps`, `sysjobschedules`, `syscategories`, `sysalerts`, `sysnotifications`, `syssessions`, `backupset`, and `EXECUTE` on `agent_datetime` | Refused: the object cannot be found or you do not have permission |
| Reading `msdb.dbo.backupset` | Works without the grant: a login with a user in msdb reads it, so backup history works |

Without `CONNECT ANY DATABASE` the login enters no user database by itself, so every per-database collector (Query Store, index and object stats, database size, database scoped configuration) lists no database and stores nothing for it. The fix is a user for the login in each user database. The RDS form of the script does that:

- It leaves out `CONNECT ANY DATABASE` and `ALTER SETTINGS`, each with a comment. Without `ALTER SETTINGS` the service does not set `blocked process threshold (s)`. Set it in the RDS parameter group instead.
- It runs `CREATE USER ... FOR LOGIN ...` in every current online read-write user database, skipping system databases and `rdsadmin`. It uses the same per-database cursor as the FinOps block, and it is safe to run twice.
- **A database created later has no user for the login.** Run the script again after you create a database, or run the same `CREATE USER [YourLogin] FOR LOGIN [YourLogin];` in it.
- In msdb it keeps only the user and the three job reads RDS accepts. Without the other eight, a Long-Running Query alert cannot name the Agent job and step, Running Jobs and Agent Status do not collect on RDS, and Agent alerts and their operators are not collected on RDS. Job History reads `sysjobs` and `sysjobhistory` and still collects. RDS refuses the backup history grant too, and on the instance we tested the login could read backup history without it, so the backups and CHECKDB view still fills on RDS. The `cdc_jobs` grant is left out as well, since RDS lets the master user grant only those three job tables: on an RDS instance with CDC configured, the query snapshots collector matches CDC capture jobs by name instead.
- With FinOps ticked, the same block also adds the FinOps per-database grants.

Run the script as the RDS master user. The Add Server dialog picks the RDS form for a `*.rds.amazonaws.com` host. The command line does the same, or you can ask for it with `--rds` when a custom DNS name stands in front of the instance:

```
PerformanceMonitor.Darling.Service.exe --grant-script --host mydb.abc123.us-east-1.rds.amazonaws.com --auth sql --username pm_monitor
PerformanceMonitor.Darling.Service.exe --grant-script --host sql.example.com --rds --auth sql --username pm_monitor
```

`sp_configure` is not available on RDS. Use RDS parameter groups instead, see [Platform Notes](platform-notes.md#platform-notes).

The connection test on an RDS target does not report `CONNECT ANY DATABASE` as missing. It does count the online user databases the login cannot enter and names the `CREATE USER` statement that fixes them, so after you create a database, re-run the connection test (or the script) rather than waiting for an empty Query Store read.

### Google Cloud SQL for SQL Server

Google gives you the `sqlserver` login. It can grant some server permissions, but only with `AS CustomerDbRootRole` at the end of the statement. These are the results on a Cloud SQL instance with SQL Server 2022 Standard, run as `sqlserver`:

| Statement | On Cloud SQL |
|---|---|
| `CREATE LOGIN`, and `CREATE USER` in a user database | Works |
| `GRANT VIEW SERVER STATE`, `VIEW ANY DEFINITION`, `ALTER ANY EVENT SESSION`, `ALTER TRACE` | Works with `AS CustomerDbRootRole`. Without it: "Grantor does not have GRANT permission." |
| `GRANT CONNECT ANY DATABASE`, `GRANT ALTER SETTINGS` | Refused |
| `CREATE USER` in msdb | Refused |

The Cloud SQL form of the script has the four grants that work. It also creates a user for the login in each current user database, and it skips `gcloud_cloudsqladmin`. Run the script again after you create a database, because the login has no user in the new one.

Run the script as the `sqlserver` login. `--grant-script` prints this form for a `*.sql.goog` host, and for a registered server that the service already found to be Cloud SQL. If you add the server by IP address, use `--cloudsql`:

```
PerformanceMonitor.Darling.Service.exe --grant-script --host 203.0.113.10 --cloudsql --auth sql --username pm_monitor
```

In the Add Server dialog, select **Cloud SQL** next to **Copy grant script**. The dialog selects it for you when the host ends in `.sql.goog` or when the connection test finds Cloud SQL.

These do not work on Cloud SQL:

- **Blocked process reports.** They need `blocked process threshold (s)`, which is 0 there, and Google has no database flag for it. The `dmv_blocking_snapshot` collector still collects blocking.
- **SQL Agent status, running jobs, job history and Agent alerts.** Cloud SQL refuses the msdb user and grants that they need.

### PostgreSQL targets (Darling)

Only Darling monitors PostgreSQL servers. Lite does not. The SQL Server grants above do not apply to a PostgreSQL target. A PostgreSQL target needs these:

- `pg_monitor` on the monitoring role.
- `pg_read_all_data` on PostgreSQL 14 and later.
- `EXECUTE` on `pg_read_file(text, bigint, bigint)` and on `pg_read_binary_file(text, bigint, bigint)`, on self-hosted targets only. Three collectors read the server log with them. With the binary form granted, they switch to it on their own, and one byte in the log tail that is not valid UTF-8 no longer fails the whole read. `pg_read_server_files` is not needed, because `EXECUTE` reads any file under the data directory or under an absolute `log_directory`. The one exception is a relative `log_directory` that leads out of the data directory, such as `../pglog`. PostgreSQL refuses a read there with `path must be in or below the data directory` (`the current directory` on PostgreSQL 13) to any login without the role, so give such a server an absolute `log_directory`.
- The `pg_stat_statements` extension, for the `pg_statement_stats` collector.
- `EXECUTE` on `pg_catalog.pg_hba_file_rules()` in one monitored database, optional. The security checks of `pg_hba.conf` need it. Without it, those checks are reported as not visible.
- For PgBouncer, a console login that is listed in `stats_users` in the PgBouncer configuration. See `pgBouncerUsername` in the [configuration reference](darling/configuration.md).

The exact statements are in the Darling operator guide, in [Permissions on a PostgreSQL target](darling/postgresql-targets.md#permissions-on-a-postgresql-target).

Some managed services need a cloud permission as well, for the identity that Darling uses there:

- Amazon RDS and Aurora: the IAM actions in the [first-target runbook](postgres-first-target-runbook.md#iam-for-the-collectors-that-call-aws-server-log-cpu-and-host-memory). Instance events need `rds:DescribeEvents`, and CloudWatch signals need `cloudwatch:GetMetricData`. A SQL Server on RDS needs only `rds:DescribeDBInstances`, `rds:DescribeEvents`, `rds:DescribePendingMaintenanceActions` and `cloudwatch:GetMetricData`, and it is optional there.
- Azure Database for PostgreSQL flexible server: the **Monitoring Reader** role, for CPU and memory from Azure Monitor and for the server log files. See [azureMonitor](darling/configuration.md#azuremonitor-object-optional).
- Google Cloud SQL (PostgreSQL and SQL Server) and AlloyDB: `roles/monitoring.viewer` on the project, and `roles/cloudsql.viewer` or `roles/alloydb.viewer` for the events, instances and maintenance. The AlloyDB API needs the access scope `https://www.googleapis.com/auth/cloud-platform`. The PostgreSQL server log needs `roles/logging.viewer`, with the access scope `https://www.googleapis.com/auth/logging.read`. See [googleCloud](darling/configuration.md#googlecloud-object-optional).
- Azure SQL Database and Azure SQL Managed Instance: the **Monitoring Reader** role on the logical server, the managed instance or its resource group. Darling uses it for metrics, events and state from Azure. See [azureMonitor](darling/configuration.md#azuremonitor-object-optional).
- Azure HorizonDB: the **Monitoring Reader** role on the resource group, because the restart events are read from the group. See [Azure HorizonDB](darling/postgresql-targets.md#azure-horizondb).

### Optional Darling logins

Darling can use two more logins, each with its own grants. Neither is part of the grant block above. The monitoring login stays read-only.

- The remediation login runs the changes that an operator or an agent starts. These are: force or unforce a Query Store plan, evict a cached plan, and kill a session. Its grants are in the Darling operator guide, in [Configuration Reference](darling/configuration.md#servers-array), under "Least privilege for the remediation credential".
- The "Test an index" login is for PostgreSQL targets only. The check never runs under the monitoring login. The setup is in [Testing an index on PostgreSQL](darling/configuration.md#testing-an-index-on-postgresql).
