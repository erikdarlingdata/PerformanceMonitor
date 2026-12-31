# Darling and your monitored servers

Audience: operators.

This page says what the Darling service does on each SQL Server it monitors, which Extended Events sessions it creates, and which permissions it needs. It moved here from the Darling operator guide. The grant block itself is in [Permissions](../permissions.md#lite--darling-on-premises).

## What the Service Does on Monitored Servers

On each successful connect, the service:

1. **Probes the server** — one query against `sys.dm_os_sys_info` / `SERVERPROPERTY()` for version, engine edition (box / Managed Instance / Azure SQL DB), AWS RDS detection, and msdb access. It is the same detection query Lite runs, so both editions classify a server identically.
2. **Ensures three Extended Events sessions**, two shared and one of this install's own (created if missing, started if stopped; the deadlock and blocked-process ring buffers hold at most 1,000 events by default ([`xeRingBufferMaxEvents`](configuration.md#xeringbuffermaxevents-integer-optional)) or 4 MB, whichever fills first; no files written on the server):
   - `PerformanceMonitor_Deadlock` — `xml_deadlock_report`, server-scoped on on-prem/Managed Instance/RDS; `database_xml_deadlock_report`, database-scoped on Azure SQL Database.
   - `PerformanceMonitor_BlockedProcess` — `blocked_process_report`, server-scoped (database-scoped on Azure SQL Database).
   - `PerformanceMonitor_Darling_<id>_Attention` — `attention`, the event a client sends when a query times out or is cancelled (#5640). Server-scoped, or database-scoped on Azure SQL Database. It has an `event_counter` target (the exact count) and a 1 MB ring buffer (the detail of recent events: application, host, database, session and statement text). It belongs to this install alone, so another install at another build never replaces it.
3. **Bootstraps the blocked-process threshold** — if `blocked process threshold (s)` is `0`, the service sets it to `5` via `sp_configure`. On AWS RDS `sp_configure` is unavailable; the attempt is tolerated and logged, and you set the threshold through an RDS Parameter Group instead (Azure SQL Database has a fixed 20-second threshold).
4. **Runs the on-connect config snapshots once** (`server_config`, `database_config`, `database_scoped_config`, `trace_flags`, `server_properties`), then runs all scheduled collectors on the shared default cadences.

Every failure in steps 2–3 is tolerated and logged: the deadlock/blocked-process collectors simply read zero rows until the sessions exist (and blocked-process reports only start arriving once the threshold is set). Monitoring queries connect with a 15-second connect budget and an application name of `PerformanceMonitorDarling`; connection encryption fails closed to `Mandatory` when the configured mode is unrecognized.

## The Extended Events Sessions the Service Creates

Each Darling install has an eight-character id. The service makes it at start and keeps it in `config.config_install_id`, a store table that holds one row. The id appears in the name of each session that belongs to this install alone. Two installs that monitor one server never share such a session, so one install cannot drop or stop the other's.

### The sessions

- `PerformanceMonitor_Darling_<id>_LongQueryCompletions` is this install's long-query trace. The service creates it while the opt-in `long_query_completions` collector is on. It is created with `STARTUP_STATE = OFF`, so it stays stopped after a server restart. Each check starts it again when it finds it stopped.
- `PerformanceMonitor_Darling_<id>_SchemaChanges` records committed table, view, index and trigger DDL (`object_created`, `object_altered`, `object_deleted`, and the end of `sp_rename`, `sp_refreshview` and `sp_refreshsqlmodule`), so the schema pass reads only the objects that changed. It carries the database, login, application and host of each change and no statement text. It has a 4 MB ring buffer capped at 1,000 events and `STARTUP_STATE = OFF`, so the service starts it again when it finds it stopped. The cap stays under the size at which SQL Server cuts the buffer's XML (about 2,300 of these events), so a burst past it costs one full read and the next pass reads the whole buffer again. A restart, a full buffer or an event the session dropped leaves a gap, which the pass closes by reading the whole database.
- `PerformanceMonitor_Darling_<id>_Attention` is this install's client-timeout session. It is created with `STARTUP_STATE = ON`. If its events, actions or targets differ from this version's, the service drops it and creates it again. It logs a Warning for that once for each server after an upgrade. Removing the server, or pointing its entry at another host, port or read-only intent, drops it, unless another registration of this install on the same instance keeps it, or the edited entry still reaches the same instance with the collector on. Switching the Client Timeouts collector off drops it within the hour, under the same exception.
- `PerformanceMonitor_Deadlock` and `PerformanceMonitor_BlockedProcess` keep their shared names, because Lite and other installs read them too. The service never drops them. It checks every session of the three at connect and then once an hour. It creates a missing one and starts a stopped one, so a deliberate stop lasts less than an hour.
- On Azure SQL Database, a shared session can stay unusable after a start. The service then creates `PerformanceMonitor_Darling_<id>_Deadlock` or `PerformanceMonitor_Darling_<id>_BlockedProcess` in that database, with `STARTUP_STATE = OFF`, and reads that one. When the shared session works again, the service switches back and drops its own fallback. The client-timeout session has no shared fallback: this install always makes and reads its own, in every database it monitors on Azure SQL Database too.

### The old shared session

Earlier versions shared one session, `PerformanceMonitor_LongQueryCompletions`, between all installs. An upgraded install drops it once for each registration and database. It then records that drop and never touches the session again. If an older install creates it again later, the service logs one Information line per start and leaves the session alone. To remove it, see [Drop the Extended Events sessions a removed server left behind](collector-settings.md#drop-the-extended-events-sessions-a-removed-server-left-behind---drop-xe-sessions).

Builds before this change shared one client-timeout session, `PerformanceMonitor_Attention`, between all installs. A new build never creates, reads, alters or drops it, because an older install might still read it. The new build leaves it running. When every install that watches the server runs this build or later, drop `PerformanceMonitor_Attention` with the same `drop-xe-sessions` verb.

### Removing a server

Removing a server drops this install's sessions on it. These are the long-query session, the schema-changes session and its own deadlock and blocked-process fallbacks. The service makes one attempt, within 15 seconds. A failed drop is logged and never stops the removal.

The service leaves a session that another registration of this install keeps. On premises, it also leaves the session when it cannot tell whether another registration of this install shares the instance. That happens when the instance name of this server is not known. The service logs the reason. The two shared sessions stay on the server. The [`--drop-xe-sessions`](collector-settings.md#drop-the-extended-events-sessions-a-removed-server-left-behind---drop-xe-sessions) section shows how to drop them.

### Registrations that share an instance

On premises, a registration with the trace off leaves the long-query session in place when another registration of this install has the trace on. Both registrations must point at the same instance. The service compares the last known `@@SERVERNAME` of each one.

### Read-only intent on Azure SQL Database

A session cannot be created over a read-only connection. For a registration with read-only intent, the service creates the session definition over a connection without the intent. The definition replicates to the read-only replica. The service then starts the session over the registration's own connection. A drop stops the session on the replica first, then drops it on the primary. Microsoft describes the method in [Monitor read-only replicas with Extended Events](https://learn.microsoft.com/en-us/azure/azure-sql/database/read-scale-out). On Hyperscale with several high-availability replicas, a read-only connection lands on one replica that the app cannot choose, so the stop reaches only that one. Microsoft Learn describes no way to address a single high-availability replica; it says the read-intent workload is distributed arbitrarily across them ([Connect to an HA replica](https://learn.microsoft.com/en-us/azure/azure-sql/database/service-tier-hyperscale-replicas#connect-to-an-ha-replica)).

A Managed Instance registration with read-only intent needs the trace started on the primary first. The service does not do that, so the registration gets the read-only message (error 3906). A registration without the intent can land on a read-only database, such as a geo-secondary. It gets one clear message, and the service retries the create every hour.

### Azure SQL Database limits

Microsoft Learn lists these caps under "Resource governance" on [Extended Events in Azure SQL](https://learn.microsoft.com/en-us/azure/azure-sql/database/xevent-db-diff-from-svr). A database holds at most 100 started sessions. An elastic pool holds at most 100 database-scoped sessions. Session memory is capped at 128 MB per database and 512 MB per pool. In a dense pool, a start can fail below 100 sessions.

Each install uses one long-query session per database while the trace is on. It adds up to two fallbacks while a shared session is unusable. A failed create or start on Azure SQL Database carries a sentence that names these caps.

To keep a pool under its cap, use Databases for XE Sessions in the Viewer's Manage Servers window to check the databases that should get sessions. The list only limits new sessions. Sessions that already exist in the other databases stay, so on a pool that is already full, drop them with `--drop-xe-sessions <server-name>` (see the collector settings page). That verb drops the sessions in every monitored database, and the service then creates them again in the listed ones. A database that Azure refused stays refused until those slots are free.

### Known limits

- An older Darling with the trace on loses capture once for each upgraded install, until it reconnects.
- An older Lite creates the old session again within one collection cycle.
- Two registrations of one instance in one install drop the old session twice.
- A Darling server that you point at a new host keeps its server id. The service never drops the old session on the new host.
- A lost record costs one more drop. This happens when you remove a server and add it again.
- On RDS Multi-AZ, the drop reaches the primary only. The copy on the standby stays stopped after a failover, unless an older install starts it.
- On Hyperscale with several high-availability replicas, the stop reaches only the replica that a read-only connection lands on. A copy of the session that runs on another replica is not stopped. Microsoft Learn describes no way to address one high-availability replica: [Connect to an HA replica](https://learn.microsoft.com/en-us/azure/azure-sql/database/service-tier-hyperscale-replicas#connect-to-an-ha-replica).
- On Azure SQL Database, two registrations of one database with different logins share one session name, as before.

### Clones

A physical clone keeps the install id. A VM snapshot is a physical clone, and so is a store copied with `pg_basebackup`. The clone and the original then use the same session names on every server both monitor. To give the clone its own id, stop the service, delete the row, and start the service. The service makes a new id at start.

```sql
DELETE FROM config.config_install_id;
```

A managed major upgrade of the store keeps the id. The upgrade gives the store a new cluster identifier and a higher major version, and keeps the OIDs of the store's database and of the install id table. The row records both OIDs and the major version it last saw. When the cluster identifier changed, both OIDs still match, and the major version is higher than the row's, the service keeps the id and writes the new cluster identifier and major version on the row (one Information line in the log names both cluster identifiers). A changed cluster identifier at the same or a lower major version gets a new id, so a copy of the row into a fresh install of the same version does not share the id. A copy into an install of a higher version looks like an upgrade and keeps the id: delete the row there, as for a clone.

A store moved by dump and restore, or by logical replication, is a different store. It gets a new id on its own, because a restore assigns new OIDs. The sessions of the old id stay until you drop them by hand; `--drop-xe-sessions` lists them.

## Permissions on Monitored Servers

Darling needs the **same target-server grants as Lite**, so the copy-paste block lives in one place for both: **[Permissions in docs/permissions.md](../permissions.md#lite--darling-on-premises)** — `VIEW SERVER STATE`, `CONNECT ANY DATABASE`, `VIEW ANY DEFINITION`, `ALTER ANY EVENT SESSION`, and the optional `ALTER TRACE`, `ALTER SETTINGS`, and msdb job-table grants, verified live against SQL Server 2025 with a scratch login carrying exactly them ([#1823](https://github.com/erikdarlingdata/PerformanceMonitor/issues/1823)). That block is authoritative; this section is the Darling-specific reading of it. Keeping one list instead of two is deliberate — a second copy is how the old one went stale.

**The one Darling-specific line:** for `"auth": "integrated"` the grants go to the Windows account **the service runs as**, so use `CREATE LOGIN [DOMAIN\svc-account] FROM WINDOWS;` in place of the block's `CREATE LOGIN ... WITH PASSWORD`. Everything after it is unchanged. See [Run the service as a domain account or gMSA](install.md#run-the-service-as-a-domain-account-or-gmsa) for which account that actually is — it is not the one you ran `--test-connection` as.

What each grant buys you, and what breaks without it:

| Grant | Why | If missing |
|---|---|---|
| `VIEW SERVER STATE` | All DMV collectors (wait stats, query stats, memory, CPU, file I/O, sessions, etc.) and the connect probe | Collection fails — this one is required |
| `ALTER ANY EVENT SESSION` | Create/start the two shared XE sessions (deadlock and blocked-process), this install's own `PerformanceMonitor_Darling_<id>_Attention` session while the client-timeout collector is on, and its own `PerformanceMonitor_Darling_<id>_SchemaChanges` session while schema tracking is on | Logged; deadlock, blocked-process and client-timeout collectors read zero rows (an admin can pre-create the sessions instead) |
| `CONNECT ANY DATABASE` | The per-database collectors (`database_scoped_config`, `query_store_health`, `index_object_stats`, `database_size_stats`, `query_store_stats`, `query_store_forced_plans`) enter each database via `EXECUTE [db].sys.sp_executesql` | Databases the login cannot enter are skipped; without the grant that is every user database |
| `VIEW ANY DEFINITION` | Catalog-view row visibility everywhere: `sys.tables` / `sys.indexes` / `sys.objects` for the index, object and schema-tracking collectors (a database where the login cannot see the definitions is read as incomplete and never has an object recorded as dropped), `sys.dm_db_partition_stats`, and the AG catalog views (`sys.availability_groups`, `sys.availability_replicas`) | **Silently zero rows** — catalog views hide rows rather than erroring, so missing objects look exactly like empty databases, and a real AG cluster looks identical to a server with no AGs |
| `ALTER SETTINGS` | The `sp_configure` blocked-process-threshold bootstrap | Optional, and commented out in the grant script, which sets the threshold itself. Without it the service logs the statement to run (on RDS, use the parameter group) |
| `ALTER TRACE` | The `default_trace_events` collector — `sys.traces` / `fn_trace_gettable` accept nothing less | `PERMISSIONS` skip in collection health; the default-trace tab stays empty |
| msdb job-table `SELECT`s + `agent_datetime` `EXECUTE` | `running_jobs` / `job_history` / `agent_status` collectors and the failed/long-running-job alerts — all direct table reads; `SQLAgentReaderRole` alone leaves every one failing with error 229 | Skipped gracefully — logged as a permissions skip, alerts return no jobs |
| `DBCC TRACESTATUS` permission | `trace_flags` snapshot | Degrades to zero rows with a warning |

The msdb grants live inside a system database SQL Server setup can rewrite — re-check them after a CU or version upgrade.

**Amazon RDS for SQL Server:** RDS has no sysadmin and refuses `CONNECT ANY DATABASE`, `ALTER SETTINGS` and eight of the msdb grants to its master user, so the block above cannot be run there. `--grant-script` (and the Add Server dialog) print an RDS form for a `*.rds.amazonaws.com` host, or with `--rds`: it runs as the master user, leaves those grants out, and creates a user for the login in each current user database. A database created later needs the same `CREATE USER`. RDS refuses the backup history grant too, and on the instance we tested the login could read backup history without it, so the backups and CHECKDB view still fills on RDS. See [AWS RDS for SQL Server](../permissions.md#aws-rds-for-sql-server) for the measured results and what each missing grant costs.

**Google Cloud SQL for SQL Server:** Cloud SQL refuses `CONNECT ANY DATABASE`, `ALTER SETTINGS` and a user in msdb, so the block above cannot be run there. `--grant-script --cloudsql` and the **Cloud SQL** box in the Add Server dialog give the form that works. Run it as the `sqlserver` login. See [Google Cloud SQL for SQL Server](../permissions.md#google-cloud-sql-for-sql-server).

**Azure SQL Database:** connect to the one database you monitor (set the server entry's `"database"`), using a contained user with `VIEW DATABASE STATE`, `VIEW DEFINITION` and `ALTER ANY DATABASE EVENT SESSION`, matching the product's existing Azure guidance. The third grant lets the monitor create its Extended Events sessions, which are database-scoped there. A contained user cannot read the tempdb DMVs: `tempdb_stats` shows `NO_PERMISSIONS`, and only a server login in `##MS_ServerStateReader##` fixes that. SQL Agent collectors are skipped automatically.

To use an Entra identity (a Service Principal or a Managed Identity), create its user with `CREATE USER ... FROM EXTERNAL PROVIDER`. The user gets the same three grants. See [Azure SQL Database](../permissions.md#azure-sql-database-lite--darling) for the statements. The interactive Entra ID (MFA) mode is Lite only, so the service uses Service Principal or Managed Identity. See [authentication](../authentication.md).

Entra does not replace a firewall rule. The service still reaches the server over TCP 1433, from an IP address that the server firewall allows. If the server does not allow public IP rules, run the service on an Azure VM. The VM must reach the server through a private endpoint or a service endpoint. A Managed Identity needs an Azure host anyway.

Collectors that hit a permission error (SQL errors 229/297/300, plus 8189 from `sys.traces`) log a `PERMISSIONS` row in `collection_log` and retry on their next scheduled run — one denied collector never stops the rest.

### Which collectors run on which platform

Every collector declares its own applicability in code (`AppliesTo(CollectorTargetInfo)`), so this is not a hand-maintained per-collector list — the SQL Server collectors fall into the groups below, and a collector outside its supported platform is **skipped before it runs**, not failed and logged every cycle.

| Runs on | Collectors | Gate |
|---|---|---|
| Everything | wait stats, CPU utilization, memory (stats/clerks/grants), file I/O, tempdb, latches, spinlocks, plan cache, session summary, plus blocking, deadlocks, blocked-process reports, DMV blocking snapshots, perfmon, query snapshots, procedure stats, index/object stats, long-query completions, client timeouts (`attention`), database config/scoped-config/size, server properties, session stats, waiting tasks, identity capacity (on Azure SQL Database it reads one database at a time), database protection (backups and CHECKDB, labelled by platform) | no gate |
| Everything except Amazon RDS Web and Express editions | schema tracking (`schema_objects`, Darling only, off by default: versioned table and view definitions kept in the store, see [Schema tracking](../how-collection-works.md#schema-tracking)) | `XeSessionSupported` |
| On-prem, Managed Instance, RDS — **not** Azure SQL DB | CPU scheduler stats, default trace events, memory pressure events, server config, system health events, trace flags, database states, Availability Group replica states, Availability Group database replica states, job history, Resource Governor stats, report server executions (`ssrs_execution_log`, off by default) | `!IsAzureSqlDb` |
| On-prem and Managed Instance, **not** RDS | agent status, running jobs | `!IsAzureSqlDb && !IsAwsRds` |
| On-prem only, **not** Managed Instance, RDS or Azure SQL DB | Agent alerts | `!IsAzureSqlDb && !IsAwsRds && !IsAzureManagedInstance` |
| Everything except Azure SQL Database, Azure SQL Managed Instance, and Amazon RDS Web and Express | the statements the marked agent logins ran and their errors of severity 14 or higher (`agent_activity`, Darling only, every 5 minutes, kept 7 days) | A file target on Managed Instance needs a blob container. The login needs ALTER ANY EVENT SESSION, and VIEW SERVER STATE to read the files. A server with no marked login has no session |
| Everything except Azure SQL Database | the permissions of the marked agent identities (`agent_permission_snapshots`, Darling only, every 60 minutes, stored on a change or once a day) | `!IsAzureSqlDb`. The login needs VIEW ANY DEFINITION and access to each database. A scope it cannot read is stored as unread, never as revoked |
| On-prem SQL Server 2017+ on Windows | free space of the fixed drives, including a drive that holds no database files (`fixed_drive_stats`, Darling only, every 60 minutes) | `SqlMajorVersion >= 14`, and not Azure SQL, Amazon RDS or Google Cloud SQL. On Linux it runs and stores nothing |
| Google Cloud SQL, with its [Google resource name](configuration.md#googlecloud-object-optional) set | instance metrics, events and maintenance from Google Cloud (`instance_cloud_metrics`, `instance_cloud_events`, `instance_cloud_state`, Darling only). Read them with `get_instance_events` | `IsCloudSql` and a resource name |
| Amazon RDS, when the service has AWS credentials or the server has an [AWS role](configuration.md) | instance metrics, events and maintenance from AWS, in the same three collectors. The server name must be the RDS endpoint. They need `rds:DescribeDBInstances`, `rds:DescribeEvents`, `rds:DescribePendingMaintenanceActions` and `cloudwatch:GetMetricData`. Without credentials the runs stay healthy and say what is missing. Cost: 17 CloudWatch metrics every 15 minutes for each server, 1,632 billed metrics a day | `IsAwsRds` |
| Azure SQL Database and Azure SQL Managed Instance, with the [Azure resource id](configuration.md#azuremonitor-object-optional) set | metrics and state of each database or of the managed instance, and events, from Azure (`instance_cloud_metrics`, `instance_cloud_events`, `instance_cloud_state`, Darling only). Read them with `get_instance_events`. One run reads the metrics of at most 50 databases of a server, and the next run continues with the next names, so on a larger server each database gets its metrics less often. The state list always has every database | `IsAzureSqlDb` or `IsAzureManagedInstance`, and a resource id |
| SQL Server 2016+ (or any Azure flavour) | query stats, Query Store stats, Query Store health, Query Store forced plans | `SqlMajorVersion >= 13 \|\| IsAzureSqlDb \|\| IsAzureManagedInstance` |
| SQL Server 2017+ (or any Azure flavour) | plan correction (automatic tuning recommendations) | `SqlMajorVersion >= 14 \|\| IsAzureSqlDb \|\| IsAzureManagedInstance` |
| SQL Server 2019+ (or any Azure flavour) | persistent version store stats | `SqlMajorVersion >= 15 \|\| IsAzureSqlDb \|\| IsAzureManagedInstance` |
| SQL Server 2022+ (or any Azure flavour) | Query Store hints | `SqlMajorVersion >= 16 \|\| IsAzureSqlDb \|\| IsAzureManagedInstance` |

Notes:

- **Azure SQL DB** is the most restricted target: the twelve `!IsAzureSqlDb` collectors above read server-scoped DMVs or on-disk artifacts that do not exist there, and the SQL Agent collectors have no Agent to read. Nothing about that is a permission problem, so it is not reported as one.
- **AWS RDS** refuses most `msdb` reads to its master user. Agent status, running jobs and Agent alerts do not run there. Job history still does. The database protection collector runs on RDS and labels its rows by platform.
- **Azure SQL Managed Instance** refuses `sp_add_alert`, so its `sysalerts` is always empty and the Agent alerts collector does not run there. Database protection shows backup and CHECKDB ages on Managed Instance and on Azure SQL Database, and never calls them overdue.
- **Availability Groups:** register each replica as its own server, by node, not by the listener. CHECKDB for a database in an Availability Group is judged from that replica's own error log. See [CHECKDB Overdue and Availability Groups](alerts-and-notifications.md#checkdb-overdue-and-availability-groups).
- **msdb access** is not a gate. A login that cannot read the msdb tables is not skipped up front. Its Agent collectors run, are denied, and log a `PERMISSIONS` row, which shows as `NO_PERMISSIONS` in Collection Health. A grant added later takes effect on the next cycle with no restart.
- An unknown version (`SqlMajorVersion == 0`, i.e. detection has not completed yet) is treated as capable rather than skipped, so a collector is never silently dropped because a probe was slow.

If a tab or column is empty and you expect data, check **Collection Health**: a collector skipped for platform reasons shows no runs at all, whereas one denied by permissions logs `PERMISSIONS` and is classified `NO_PERMISSIONS`. Those are different problems with different fixes — the first is expected on that platform, the second is a grant to add from the table above.
