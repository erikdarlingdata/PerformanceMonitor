/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Whether a collector can EVER run against a server of a given engine edition or kind, and the not-collected
/// sentence both SKUs return for a read it feeds (#2511, #2530). Derived by sweeping the collector's own gate over
/// every target shape, so only facts nothing can change yield "never" (#2532). The message is shared so both match.
/// </summary>
/// <summary>
/// The Amazon RDS for SQL Server shape of a server, for the not-collected answer (#6893, #6894). Required at every
/// <see cref="CollectorEngineCapability.NotCollectedMessage"/> call, so no call site can skip the question.
/// </summary>
public enum AwsRdsKind
{
    /// <summary>Not Amazon RDS, no fact stored yet, or a surface where the question cannot apply (a PostgreSQL panel, a collector with no RDS gate). Makes no claim.</summary>
    None = 0,

    /// <summary>An Amazon RDS for SQL Server instance on an edition that allows Extended Events (Standard or Enterprise).</summary>
    Rds = 1,

    /// <summary>An Amazon RDS for SQL Server instance on the Web or Express edition, where every Extended Events session create is refused.</summary>
    RdsWebOrExpress = 2,
}

public static class CollectorEngineCapability
{
    /// <summary>No edition probed (never connected, or PostgreSQL, where <c>SERVERPROPERTY</c> does not exist and
    /// the connector stamps 0). The edition axis makes no capability claim for it (#2530).</summary>
    public const int UnknownEngineEdition = 0;

    /// <summary><c>SERVERPROPERTY('EngineEdition')</c> for Azure SQL Database — the one edition that produces
    /// permanent gaps today, and the one the live probe in #2511 measured.</summary>
    public const int AzureSqlDatabaseEngineEdition = 5;

    /// <summary><c>SERVERPROPERTY('EngineEdition')</c> for Azure SQL Managed Instance.</summary>
    public const int AzureManagedInstanceEngineEdition = 8;

    /// <summary>
    /// SQL major versions swept per engine edition. 0 is "unknown, assume newest" and 99 is above any floor.
    /// Real majors are all carried: a missing one hides a range gate and reports a false permanent gap (#2518).
    /// </summary>
    private static readonly int[] MajorVersionSweep = { 0, 11, 12, 13, 14, 15, 16, 17, 99 };

    /// <summary>
    /// Noun phrase completing "so X is not collected for this server". Prose only, a missing entry uses the fallback
    /// in <see cref="NotCollectedMessage"/>. Public so tests can hold each key to the collector catalog.
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string> CapturePathByCollector =
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["system_health_events"] = "the system_health extended-events ring buffer",
            ["pg_sequence_capacity"] = "the PostgreSQL sequence catalog (pg_sequence)",
            ["pg_wraparound_tables"] = "the per-relation transaction-ID and MultiXact age in pg_class (the relations that hold each database's freeze floor)",
            ["pg_cron_job_runs"] = "the pg_cron job tables (cron.job and cron.job_run_details)",
            ["pg_schema_changes"] = "the PostgreSQL system catalogs (pg_class, pg_proc, pg_roles and the rest)",
            ["pg_security_checks"] = "the PostgreSQL settings, roles, schema grants and pg_hba_file_rules()",
            ["pg_function_stats"] = "the PostgreSQL per-function statistics view (pg_stat_user_functions)",
            ["pg_index_gaps"] = "the PostgreSQL index and constraint catalogs (pg_index, pg_constraint)",
            ["pg_subscription_stats"] = "the pg_stat_subscription logical replication subscriber states",
            ["pg_autovacuum_workers"] = "the pg_stat_activity autovacuum workers and their pg_stat_progress_vacuum progress",
            ["pg_progress"] = "the pg_stat_progress_* views of index builds, ANALYZE, CLUSTER, base backups and COPY",
            ["pg_disk_usage"] = "the WAL archiver and the local pg_wal, temp and log directories of a self-hosted or RDS PostgreSQL server (an Aurora cluster has no local WAL volume or archiver to read)",
            ["pg_host_stats"] = "the host CPU, memory, load and disk of a self-hosted PostgreSQL server, read through the system_stats extension (an Aurora cluster does not allow the extension)",
            ["server_config"] = "the sys.configurations instance settings",
            ["trace_flags"] = "the DBCC TRACESTATUS trace-flag list",
            ["default_trace_events"] = "the built-in default trace",
            ["cpu_scheduler_stats"] = "the sys.dm_os_schedulers scheduler snapshot",
            ["memory_pressure_events"] = "the RING_BUFFER_RESOURCE_MONITOR ring buffer",
            ["running_jobs"] = "the SQL Agent running-job snapshot",
            ["job_history"] = "the SQL Agent job history",
            ["agent_status"] = "the SQL Agent service status",
            ["agent_alerts"] = "the SQL Agent alert definitions and counters",
            ["database_states"] = "the sys.databases state snapshot",
            ["ag_replica_states"] = "the Always On availability replica states",
            ["ag_database_replica_states"] = "the Always On per-database replica states",
            ["dag_link_states"] = "the Always On distributed AG link states",
            ["dag_link_db_states"] = "the Always On distributed AG database link states",

            /* The collectors that run on EVERY SQL Server, and therefore had nothing to say while the
               EDITION axis was the only one (#2532). On a PostgreSQL target every one of them is a
               permanent gap, so the reads they serve now ask - and a read that asks without a noun phrase
               here falls back to "the data this read is served from", which is true and tells an operator
               nothing they did not already know. */
            ["cpu_utilization"] = "the SQL Server CPU utilization history",
            ["wait_stats"] = "the sys.dm_os_wait_stats cumulative totals",
            ["waiting_tasks"] = "the sys.dm_os_waiting_tasks samples",
            ["memory_stats"] = "the instance memory snapshot - server memory, buffer pool and plan cache",
            ["memory_clerks"] = "the sys.dm_os_memory_clerks consumer list",
            ["memory_grant_stats"] = "the resource-semaphore and memory-grant snapshot",
            ["file_io_stats"] = "the sys.dm_io_virtual_file_stats per-file I/O totals",
            ["tempdb_stats"] = "the tempdb space-usage snapshot",
            ["perfmon_stats"] = "the sys.dm_os_performance_counters values",
            ["query_stats"] = "the sys.dm_exec_query_stats plan-cache history",
            ["query_snapshots"] = "the sys.dm_exec_requests active-query snapshots",
            ["dmv_blocking_snapshot"] = "the DMV blocking snapshot of blocked and blocking sessions",
            ["procedure_stats"] = "the sys.dm_exec_procedure_stats history",
            ["query_store"] = "the Query Store runtime statistics",
            ["query_store_health"] = "the per-database Query Store configuration and health",
            ["query_store_forced_plans"] = "the per-database list of Query Store forced plans",
            ["query_store_hints"] = "the per-database list of Query Store hints",
            ["identity_capacity"] = "the per-database identity column capacity",
            ["plan_cache_stats"] = "the plan-cache composition statistics",
            ["plan_correction"] = "the sys.dm_db_tuning_recommendations automatic plan corrections",
            ["pvs_stats"] = "the persistent version store statistics",
            ["resource_governor_stats"] = "the Resource Governor workload group and resource pool counters",
            ["fixed_drive_stats"] = "the free space of the host's fixed drives",
            ["agent_permission_snapshots"] = "the permissions of the marked agent identities",
            ["agent_activity"] = "the statements that the marked agent logins ran",
            ["ssrs_execution_log"] = "the report server execution log",
            ["session_stats"] = "the connection and session snapshot",
            ["blocked_process_report"] = "the blocked process report capture",
            ["deadlocks"] = "the captured deadlock graphs",
            ["attention"] = "the client timeout and cancel capture",
            ["latch_stats"] = "the sys.dm_os_latch_stats totals",
            ["spinlock_stats"] = "the sys.dm_os_spinlock_stats totals",
            ["long_query_completions"] = "the long-running query completion capture",
            ["database_config"] = "the sys.databases per-database settings",
            ["database_scoped_config"] = "the sys.database_scoped_configurations settings",
            ["database_size_stats"] = "the per-database file size and space usage",
            ["index_object_stats"] = "the per-index usage, size and contention statistics",
            ["server_properties"] = "the SERVERPROPERTY instance properties",
            ["database_protection"] = "the per-database CHECKDB and backup history",
            /* The PostgreSQL side of the same table (#2532). The first two read an Aurora-only surface, so
               they are permanent gaps on stock PostgreSQL — the mirror of the twelve above, which are
               permanent gaps on Azure SQL Database. The other six are here because their reads ask the
               capability question on the DIALECT axis: a SQL Server target asked get_pg_xmin_horizon used
               to be told nothing was holding its horizon back, which is a confident all-clear about a
               mechanism that engine does not have. */
            ["pg_wait_stats"] = "the aurora_stat_system_waits() cumulative wait counters",
            ["pg_cpu_utilization"] = "the instance CPU that AWS Performance Insights reports for an Aurora or RDS instance, Azure Monitor for an Azure flexible server and Google Cloud Monitoring for a Cloud SQL or AlloyDB instance",
            ["pg_wait_insights"] = "AWS Performance Insights' load by statement and wait event (db.load.avg by db.sql_tokenized and db.wait_event)",
            ["pg_instance_events"] = "the failover, restart, parameter-change and maintenance events AWS reports for an Aurora or RDS instance, the restarts and changes the Azure Activity Log holds for an Azure flexible server, and those the operations list of a Cloud SQL or AlloyDB instance holds",
            ["pg_instance_cluster"] = "the cluster members, their parameter group status and the pending maintenance actions AWS reports for an Aurora or RDS instance, and the instances and maintenance Google Cloud lists for a Cloud SQL or AlloyDB instance",
            ["instance_cloud_metrics"] = "the storage, I/O, memory and replica lag figures that Google Cloud Monitoring reports for a Cloud SQL instance, CloudWatch for an Amazon RDS instance and Azure Monitor for an Azure SQL server or managed instance",
            ["instance_cloud_events"] = "the restarts, failovers, maintenance and changes in Google Cloud's operations list for a Cloud SQL instance, in the event list of an Amazon RDS instance and in the Azure Activity Log for an Azure SQL server or managed instance",
            ["instance_cloud_state"] = "the instances, replicas and maintenance Google Cloud lists for a Cloud SQL instance and AWS for an Amazon RDS instance, and the databases or managed instance Azure lists for an Azure SQL target",
            ["pg_patroni_cluster"] = "the cluster and member state Patroni's REST API reports for a self-hosted server",
            ["pg_patroni_history"] = "the timeline history Patroni's REST API reports for a self-hosted server",
            ["pg_pgbouncer_pools"] = "the pools PgBouncer's admin console reports",
            ["pg_pgbouncer_stats"] = "the traffic totals PgBouncer's admin console reports",
            ["pg_pgbouncer_clients"] = "the client connections PgBouncer's admin console reports",
            ["pg_instance_metrics"] = "the free-storage, capacity, replica-lag and I/O signals that CloudWatch reports for an Aurora or RDS instance, Azure Monitor for an Azure flexible server and Google Cloud Monitoring for a Cloud SQL or AlloyDB instance",
            ["pg_statement_stats"] = "the aurora_stat_statements() per-statement history",
            ["pg_wait_sampling"] = "the pg_wait_sampling extension's sampled wait profile",
            ["pg_kernel_stats"] = "the pg_stat_kcache extension's per-statement OS CPU and device I/O",
            ["pg_predicate_stats"] = "the pg_qualstats extension's sampled predicate selectivity",
            ["pg_index_bloat"] = "the pgstattuple extension's measured index leaf density and fragmentation",
            ["pg_column_stats"] = "the pg_stats per-column distribution statistics",
            ["pg_buffer_usage"] = "the pg_buffercache extension's shared buffer pool contents",
            ["pg_extension_availability"] = "the per-database extension inventory",
            ["pg_lock_stats"] = "the sampled pg_locks activity",
            ["pg_connection_stats"] = "the sampled client connections in pg_stat_activity",
            ["pg_write_stats"] = "the checkpoint and WAL write counters",
            ["pg_server_config"] = "the server's pg_settings configuration snapshot",
            ["pg_deadlocks"] = "the deadlock reports PostgreSQL writes to its server log",
            /* Named for the LOG, like its two siblings: the events live nowhere else, and on a managed
               target the gap - when there is one - is the log API rather than a view (#3601). */
            ["pg_log_events"] = "the classified error, connection and lock-wait events PostgreSQL writes to its server log",
            ["pg_replication_stats"] = "the pg_stat_replication connected-replica states",
            ["pg_standby_stats"] = "the WAL receiver, replay and recovery-conflict state of a PostgreSQL standby (pg_stat_wal_receiver)",
            /* Named for the LOG, because that is where the gap actually is: auto_explain writes
               plans nowhere else, and on Aurora and RDS there is no filesystem to read them from
               (#2538). A generic phrasing here would say the collector did not run and leave the
               reader to guess whether that is fixable. */
            ["pg_plan_capture"] = "the auto_explain plans written to the server log",
            ["pg_blocking"] = "the pg_blocking_pids() lock-wait samples",
            ["pg_io_stats"] = "the pg_stat_io per-backend I/O counters",
            ["pg_autovacuum_stats"] = "the pg_stat_user_tables autovacuum backlog",
            ["pg_replication_slots"] = "the pg_replication_slots WAL-retention snapshot",
            ["pg_wraparound_stats"] = "the per-database transaction-ID freeze headroom",
            ["pg_xmin_horizon"] = "the xmin-horizon holders behind vacuum",
            ["pg_database_stats"] = "the pg_stat_database per-database counters - temp-file spills, cache "
                                  + "hit ratio, deadlocks and the commit/rollback split",
            ["pg_index_usage_stats"] = "the pg_stat_user_indexes per-index scan counts, sizes and "
                                     + "droppability facts",
            ["pg_table_bloat_stats"] = "the statistics-based per-table bloat estimate and its dead-tuple "
                                     + "counts",
            ["pg_session_states"] = "the pg_stat_activity session states behind a pinned xmin horizon - "
                                  + "who is idle in transaction, for how long, and whether they hold an "
                                  + "xid or a snapshot",
            /* Named for the SETTINGS rather than for "plan capture readiness" (#3070). The gap here is
               not that plans are missing - that is pg_plan_capture above - it is that nothing has told
               this reader whether the target COULD capture one, so the noun phrase has to describe the
               facets themselves or the message says a readiness read did not run and leaves the reader
               exactly where they started. */
            ["pg_plan_capture_readiness"] = "the auto_explain preload, threshold, format and log-prefix "
                                          + "settings that decide whether plans can be captured and "
                                          + "attributed at all, and the lc_messages locale that decides "
                                          + "whether this product can read the log they land in",
        };

    /// <summary>
    /// True when <c>SERVERPROPERTY('Edition')</c> names Web or Express. EngineEdition is 2 for Web and Standard
    /// alike, so only the name tells them apart. XE is blocked only on RDS, not on a boxed product (#6893).
    /// </summary>
    public static bool IsWebOrExpressEditionName(string? edition) =>
        !string.IsNullOrWhiteSpace(edition) &&
        (edition.TrimStart().StartsWith("Web Edition", StringComparison.OrdinalIgnoreCase) ||
         edition.TrimStart().StartsWith("Express Edition", StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// Human-readable EngineEdition description. Darling's connector delegates here so there is one table.
    /// </summary>
    public static string DescribeEngineEdition(int engineEdition) => engineEdition switch
    {
        1 => "Personal/Desktop",
        2 => "Standard",
        3 => "Enterprise",
        4 => "Express",
        AzureSqlDatabaseEngineEdition => "Azure SQL Database",
        6 => "Azure Synapse Analytics",
        AzureManagedInstanceEngineEdition => "Azure SQL Managed Instance",
        9 => "Azure SQL Edge",
        11 => "Azure Synapse serverless SQL pool",
        _ => $"Unknown ({engineEdition})",
    };

    /// <summary>
    /// Every target shape an engine edition permits. Public so tests can check the dimensions swept.
    /// A new <see cref="CollectorTargetInfo"/> fact read by a SQL Server gate must be varied here, or derived from
    /// the edition, else the gate never matches and reports a false permanent gap (#2518).
    /// </summary>
    public static IEnumerable<CollectorTargetInfo> TargetsWithEngineEdition(int engineEdition)
    {
        foreach (var major in MajorVersionSweep)
        {
            foreach (var hasMsdbAccess in new[] { true, false })
            {
                foreach (var isAwsRds in new[] { false, true })
                {
                    foreach (var isAwsRdsWebOrExpress in new[] { false, true })
                    /* #13241: no edition names Cloud SQL and an operator sets the resource name, so both vary. CollectorAddresses holds the stored facts. */
                    foreach (var isCloudSql in new[] { false, true })
                    foreach (var googleResourceName in new string?[] { null, "set" })
                    foreach (var azureResourceId in engineEdition is AzureSqlDatabaseEngineEdition or AzureManagedInstanceEngineEdition ? new string?[] { null, "set" } : [null])
                    {
                        yield return new CollectorTargetInfo
                        {
                            Engine = CollectorTargetEngine.SqlServer,
                            AzureResourceId = azureResourceId,
                            IsAzureSqlDb = engineEdition == AzureSqlDatabaseEngineEdition,
                            IsAzureManagedInstance = engineEdition == AzureManagedInstanceEngineEdition,
                            IsAwsRds = isAwsRds,
                            IsAwsRdsWebOrExpress = isAwsRdsWebOrExpress,
                            IsCloudSql = isCloudSql,
                            GoogleResourceName = googleResourceName,
                            HasMsdbAccess = hasMsdbAccess,
                            SqlMajorVersion = major,
                        };
                    }
                }
            }
        }
    }

    /// <summary>
    /// PostgreSQL major versions swept per engine kind (#2532). 0 is "unknown, assume newest", 99 is above any
    /// floor. A missing major can only claim a gap that a real target does not have.
    /// </summary>
    private static readonly int[] PostgresMajorVersionSweep = { 0, 13, 14, 15, 16, 17, 99 };

    /// <summary>
    /// <c>server_version_num</c> values swept separately from the major because some gates are minor-version
    /// gates. Incoherent major/num pairs are intentional: a superset can only under-claim a permanent gap.
    /// </summary>
    private static readonly int[] PostgresVersionNumSweep = { 0, 160008, 160009, 170004, 170005, 999999 };

    /// <summary>
    /// Every target shape an engine KIND permits (#2532). Only <see cref="CollectorTargetInfo.IsAurora"/> is fixed
    /// on PostgreSQL, everything else is fixable so it varies. The SQL Server arm varies the Azure flags too.
    /// An unknown kind yields nothing, so callers must check <see cref="MonitoredEngineKind.IsKnown"/> first.
    /// A new <see cref="CollectorTargetInfo"/> fact read by a PostgreSQL gate must be swept here (#2518).
    /// </summary>
    public static IEnumerable<CollectorTargetInfo> TargetsWithEngineKind(string? engineKind)
    {
        switch (MonitoredEngineKind.EngineOf(engineKind))
        {
            case CollectorTargetEngine.PostgreSql:
                var isAurora = MonitoredEngineKind.IsAurora(engineKind);
                var isAzurePostgres = MonitoredEngineKind.IsAzurePostgres(engineKind);
                var isCloudSqlPostgres = MonitoredEngineKind.IsCloudSqlPostgres(engineKind);
                var isAlloyDb = MonitoredEngineKind.IsAlloyDb(engineKind);

                foreach (var major in PostgresMajorVersionSweep)
                {
                    foreach (var versionNum in PostgresVersionNumSweep)
                    {
                        foreach (var isInRecovery in new[] { false, true })
                        {
                            /* #3604: the pg_wait_sampling extension is a FIXABLE fact (CREATE EXTENSION plus a
                               preload restart), so it varies here rather than being fixed by the kind - the
                               sampler arm's gate reads it, and a sweep that left it false would answer that
                               gate from one shape. Aurora cannot load the module at all, but that is what
                               IsAurora above already says (the collector's arm choice reads both, #12055); the
                               two facts are deliberately not coupled here
                               because the sweep's job is to be a SUPERSET of the real shapes, never a model
                               of which ones can co-occur. */
                            foreach (var hasWaitSampling in new[] { false, true })
                            {
                                /* #12056: IsAwsRds is derived from the endpoint host for a PostgreSQL target, and pg_instance_events gates on it
                                   (with IsAurora), so it varies here: the kind "postgres" covers self-hosted and RDS, and a stock server does
                                   not become RDS by a version or a setting but by where it runs, which the kind does not say.
                                   The Azure and Google kinds are the exception (#12297, #13195): neither is ever an RDS endpoint, so they pin
                                   IsAwsRds false, and the collectors gated on IsAurora || IsAwsRds answer as not collected there. */
                                foreach (var isAwsRds in isAzurePostgres || isCloudSqlPostgres || isAlloyDb ? new[] { false } : new[] { false, true })
                                {
                                    /* #12299: an Azure server reads Azure Monitor by its resource id, which an operator sets, so the id varies on the
                                       Azure kind and stays unset on every other kind. */
                                    foreach (var azureResourceId in isAzurePostgres ? new string?[] { null, "set" } : new string?[] { null })
                                    {
                                        /* #12875: an operator sets the Patroni addresses, so they vary. The collectors' own gate shuts the managed kinds out. */
                                        foreach (var patroniUrls in new string?[] { null, "set" })
                                        /* #12844: an operator sets the PgBouncer addresses, so they vary. */
                                        foreach (var pgBouncer in new string?[] { null, "set" })
                                        /* #13213: a Google server reads Google Cloud Monitoring by its resource name, which an operator sets. */
                                        foreach (var googleResourceName in isCloudSqlPostgres || isAlloyDb ? new string?[] { null, "set" } : new string?[] { null })
                                        yield return new CollectorTargetInfo
                                        {
                                            PatroniUrls = patroniUrls,
                                            PgBouncerAddresses = pgBouncer,
                                            Engine = CollectorTargetEngine.PostgreSql,
                                            IsAurora = isAurora,
                                            IsAzurePostgres = isAzurePostgres,
                                            IsCloudSqlPostgres = isCloudSqlPostgres,
                                            IsAlloyDb = isAlloyDb,
                                            IsAwsRds = isAwsRds,
                                            AzureResourceId = azureResourceId,
                                            GoogleResourceName = googleResourceName,
                                            PostgresMajorVersion = major,
                                            PostgresVersionNum = versionNum,
                                            IsInRecovery = isInRecovery,
                                            HasPgWaitSamplingExtension = hasWaitSampling,
                                        };
                                    }
                                }
                            }
                        }
                    }
                }

                break;

            case CollectorTargetEngine.SqlServer:
                foreach (var major in MajorVersionSweep)
                {
                    foreach (var hasMsdbAccess in new[] { true, false })
                    {
                        yield return CloudSqlTarget(major, hasMsdbAccess);
                        yield return AzureSqlTarget(major, hasMsdbAccess, isManagedInstance: false);
                        yield return AzureSqlTarget(major, hasMsdbAccess, isManagedInstance: true);

                        foreach (var isAwsRds in new[] { false, true })
                        {
                            foreach (var isAzureSqlDb in new[] { false, true })
                            {
                                foreach (var isAzureManagedInstance in new[] { false, true })
                                {
                                    foreach (var isAwsRdsWebOrExpress in new[] { false, true })
                                    {
                                        yield return new CollectorTargetInfo
                                        {
                                            Engine = CollectorTargetEngine.SqlServer,
                                            IsAzureSqlDb = isAzureSqlDb,
                                            IsAzureManagedInstance = isAzureManagedInstance,
                                            IsAwsRds = isAwsRds,
                                            IsAwsRdsWebOrExpress = isAwsRdsWebOrExpress,
                                            HasMsdbAccess = hasMsdbAccess,
                                            SqlMajorVersion = major,
                                        };
                                    }
                                }
                            }
                        }
                    }
                }

                break;
        }
    }

    /// <summary>A SQL Server on Google Cloud SQL with its resource name set (#13241). The bare shapes beside it cover the unset name.</summary>
    private static CollectorTargetInfo CloudSqlTarget(int major, bool hasMsdbAccess) => new()
    {
        Engine = CollectorTargetEngine.SqlServer,
        IsCloudSql = true,
        GoogleResourceName = "set",
        HasMsdbAccess = hasMsdbAccess,
        SqlMajorVersion = major,
    };

    /// <summary>An Azure SQL target with its resource id set (#13243). The bare shapes beside it cover the unset id.</summary>
    private static CollectorTargetInfo AzureSqlTarget(int major, bool hasMsdbAccess, bool isManagedInstance) => new()
    {
        Engine = CollectorTargetEngine.SqlServer,
        IsAzureSqlDb = !isManagedInstance,
        IsAzureManagedInstance = isManagedInstance,
        AzureResourceId = "set",
        HasMsdbAccess = hasMsdbAccess,
        SqlMajorVersion = major,
    };

    /// <summary>A bare SQL Server target, for the engine half of the dispatch gate alone.</summary>
    private static readonly CollectorTargetInfo SqlServerProbe = new() { Engine = CollectorTargetEngine.SqlServer };

    /// <summary>The same, one engine over — for the engine-KIND axis (#2530).</summary>
    private static readonly CollectorTargetInfo PostgresProbe = new() { Engine = CollectorTargetEngine.PostgreSql };

    /// <summary>
    /// The bare probe for an engine kind, null if unrecognised. Only picks which gap reason the message names.
    /// <see cref="IsCollectedOnEngineKind(ICollectorSchemaInfo, string?)"/> decides the gap itself.
    /// </summary>
    private static CollectorTargetInfo? ProbeForKind(string? engineKind) =>
        MonitoredEngineKind.EngineOf(engineKind) switch
        {
            CollectorTargetEngine.PostgreSql => PostgresProbe,
            CollectorTargetEngine.SqlServer => SqlServerProbe,
            _ => null,
        };

    /// <summary>The closing sentence both axes end on. One copy, because the two messages have to agree
    /// about what a permanent gap is; a second wording would eventually say something subtly different about
    /// whether it is worth chasing.</summary>
    private const string PermanentGapEpilogue =
        "This is a permanent engine capability gap, not a collection outage: checking collection health, " +
        "enabling a collector or starting a capture cannot change it.";

    /// <summary>
    /// The sibling collector that answers the same question on a target where a collector is a gap (#2625).
    /// Keep it sparse: a pointer to something merely adjacent is worse than none.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> CoveredInsteadBy =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            /* Stock PostgreSQL only: pg_wait_stats is Aurora-only (aurora_stat_system_waits()), and the pg_wait_sampling
               collector answers the same question there. There is no entry the other way round (#12055): pg_wait_sampling
               applies on Aurora now, through the sampler arm, so it is never a gap and an Aurora caller of
               get_pg_wait_sampling is not redirected. */
            ["pg_wait_stats"] = "pg_wait_sampling",
        };

    /// <summary>
    /// Sentence appended to a permanent-gap message when <see cref="CoveredInsteadBy"/> names a sibling. It names
    /// the sibling's panel and covers trend callers, since that window read has no time axis (#8074).
    /// </summary>
    private static string CoveredInsteadSuffix(string collectorName) =>
        CoveredInsteadBy.TryGetValue(collectorName, out var sibling)
            ? $" The same question IS answered on this server by the {sibling} collector, which reads a " +
              $"different source for it. Read that collector's panel rather than this one; the trend over the " +
              $"same question is read from whichever source this server collects."
            : string.Empty;

    /// <summary>
    /// True when some server of this engine edition runs <paramref name="collectorName"/>. Unknown editions and
    /// unknown names answer true, so neither can manufacture a permanent-gap claim.
    /// </summary>
    public static bool IsCollectedOnEngineEdition(string collectorName, int engineEdition)
    {
        var definition = CollectorCatalog.Find(collectorName);

        /* True-on-miss, and it is the LOOKUP that owns that rule rather than the sweep: an unknown name has
           no gate to ask, so there is nothing to derive an answer from and the honest answer is "no claim". */
        return definition is null || IsCollectedOnEngineEdition(definition, engineEdition);
    }

    /// <summary>
    /// The same question for a DEFINITION, so a test can hand the sweep a gate it controls (#2518).
    /// </summary>
    public static bool IsCollectedOnEngineEdition(ICollectorSchemaInfo definition, int engineEdition)
    {
        if (engineEdition == UnknownEngineEdition)
        {
            return true;
        }

        /* A PostgreSQL collector is not "missing" from a SQL Server engine edition — the question does not
           apply to it. Without this the sweep would report all eight PG definitions as permanent gaps on
           every SQL Server edition, because the dispatch gate it asks includes the engine half. */
        if (!CollectorCatalog.EngineMatches(definition, SqlServerProbe))
        {
            return true;
        }

        foreach (var target in TargetsWithEngineEdition(engineEdition))
        {
            if (CollectorCatalog.AppliesTo(definition, target))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The SQL Server versions this product supports, in the words every surface uses (README: SQL Server 2016 SP2 to 2025).</summary>
    public const string SupportedVersionsDescription = "SQL Server 2016 SP2 to 2025";

    /// <summary>
    /// True for a known SQL Server major below <see cref="CollectorTargetInfo.SupportedFloorMajorVersion"/> (#9099).
    /// Zero is unknown. Azure SQL Database reports major 12, so it and Managed Instance are never below.
    /// </summary>
    public static bool IsBelowSupportedVersion(int sqlMajorVersion, int engineEdition) =>
        sqlMajorVersion is > 0 and < CollectorTargetInfo.SupportedFloorMajorVersion
        && engineEdition != AzureSqlDatabaseEngineEdition
        && engineEdition != AzureManagedInstanceEngineEdition;

    /// <summary>
    /// The not-collected sentence for a collector needing a newer SQL Server than this one (#9099), or null for no
    /// claim. Asks the collector's own gate at the real major and each supported one. Never says "never".
    /// </summary>
    public static string? VersionGapMessage(
        string serverName, int engineEdition, string? engineKind, ICollectorSchemaInfo definition, AwsRdsKind awsRdsKind, int sqlMajorVersion)
    {
        if (sqlMajorVersion <= 0 || MonitoredEngineKind.IsPostgres(engineKind)
            || engineEdition == AzureSqlDatabaseEngineEdition || engineEdition == AzureManagedInstanceEngineEdition)
        {
            return null;
        }

        CollectorTargetInfo TargetAt(int major) => new()
        {
            IsAwsRds = awsRdsKind != AwsRdsKind.None,
            IsAwsRdsWebOrExpress = awsRdsKind == AwsRdsKind.RdsWebOrExpress,
            SqlMajorVersion = major,
        };

        if (CollectorCatalog.AppliesTo(definition, TargetAt(sqlMajorVersion)))
        {
            return null;
        }

        var needed = 0;
        for (var major = Math.Max(sqlMajorVersion + 1, CollectorTargetInfo.SupportedFloorMajorVersion); major <= NewestSupportedMajorVersion; major++)
        {
            if (CollectorCatalog.AppliesTo(definition, TargetAt(major)))
            {
                needed = major;
                break;
            }
        }

        if (needed == 0)
        {
            return null;
        }

        var running = MonitoredEngineVersion.DescribeEngineVersion(null, sqlMajorVersion, null, engineEdition);
        return IsBelowSupportedVersion(sqlMajorVersion, engineEdition)
            ? $"{serverName} runs {running}, which is older than the versions Performance Monitor supports ({SupportedVersionsDescription}), " +
              $"so the {definition.Name} collector does not run on it and this server has no rows from it. Moving the server to a supported version starts it."
            : $"{serverName} runs {running}, and the {definition.Name} collector needs {MonitoredEngineVersion.DescribeEngineVersion(null, needed, null, engineEdition)} or later. " +
              "So it does not run on this server and this server has no rows from it. Moving the server to that version starts it.";
    }

    /// <summary>
    /// True when the collector runs on this engine kind only against an Amazon RDS host. The kind alone cannot say
    /// whether a stock PostgreSQL server is RDS, since the stored RDS fact stays NULL until it connects (#12056, #12551).
    /// </summary>
    public static bool NeedsAwsRdsEndpoint(ICollectorSchemaInfo definition, string? engineKind)
    {
        if (!MonitoredEngineKind.IsPostgres(engineKind))
        {
            return false;
        }

        var applying = TargetsWithEngineKind(engineKind).Where(t => CollectorCatalog.AppliesTo(definition, t)).ToList();
        return applying.Count > 0 && applying.All(t => t.IsAwsRds);
    }

    /// <summary>How far back a run of an RDS-endpoint collector counts as "it ran for this server" (#12296). The same two days the MCP reads use
    /// (<c>DarlingWorker.WatermarkFloorLookback</c>), kept here because the Viewer cannot reference the service.</summary>
    public static readonly TimeSpan RdsEndpointRunLookback = TimeSpan.FromDays(2);

    /// <summary>The managed PostgreSQL services the collector runs on, by its own gate: "an Aurora, Amazon RDS or Azure server".</summary>
    public static string CloudHostsOf(ICollectorSchemaInfo definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        var hosts = new List<string> { "Aurora", "Amazon RDS" };
        if (IsCollectedOnEngineKind(definition, MonitoredEngineKind.AzurePostgres)) hosts.Add("Azure");
        if (IsCollectedOnEngineKind(definition, MonitoredEngineKind.CloudSqlPostgres) || IsCollectedOnEngineKind(definition, MonitoredEngineKind.AlloyDbPostgres)) hosts.Add("Google Cloud");
        return $"an {string.Join(", ", hosts.Take(hosts.Count - 1))} or {hosts[^1]} server";
    }

    /// <summary>
    /// The not-collected sentence for an Aurora or RDS only collector on a stock-kind server with no run on record,
    /// else null. The run record is the evidence, since the RDS fact can be NULL (#12296, #12551).
    /// </summary>
    /// <param name="ranRecently">True when the collector has a run for this server within <see cref="RdsEndpointRunLookback"/> of the window end.</param>
    public static string? RdsEndpointGapMessage(string serverName, string? engineKind, string collectorName, bool ranRecently)
    {
        if (ranRecently || CollectorCatalog.Find(collectorName) is not { } definition || !NeedsAwsRdsEndpoint(definition, engineKind))
        {
            return null;
        }

        return $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, where the {collectorName} collector runs only on {CloudHostsOf(definition)}. " +
               $"It has not run for this server in the last two days, and the service sends it only to a server of those services, so this server does not collect {CapturePathOf(collectorName)}. " +
               "That is an engine capability gap, not a collection outage, with two exceptions. " +
               "One is an RDS instance reached through a custom DNS name or a proxy: monitor it by its own RDS endpoint. " +
               "The other is an RDS endpoint whose collector stopped more than two days ago: the collection log shows why.";
    }

    /// <summary>
    /// The not-collected sentence for a PostgreSQL collector kept out by role (<paramref name="isInRecovery"/>) or
    /// major version, else null. An unknown fact filters nothing. Never says "never": a failover or upgrade fixes it (#12021).
    /// </summary>
    public static string? PostgresGapMessage(string serverName, string? engineKind, ICollectorSchemaInfo definition, int postgresMajorVersion, bool? isInRecovery)
    {
        if (!MonitoredEngineKind.IsPostgres(engineKind) || (postgresMajorVersion <= 0 && isInRecovery is null))
        {
            return null;
        }

        var shapes = TargetsWithEngineKind(engineKind).ToList();
        /* A real major the sweep does not name is asked as its nearest swept one: 10 to 12 (supported targets) as 13, and 18 or later as 99. Unmatched, it would
           match no shape and close every collector. */
        var sweptMajor = postgresMajorVersion <= 0 ? 0
            : postgresMajorVersion > NewestSupportedPostgresMajorVersion ? PostgresMajorVersionSweep[^1]
            : Math.Max(postgresMajorVersion, PostgresMajorVersionSweep[1]);

        bool Runs(int major, bool? role) => shapes.Any(t =>
            (major <= 0 || t.PostgresMajorVersion == major) && (role is null || t.IsInRecovery == role) && CollectorCatalog.AppliesTo(definition, t));

        if (Runs(sweptMajor, isInRecovery))
        {
            return null;
        }

        if (isInRecovery == true && Runs(sweptMajor, false))
        {
            return $"{serverName} is a read replica, and the {definition.Name} collector does not run on a read replica. " +
                   "PostgreSQL reports this server is in recovery, so the collector does not run on it and this server has no rows from it. It runs against the writer, and starts here if this server is promoted.";
        }

        /* #12099: the other direction. A collector that reads the standby's own state (pg_standby_stats) runs only in recovery, so a server that has reported
           it is NOT in recovery is a primary and says so, in the words the read answers with. */
        if (isInRecovery == false && Runs(sweptMajor, true))
        {
            return $"{serverName} is a primary (PostgreSQL reports it is not in recovery), so this server is a primary and has no standby state to read. The {definition.Name} collector " +
                   "reads what a standby knows about its own replication and does not run on a primary, so this server has no rows from it. It starts here if this server becomes a standby.";
        }

        if (postgresMajorVersion <= 0)
        {
            return null;
        }

        var needed = shapes
            .Where(t => t.PostgresMajorVersion > sweptMajor && t.PostgresMajorVersion <= NewestSupportedPostgresMajorVersion
                        && (isInRecovery is null || t.IsInRecovery == isInRecovery) && CollectorCatalog.AppliesTo(definition, t))
            .Select(t => t.PostgresMajorVersion)
            .DefaultIfEmpty(0)
            .Min();
        if (needed == 0)
        {
            return null;
        }

        return $"{serverName} runs PostgreSQL {postgresMajorVersion}, and the {definition.Name} collector needs PostgreSQL {needed} or later. " +
               "So it does not run on this server and this server has no rows from it. Moving the server to that version starts it.";
    }

    /// <summary>The newest PostgreSQL major the sweep names as a real release (17), the top of the range <see cref="PostgresGapMessage"/> looks through.</summary>
    private const int NewestSupportedPostgresMajorVersion = 17;

    /// <summary>The newest SQL Server major this product supports (17 = SQL Server 2025), the top of the range <see cref="VersionGapMessage"/> looks through.</summary>
    private const int NewestSupportedMajorVersion = 17;

    /// <summary>How an Amazon RDS for SQL Server target is named in a not-collected message (#6894).</summary>
    public const string AwsRdsDescription = "Amazon RDS for SQL Server (an AWS RDS instance)";

    /// <summary>How an Amazon RDS for SQL Server target on the Web or Express edition is named in a not-collected message (#6893).</summary>
    public const string AwsRdsWebOrExpressDescription = "Amazon RDS for SQL Server Web or Express edition";

    /// <summary>
    /// The third axis: true when some RDS for SQL Server target of this <paramref name="kind"/> runs
    /// <paramref name="definition"/> (#6893, #6894). No claim for <see cref="AwsRdsKind.None"/>, PostgreSQL or unknown.
    /// </summary>
    public static bool IsCollectedOnAwsRds(ICollectorSchemaInfo definition, string? engineKind, AwsRdsKind kind)
    {
        if (kind == AwsRdsKind.None || MonitoredEngineKind.IsPostgres(engineKind) || !CollectorCatalog.EngineMatches(definition, SqlServerProbe))
        {
            return true;
        }

        var webOrExpress = kind == AwsRdsKind.RdsWebOrExpress;
        foreach (var target in TargetsWithEngineEdition(UnknownEngineEdition))
        {
            if (target.IsAwsRds && target.IsAwsRdsWebOrExpress == webOrExpress && CollectorCatalog.AppliesTo(definition, target))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>How an Amazon RDS for PostgreSQL target is named in a not-collected message.</summary>
    private const string PostgresRdsDescription = "Amazon RDS for PostgreSQL";

    /// <summary>False when no PostgreSQL target of this kind on Amazon RDS runs <paramref name="definition"/>. No claim (true) for any other server.</summary>
    private static bool IsCollectedOnPostgresRds(ICollectorSchemaInfo definition, string? engineKind, AwsRdsKind kind) =>
        kind == AwsRdsKind.None || !MonitoredEngineKind.IsPostgres(engineKind)
        || TargetsWithEngineKind(engineKind).Any(t => t.IsAwsRds && CollectorCatalog.AppliesTo(definition, t));

    /// <summary>
    /// Web or Express only refines the RDS fact, because the edition limit is Amazon RDS's (#6893).
    /// </summary>
    public static AwsRdsKind AwsRdsKindOf(bool isAwsRds, bool isAwsRdsWebOrExpress) =>
        !isAwsRds ? AwsRdsKind.None : isAwsRdsWebOrExpress ? AwsRdsKind.RdsWebOrExpress : AwsRdsKind.Rds;

    /// <summary>The by-name form of <see cref="IsCollectedOnAwsRds(ICollectorSchemaInfo, string?, AwsRdsKind)"/>; an unknown name is true (no claim).</summary>
    public static bool IsCollectedOnAwsRds(string collectorName, string? engineKind, AwsRdsKind kind)
    {
        var definition = CollectorCatalog.Find(collectorName);

        return definition is null || IsCollectedOnAwsRds(definition, engineKind, kind);
    }

    /// <summary>
    /// True when some server of this engine kind runs <paramref name="collectorName"/> (#2530).
    /// Unknown or absent kinds and unknown collector names answer true.
    /// </summary>
    public static bool IsCollectedOnEngineKind(string collectorName, string? engineKind)
    {
        var definition = CollectorCatalog.Find(collectorName);

        return definition is null || IsCollectedOnEngineKind(definition, engineKind);
    }

    /// <summary>
    /// The engine-kind question for a DEFINITION, so tests can move a gate (#2532). It asks the whole dispatch gate
    /// over <see cref="TargetsWithEngineKind"/>. An unknown kind claims nothing, checked explicitly because an empty
    /// sweep would read as a permanent gap.
    /// </summary>
    public static bool IsCollectedOnEngineKind(ICollectorSchemaInfo definition, string? engineKind)
    {
        /* Not known to be anything — the pre-#2530 state of every row, of every store an older service
           wrote, and of every token a newer one writes. No claim, which is the same silence
           UnknownEngineEdition keeps. */
        if (!MonitoredEngineKind.IsKnown(engineKind))
        {
            return true;
        }

        foreach (var target in TargetsWithEngineKind(engineKind))
        {
            if (CollectorCatalog.AppliesTo(definition, target))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The not-collected explanation when this server's engine cannot run the collector, else null.
    /// The kind axis comes before edition (#2530): a PostgreSQL edition is 0, so edition alone returns no claim.
    /// A null <paramref name="engineKind"/> makes no kind claim. <paramref name="awsRdsKind"/> is required
    /// so each call site decides it (#6894).
    /// </summary>
    public static string? NotCollectedMessage(string serverName, int engineEdition, string? engineKind, string collectorName, AwsRdsKind awsRdsKind, IReadOnlyCollection<string>? extensionsNotOffered = null, int sqlMajorVersion = 0, int postgresMajorVersion = 0, bool? postgresIsInRecovery = null)
    {
        var definition = CollectorCatalog.Find(collectorName);

        /* True-on-miss on the name, once, so neither axis below has to re-decide it. */
        if (definition is null)
        {
            return null;
        }

        /* #12551: ahead of the kind axis, so Azure and Aurora (whose kind alone says it) get this sentence, and Amazon RDS, whose kind is
           plain "postgres" and needs the stored RDS fact, gets the same one. */
        if (ManagedExtensionNotOfferedMessage(serverName, engineKind, definition, awsRdsKind) is { } notOffered)
        {
            return notOffered;
        }

        /* #12844: Amazon RDS for PostgreSQL has the plain "postgres" kind, so the stored RDS fact says which collectors it shuts out (Patroni's). */
        var kindRuns = IsCollectedOnEngineKind(definition, engineKind);
        if (!kindRuns || !IsCollectedOnPostgresRds(definition, engineKind, awsRdsKind))
        {
            /* #13254: a panel shows the first sentence only, so each arm below finishes this one with its reason. */
            /* "runs X" rather than "is an X target", because the descriptions are noun phrases and one of them
               starts with a vowel — an indefinite article in the template would read "a Aurora PostgreSQL".
               Article agreement belongs in the template or nowhere, never in a per-entry special case that
               the next entry gets wrong; the same reasoning the capture-path phrasing already follows. */
            var engine = $"{serverName} runs {(kindRuns ? PostgresRdsDescription : MonitoredEngineKind.DescribeEngineKind(engineKind))}";

            /* TWO reasons a collector is a kind gap, and they must not be described with one sentence
               (#2532). A DIALECT mismatch is stopped by the dispatch gate's engine half before the
               collector's own gate is consulted at all; a same-dialect gap — pg_wait_stats on stock
               PostgreSQL — is the collector's own AppliesTo, exactly as on the edition axis. Saying "written
               against PostgreSQL and never sent at another engine" about a PostgreSQL collector on a
               PostgreSQL server would be plainly false to the one operator best placed to notice. */
            if (ProbeForKind(engineKind) is { } probe && !CollectorCatalog.EngineMatches(definition, probe))
            {
                return engine +
                       $", and the {collectorName} collector is written for {DescribeTargetEngine(definition.TargetEngine)} only. " +
                       "It reads that engine's own sources and never runs against another engine, " +
                       $"so this server does not collect " +
                       $"{CapturePathOf(collectorName)}, and never will. {PermanentGapEpilogue}" +
                       CoveredInsteadSuffix(collectorName);
            }

            /* Not the edition axis's wording any more (#6457): that one leads with what the engine lacks,
               which is true of a SQL Server edition and not of stock PostgreSQL, where the surface exists
               and only this collector's own gate says it is not read here. The closing epilogue is still
               the one shared sentence, so the two never disagree about whether the gap is worth chasing. */
            return engine +
                   $", and the {collectorName} collector does not run on this engine. So this server does not " +
                   $"collect {CapturePathOf(collectorName)}, and never will. {PermanentGapEpilogue}" + CoveredInsteadSuffix(collectorName);
        }

        /* #9099: the version axis. A SQL Server too old for a collector's SQL does not run it, and says so in words that name the server's version,
           instead of reading as a failing collector. Zero (not probed) and every
           Azure edition make no claim, as the collectors' own gates do. */
        if (VersionGapMessage(serverName, engineEdition, engineKind, definition, awsRdsKind, sqlMajorVersion) is { } versionGap)
        {
            return versionGap;
        }

        /* #12021: the PostgreSQL twin of the version axis above, and the read replica role. */
        if (PostgresGapMessage(serverName, engineKind, definition, postgresMajorVersion, postgresIsInRecovery) is { } postgresGap)
        {
            return postgresGap;
        }

        if (IsCollectedOnEngineEdition(definition, engineEdition))
        {
            /* #6894: the third axis, and the last. Amazon RDS reports an ordinary edition, so the edition axis cannot see it and a
               read of a collector RDS gates off fell back to a "possible cause" precondition that says a setup step can fix it. The
               caller passes the RDS fact only when it knows it (Darling reads it from the registry, Lite from its connection check);
               None makes no claim, which is the pre-#6894 answer. #6893: the Web and Express editions are the second kind. RDS refuses every
               Extended Events session create on them, so the four XE captures are open on a plain RDS instance and closed on this one.
               SERVERPROPERTY('EngineEdition') is 2 for both Web and Standard, so the registry's edition cannot say it and the stored fact does. */
            if (awsRdsKind == AwsRdsKind.None || IsCollectedOnAwsRds(definition, engineKind, awsRdsKind))
            {
                /* #8913: the last axis, and the only one that needs a stored fact rather than the engine facts alone. */
                return AuroraExtensionNotOfferedMessage(serverName, engineKind, definition, extensionsNotOffered);
            }

            if (awsRdsKind == AwsRdsKind.RdsWebOrExpress && IsCollectedOnAwsRds(definition, engineKind, AwsRdsKind.Rds))
            {
                return $"{serverName} runs on {AwsRdsWebOrExpressDescription}, which does not support Extended Events. Amazon RDS for SQL Server supports Extended Events only on the " +
                       $"Enterprise and Standard editions and refuses every Extended Events session create on Web and Express, so this server does not collect " +
                       $"{CapturePathOf(collectorName)}, and never will unless the instance moves to the Standard or Enterprise edition. " +
                       PermanentGapEpilogue + $" (The collector for it is {collectorName}.)" + CoveredInsteadSuffix(collectorName);
            }

            var awsRdsDescription = awsRdsKind == AwsRdsKind.RdsWebOrExpress ? AwsRdsWebOrExpressDescription : AwsRdsDescription;
            /* #6908: plain words, the way the Azure arms below say their gap. No code name (the collector's own gate) and no dashes,
               because this sentence is shown to people in the Viewer, the web dashboard and MCP answers. */
            return $"{serverName} runs on {awsRdsDescription}, and the {collectorName} collector does not run on Amazon RDS. " +
                   $"So this server does not collect {CapturePathOf(collectorName)}, and never will. {PermanentGapEpilogue}" +
                   CoveredInsteadSuffix(collectorName);
        }

        /* "this server does not collect X" rather than "X is not collected", so the sentence reads correctly
           whether the capture path is singular ("the system_health extended-events ring buffer") or plural
           ("the Always On availability replica states"). Number agreement belongs in the template, not in a
           per-entry special case that the next entry would get wrong. */
        /* Leads with what the ENGINE lacks, not with the collector or its gate (#6457): an operator on an
           Azure SQL Database who opens Running Jobs wants "this engine has no SQL Agent", the way the web says
           it, and not a tour of the collector catalog. The collector's name still closes the message, so a
           script matching on it keeps working, and "and never will." keeps its place. This is the edition
           axis only: a SQL Server edition's gap is a feature the engine does not ship. The PostgreSQL kind
           axis above keeps its own wording, because its gaps are Aurora-only surfaces and extensions, not an
           engine that lacks the feature outright. */
        return $"{serverName} runs on {DescribeEngineEdition(engineEdition)} (EngineEdition {engineEdition}), " +
               $"which does not have {CapturePathOf(collectorName)} that this server can read, so this server does not collect {CapturePathOf(collectorName)}, and never will. " +
               PermanentGapEpilogue + $" (The collector for it is {collectorName}.)" + CoveredInsteadSuffix(collectorName);
    }

    /// <summary>
    /// The permanent gap of a server-log collector on an Azure HorizonDB cluster, or null for any other collector (#13238). The engine kind is that of a
    /// flexible server, whose log Darling does read, so the caller decides by the resource id or the host that the server is a HorizonDB cluster.
    /// </summary>
    public static string? HorizonDbServerLogGapMessage(string serverName, string collectorName) =>
        ManagedServerLogCollectors.Contains(collectorName)
            ? $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(MonitoredEngineKind.AzurePostgres, isHorizonDb: true)}, where nothing can read the server log. " +
              "Azure offers no server log files for a HorizonDB cluster, and SQL cannot read the log. No grant changes that. " +
              $"This server does not collect {CapturePathOf(collectorName)}, and never will. {PermanentGapEpilogue}" +
              CoveredInsteadSuffix(collectorName)
            : null;

    /// <summary>The collectors that read the server log.</summary>
    private static readonly HashSet<string> ManagedServerLogCollectors = new HashSet<string>(StringComparer.Ordinal)
    {
        "pg_deadlocks",
        "pg_plan_capture",
        "pg_log_events",
    };

    /// <summary>
    /// Collectors wholly dependent on an extension Aurora does not offer. No setup step exists there, so no
    /// precondition is reported (#8913). The engine kind alone answers this (#12551).
    /// </summary>
    public static readonly IReadOnlySet<string> AuroraOptionalExtensionCollectors = new HashSet<string>(StringComparer.Ordinal)
    {
        "pg_kernel_stats",
        "pg_predicate_stats",
    };

    /// <summary>
    /// Census-absent extensions <paramref name="collectorName"/> cannot run without, or null when not Aurora or
    /// not an <see cref="AuroraOptionalExtensionCollectors"/> entry. Unknown is not absent.
    /// </summary>
    public static string? AuroraAbsentExtensionOf(string? engineKind, string collectorName, IReadOnlyCollection<string>? extensionsNotOffered)
    {
        if (extensionsNotOffered is null
            || extensionsNotOffered.Count == 0
            || !MonitoredEngineKind.IsAurora(engineKind)
            || !AuroraOptionalExtensionCollectors.Contains(collectorName)
            || CollectorCatalog.Find(collectorName) is not { } definition
            || definition.RequiredPgExtensions.Count == 0)
        {
            return null;
        }

        foreach (var required in definition.RequiredPgExtensions)
        {
            if (!extensionsNotOffered.Contains(required.ExtensionName, StringComparer.Ordinal))
            {
                return null;
            }
        }

        return definition.RequiredPgExtensions[0].ExtensionName;
    }

    /// <summary>
    /// #12312, #12551: the sentence for a collector whose extension the managed service does not offer
    /// (<see cref="ManagedPostgresExtensions"/>), or null. No setup step or grant exists, so it is a gap and not a precondition.
    /// </summary>
    private static string? ManagedExtensionNotOfferedMessage(string serverName, string? engineKind, ICollectorSchemaInfo definition, AwsRdsKind awsRdsKind)
    {
        var isRds = awsRdsKind != AwsRdsKind.None;
        if (!ManagedPostgresExtensions.HasNoSourceOn(definition, engineKind, isRds))
        {
            return null;
        }

        var engine = isRds && !MonitoredEngineKind.IsAurora(engineKind) ? PostgresRdsDescription : MonitoredEngineKind.DescribeEngineKind(engineKind);
        var extensions = string.Join(", ", ManagedPostgresExtensions.UnofferedBy(definition, engineKind, isRds));
        /* #13254: AlloyDB lists pg_qualstats and has no way to load it, so the sentence a panel shows does not say "does not offer" there. */
        var notLoadable = MonitoredEngineKind.IsAlloyDb(engineKind) && definition.RequiredPgExtensions.Any(r => r.ExtensionName == "pg_qualstats");
        var why = MonitoredEngineKind.IsAzurePostgres(engineKind)
            ? "It is not in azure.extensions and CREATE EXTENSION answers that it is not available"
            : notLoadable
            ? "It must load at server start, and AlloyDB has no database flag that loads it"
            : "It is not in pg_available_extensions";
        return $"{serverName} runs {engine}, which {(notLoadable ? "cannot load" : "does not offer")} the {extensions} extension. " +
               $"{why}, so this server does not collect {CapturePathOf(definition.Name)}, and never will. " +
               $"There is no setup step that adds it, and no grant changes it. {PermanentGapEpilogue}" + CoveredInsteadSuffix(definition.Name);
    }

    private static string? AuroraExtensionNotOfferedMessage(
        string serverName, string? engineKind, ICollectorSchemaInfo definition, IReadOnlyCollection<string>? extensionsNotOffered)
    {
        if (AuroraAbsentExtensionOf(engineKind, definition.Name, extensionsNotOffered) is not { } extension)
        {
            return null;
        }

        return $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which does not offer the {extension} extension. " +
               $"It is not in pg_available_extensions, so this server does not collect {CapturePathOf(definition.Name)}, and never will. " +
               $"There is no setup step that adds it. {PermanentGapEpilogue}" + CoveredInsteadSuffix(definition.Name);
    }

    /// <summary>
    /// The tempdb file latency note on Azure SQL Database, else null (#6861). file_io_stats runs there, but
    /// <c>sys.dm_io_virtual_file_stats(DB_ID(), NULL)</c> returns only the current database's files.
    /// </summary>
    public static string? TempDbFileIoNotCollectedMessage(string serverName, int engineEdition) =>
        engineEdition == AzureSqlDatabaseEngineEdition
            ? $"{serverName} runs on {DescribeEngineEdition(engineEdition)} (EngineEdition {engineEdition}), which does not expose tempdb file I/O: " +
              "its file I/O view returns only the current database's files, so this server does not collect tempdb file latency, and never will. " +
              PermanentGapEpilogue
            : null;

    /// <summary>What a gated-off collector would have captured. No entry is a vaguer sentence, never a wrong
    /// one — whichever axis called this has already decided that a gap exists.</summary>
    /// <summary>
    /// #14511: not-collected rows with each reason written once. A reason several collectors share is worded for "this collector",
    /// so names and capture paths do not keep equal reasons apart. A reason only one collector has keeps its own words.
    /// </summary>
    public static IReadOnlyList<NotCollectedGroup> GroupNotCollected(IEnumerable<(string Collector, string Message)> rows) =>
        rows
            .GroupBy(
                r => r.Message
                    .Replace($"the {r.Collector} collector", "this collector", StringComparison.Ordinal)
                    .Replace(CapturePathOf(r.Collector), "its data", StringComparison.Ordinal),
                StringComparer.Ordinal)
            .Select(g => new NotCollectedGroup(g.Count() == 1 ? g.First().Message : g.Key, g.Select(r => r.Collector).ToList()))
            .ToList();

    /// <summary>One reason in <see cref="GroupNotCollected"/> and the collectors it is true of.</summary>
    public sealed record NotCollectedGroup(string Reason, IReadOnlyList<string> Collectors);

    private static string CapturePathOf(string collectorName) =>
        CapturePathByCollector.TryGetValue(collectorName, out var described)
            ? described
            : "the data this read is served from";

    /// <summary>The engine a definition's query DIALECT targets, in words. Deliberately separate from
    /// <see cref="MonitoredEngineKind.DescribeEngineKind"/>: that describes a SERVER, which may be Aurora,
    /// and no collector is written against Aurora as opposed to PostgreSQL.</summary>
    private static string DescribeTargetEngine(CollectorTargetEngine engine) => engine switch
    {
        CollectorTargetEngine.PostgreSql => "PostgreSQL",
        _ => "SQL Server",
    };
}
