/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What a definition may need to know about the monitored server to build its query. Every added field is parity-critical
/// target logic.
/// <para>A field a SQL Server <see cref="AppliesTo"/> gate reads must also be swept by
/// <see cref="CollectorEngineCapability.TargetsWithEngineEdition"/>. That sweep derives whether a collector can ever run on an
/// engine edition, and a fact it never varies sits at its CLR default in every shape, so the gate matches none and the
/// derivation announces a permanent engine gap for a collector that runs fine (#2518).
/// <c>EveryFactASqlServerGateReads_IsVariedBySweepOrFixedByEdition</c> fails the build when the sweep is missed.</para>
/// <para>The same holds for a PostgreSQL <see cref="AppliesTo"/> gate (#2532): sweep the field in
/// <see cref="CollectorEngineCapability.TargetsWithEngineKind"/> or fix it by the engine kind as <see cref="IsAurora"/> is.
/// <c>EveryFactAPostgresGateReads_IsVariedBySweepOrFixedByKind</c> is the twin guard.</para>
/// </summary>
public sealed class CollectorTargetInfo
{
    /// <summary>
    /// Which database engine this target is. A definition is dispatched only when its
    /// <see cref="ICollectorSchemaInfo.TargetEngine"/> matches (<see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>).
    /// The SQL Server hosting flags below (<see cref="IsAzureSqlDb"/> and friends) are meaningful only when this is
    /// <see cref="CollectorTargetEngine.SqlServer"/>.
    /// </summary>
    public CollectorTargetEngine Engine { get; init; } = CollectorTargetEngine.SqlServer;

    /// <summary>True when the target is Azure SQL Database (engine edition 5).</summary>
    public bool IsAzureSqlDb { get; init; }

    /// <summary>True when the target is Azure SQL Managed Instance (engine edition 8).</summary>
    public bool IsAzureManagedInstance { get; init; }

    /// <summary>
    /// True when the target is an Amazon RDS for SQL Server instance (<c>DB_ID('rdsadmin') IS NOT NULL</c>). RDS does not expose the
    /// OS, so DMVs that read OS or service state (<c>sys.dm_server_services</c> for agent_status) and the restricted msdb surface
    /// running_jobs needs (<c>msdb.dbo.syssessions</c>) are unavailable. Definitions gate those collectors off via
    /// <see cref="AppliesTo"/>.
    /// </summary>
    public bool IsAwsRds { get; init; }

    /// <summary>
    /// True on an Amazon RDS for SQL Server instance of the Web or Express edition (#6893). RDS refuses every Extended Events
    /// session create there ("RDS for SQL Server supports extended events only for the Enterprise and Standard editions") and only
    /// an edition change fixes it. The four XE-session collectors (deadlocks, blocked_process_report, attention,
    /// long_query_completions) gate off through <see cref="XeSessionSupported"/>. <c>SERVERPROPERTY('EngineEdition')</c> is 2 for
    /// both Web and Standard, so this is probed from <c>SERVERPROPERTY('Edition')</c>
    /// (<see cref="CollectorEngineCapability.IsWebOrExpressEditionName"/>).
    /// </summary>
    public bool IsAwsRdsWebOrExpress { get; init; }

    /// <summary>False on an Amazon RDS for SQL Server Web or Express instance, where no Extended Events session can be created (#6893).</summary>
    public static bool XeSessionSupported(CollectorTargetInfo target) => !(target.IsAwsRds && target.IsAwsRdsWebOrExpress);

    /// <summary>
    /// SQL Server major version (13 = 2016 ... 17 = 2025), 0 when unknown. Definitions gate version-specific columns on it
    /// (database_config treats 0 as "assume newest").
    /// </summary>
    public int SqlMajorVersion { get; init; }

    /// <summary>
    /// The oldest SQL Server major version this product supports (13 = 2016; README: SQL Server 2016 SP2 to 2025). A collector whose
    /// SQL needs a newer engine than SQL Server 2014 gates on it through <see cref="MeetsMinimumVersion"/> (#9099).
    /// </summary>
    public const int SupportedFloorMajorVersion = 13;

    /// <summary>
    /// The version gate most collectors share (#7222): true when this target runs SQL Server <paramref name="major"/> or later, or is
    /// an Azure SQL Database or Managed Instance (a low reported major, but never version-gated). An unknown version (0) passes when
    /// <paramref name="unknownIsNewest"/> is true, so each caller states which way an unprobed target goes.
    /// </summary>
    public bool MeetsMinimumVersion(int major, bool unknownIsNewest) =>
        (unknownIsNewest && SqlMajorVersion == 0)
        || SqlMajorVersion >= major
        || IsAzureSqlDb
        || IsAzureManagedInstance;

    /// <summary>
    /// True when the monitored login can read msdb (<c>HAS_DBACCESS('msdb') = 1</c>), probed at connect by both hosts. Defaults to
    /// <c>true</c>, matching the probe's NULL-means-assume-access default.
    ///
    /// <para>Reported, not dispatched on (#2559). Msdb access is a grant, and this value is probed once and cached for the
    /// connection's life, so gating running_jobs, job_history and agent_status off it left a user who ran the <c>GRANT</c> waiting for
    /// a restart. The collectors attempt and fail into <c>PERMISSIONS</c> (error 916 is in <see cref="SqlServerPermissionErrors"/>),
    /// which <c>CollectorHealthClassifier</c> bands <c>NO_PERMISSIONS</c> before FAILING or STALE, so a server that will never have
    /// the grant raises no alert. The cost is three fast-failing statements per cycle, and a grant takes effect on the next cycle.</para>
    /// </summary>
    public bool HasMsdbAccess { get; init; } = true;

    /* ---- PostgreSQL facts. Meaningful only when Engine is PostgreSql; the SQL Server flags above
       are correspondingly meaningless on a Postgres target. Kept flat alongside them for now
       because there are few; if this list grows much further it wants its own sub-object rather
       than more parallel properties. ---- */

    /// <summary>
    /// PostgreSQL major version (16, 17), 0 when unknown. Derived from <c>server_version_num / 10000</c>, not from <c>version()</c>
    /// text, whose format has changed across releases.
    /// <para>Definitions gate on the 16 to 17 breaks: <c>pg_stat_bgwriter</c> loses five columns to <c>pg_stat_checkpointer</c> and
    /// deletes two, <c>pg_stat_statements</c> renames <c>blk_*_time</c> to <c>shared_blk_*_time</c>, and
    /// <c>pg_stat_progress_vacuum</c> renames two columns.</para>
    /// </summary>
    public int PostgresMajorVersion { get; init; }

    /// <summary>
    /// The full <c>server_version_num</c> (for example 160011), for minor-version gates a major cannot express:
    /// <c>aurora_stat_resource_usage()</c> needs Aurora 16.9+/17.5+ and is absent on 17.4.
    /// </summary>
    public int PostgresVersionNum { get; init; }

    /// <summary>
    /// True when the target is Amazon Aurora PostgreSQL, detected by <c>aurora_version</c> in <c>pg_proc</c>. It gates a proprietary
    /// surface stock PostgreSQL lacks, chiefly <c>aurora_stat_system_waits()</c>, cumulative wait counters core PostgreSQL does not
    /// provide in any version.
    /// </summary>
    public bool IsAurora { get; init; }

    /// <summary>
    /// True when the target is Azure Database for PostgreSQL (flexible server), probed at connect from the <c>azure.extensions</c>
    /// setting only Azure defines (#12297). Fixed by the engine kind <c>azure-postgres</c> like <see cref="IsAurora"/>. It gates the
    /// three server-log readers off, because Azure keeps <c>logging_collector</c> off and owns <c>pg_read_file</c>, so the log is
    /// reachable only through Azure's diagnostic settings or its server logs download.
    /// </summary>
    public bool IsAzurePostgres { get; init; }

    /// <summary>
    /// The Azure resource id stored for a PostgreSQL flexible server (V390, #12299), or null. <c>pg_cpu_utilization</c> applies to an
    /// Azure server only when this is set, because Azure Monitor is read by that id. A gate that reads it is varied by
    /// <see cref="CollectorEngineCapability.TargetsWithEngineKind"/> on the Azure kind.
    /// </summary>
    public string? AzureResourceId { get; init; }

    /// <summary>
    /// True when the target is in recovery, a read replica (<c>pg_is_in_recovery()</c>). Not a routing hint: on Aurora every reader
    /// has its own <c>pg_stat_statements</c> contents and wait profile, so it is a distinct monitoring identity. Some surfaces are
    /// writer-only and gate off this.
    /// </summary>
    public bool IsInRecovery { get; init; }

    /// <summary>
    /// True when the <c>pg_wait_sampling</c> extension is created in the database the monitoring connection lands in
    /// (<c>pg_extension</c>, probed once at connect). It decides which stock-PostgreSQL wait instrument
    /// <see cref="PgWaitSamplingCollector"/> reads on this target (#3604).
    ///
    /// <para>A connect-time fact, because the wait tiers (Aurora's cumulative counters, the extension's 10 ms profiler, and the
    /// service-side sampler beneath both) are one readiness decision made at attach, as <see cref="IsAurora"/> decides
    /// <c>pg_wait_stats</c>. Aurora's counters serve its server-level history and the sampler runs beside them for the by-statement
    /// view (#12055). Installing the extension needs a <c>shared_preload_libraries</c> restart, so the next connect is when the tier
    /// moves.</para>
    ///
    /// <para>A fixable fact, so the engine-capability sweep varies it (<c>CollectorEngineCapability.TargetsWithEngineKind</c>) and
    /// makes no permanence claim, like the version floors and <see cref="IsInRecovery"/>.
    /// <c>EveryFactAPostgresGateReads_IsVariedBySweepOrFixedByKind</c> fails the build if a gate reads this and the sweep leaves it
    /// at its default.</para>
    ///
    /// <para>Default false. An unprobed PostgreSQL target counts as without the extension, which routes it to the sampler arm, a floor
    /// rather than an empty read.</para>
    /// </summary>
    public bool HasPgWaitSamplingExtension { get; init; }
}
