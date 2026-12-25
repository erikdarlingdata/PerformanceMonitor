/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What a definition may need to know about the monitored server to build its query. Every field is parity-critical.
/// <para>A field an <see cref="AppliesTo"/> gate reads must also be varied by
/// <see cref="CollectorEngineCapability.TargetsWithEngineEdition"/> (SQL Server) or
/// <see cref="CollectorEngineCapability.TargetsWithEngineKind"/> (PostgreSQL), or fixed by edition or kind. A field never
/// varied stays at its default, so the derivation reports a permanent engine gap for a collector that runs (#2518,
/// #2532). Tests fail the build when the sweep is missed.</para>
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
    /// True on Amazon RDS for SQL Server Web or Express (#6893), where RDS refuses every Extended Events session create, so
    /// the XE collectors gate off through <see cref="XeSessionSupported"/>. <c>EngineEdition</c> is 2 for both Web and
    /// Standard, so this comes from <c>SERVERPROPERTY('Edition')</c>
    /// (<see cref="CollectorEngineCapability.IsWebOrExpressEditionName"/>).
    /// </summary>
    public bool IsAwsRdsWebOrExpress { get; init; }

    /// <summary>
    /// True on Google Cloud SQL for SQL Server (<c>DB_ID('gcloud_cloudsqladmin') IS NOT NULL</c>, #13192). Google refuses server
    /// settings, some msdb rights and an Extended Events <c>max_memory</c> outside 4 MB to 8 MB there.
    /// </summary>
    public bool IsCloudSql { get; init; }

    /// <summary>The service that refuses CONNECT ANY DATABASE here, so a user in each database is the only way in. Null elsewhere.</summary>
    public static string? ServiceWithoutConnectAnyDatabase(CollectorTargetInfo target) => target.IsAwsRds ? "Amazon RDS" : target.IsCloudSql ? "Google Cloud SQL" : null;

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
    /// True when the login can read msdb (<c>HAS_DBACCESS('msdb')</c>), probed at connect. Defaults to true, matching the
    /// probe's NULL-means-access.
    ///
    /// <para>Reported, not dispatched on (#2559): the cached value would hide a later <c>GRANT</c> until restart. The
    /// collectors attempt and fail into <c>PERMISSIONS</c>, banded <c>NO_PERMISSIONS</c> before FAILING or STALE, so a missing
    /// grant raises no alert.</para>
    /// </summary>
    public bool HasMsdbAccess { get; init; } = true;

    /* ---- PostgreSQL facts. Meaningful only when Engine is PostgreSql; the SQL Server flags above
       are correspondingly meaningless on a Postgres target. Kept flat alongside them for now
       because there are few; if this list grows much further it wants its own sub-object rather
       than more parallel properties. ---- */

    /// <summary>
    /// PostgreSQL major version, 0 when unknown, from <c>server_version_num / 10000</c> (the <c>version()</c> text format
    /// varies). Definitions gate on the 16 to 17 breaks in <c>pg_stat_bgwriter</c>/<c>pg_stat_checkpointer</c>,
    /// <c>pg_stat_statements</c> and <c>pg_stat_progress_vacuum</c>.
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
    /// setting only Azure defines (#12297). Fixed by the engine kind <c>azure-postgres</c> like <see cref="IsAurora"/>. Azure keeps
    /// <c>logging_collector</c> off and owns <c>pg_read_file</c>, so the three server-log readers use the server log files that Azure
    /// lists for <see cref="AzureResourceId"/> (#13238), and are off without them (<see cref="AzureLogText.HasLogFiles"/>).
    /// </summary>
    public bool IsAzurePostgres { get; init; }

    /// <summary>True when the target is Google Cloud SQL for PostgreSQL, probed at connect (#13195). Fixed by the engine kind <c>cloudsql-postgres</c>.</summary>
    public bool IsCloudSqlPostgres { get; init; }

    /// <summary>True when the target is Google AlloyDB for PostgreSQL, probed at connect (#13195). Fixed by the engine kind <c>alloydb-postgres</c>.</summary>
    public bool IsAlloyDb { get; init; }

    /// <summary>True for an Azure SQL Database or an Azure SQL managed instance.</summary>
    public bool IsAzureSql => IsAzureSqlDb || IsAzureManagedInstance;

    /// <summary>True for either of Google's two managed PostgreSQL services (#13195).</summary>
    public bool IsGooglePostgres => IsCloudSqlPostgres || IsAlloyDb;

    /// <summary>
    /// The Azure resource id stored for a PostgreSQL flexible server (V390, #12299) or an Azure SQL target (#13243), or null. <c>pg_cpu_utilization</c> applies to an
    /// Azure server only when this is set, because Azure Monitor is read by that id. A gate that reads it is varied by
    /// <see cref="CollectorEngineCapability.TargetsWithEngineKind"/> on the Azure kind.
    /// </summary>
    public string? AzureResourceId { get; init; }

    /// <summary>
    /// The Google resource name stored for a Cloud SQL or AlloyDB server (#13213), or null. The CPU, instance metric and instance event
    /// collectors apply to a Google server only when this is set. <see cref="CollectorEngineCapability.TargetsWithEngineKind"/> varies it.
    /// </summary>
    public string? GoogleResourceName { get; init; }

    /// <summary>The PgBouncer addresses listed for a PostgreSQL target, as the entry's setting text, or null (#12844).</summary>
    public string? PgBouncerAddresses { get; init; }

    /// <summary>
    /// The Patroni REST addresses of a self-hosted PostgreSQL server (#12875), or null. The Patroni collectors apply only when
    /// this is set.
    /// </summary>
    public string? PatroniUrls { get; init; }

    /// <summary>
    /// True when the target is in recovery, a read replica (<c>pg_is_in_recovery()</c>). Not a routing hint: on Aurora every reader
    /// has its own <c>pg_stat_statements</c> contents and wait profile, so it is a distinct monitoring identity. Some surfaces are
    /// writer-only and gate off this.
    /// </summary>
    public bool IsInRecovery { get; init; }

    /// <summary>
    /// True when <c>pg_wait_sampling</c> is created in the monitored database and its library is loaded (probed at connect, #13230). It picks which stock wait
    /// instrument <see cref="PgWaitSamplingCollector"/> reads (#3604). On Aurora the sampler runs beside the native counters
    /// for the by-statement view (#12055). Installing it needs a <c>shared_preload_libraries</c> restart, so the tier moves at
    /// the next connect.
    ///
    /// <para>A fixable fact, so <c>CollectorEngineCapability.TargetsWithEngineKind</c> varies it and claims no
    /// permanence.</para>
    ///
    /// <para>Default false: an unprobed target goes to the sampler arm rather than an empty read.</para>
    /// </summary>
    public bool HasPgWaitSamplingExtension { get; init; }
}
