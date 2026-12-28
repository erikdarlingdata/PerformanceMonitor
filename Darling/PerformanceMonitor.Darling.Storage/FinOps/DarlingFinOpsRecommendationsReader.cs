/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// The server's latest collected edition facts for the license audit: edition, product major version, logical CPU count,
/// Availability Group replica role and the Always On master switch.
/// </summary>
public readonly record struct FinOpsEditionFacts(
    string Edition, int MajorVersion, int CpuCount, string AgReplicaRole, bool IsHadrEnabled,
    int? SocketCount = null, int? CoresPerSocket = null, string? VirtualMachineType = null,
    double? BufferPoolMb = null, double? MaxServerMemoryMb = null, bool IsDistributedAgForwarder = false);

/// <summary>
/// The SQL behind the FinOps recommendation checks. Each statement reads already-collected Postgres data; the
/// viewer and the service share these constants so both run the same text.
/// </summary>
public static class DarlingFinOpsRecommendationsReader
{
    /// <summary>
    /// The server's latest collected edition / product version / logical CPU count for the license audit, plus the
    /// collected AG replica role + Always On master switch that drive the AG-aware branches. $1 server_id.
    /// </summary>
    /// <remarks>#13736: the largest buffer pool since 7 days before the properties row (it is small after a restart), max server memory, and whether the newest distributed AG
    /// snapshot (no more than an hour older than the newest group snapshot, or than the properties row without one) has this server as a secondary, which makes it a forwarder.</remarks>
    public const string EditionFactsSql = @"
SELECT
    props.edition,
    props.product_version,
    props.cpu_count,
    COALESCE(dag_role.ag_replica_role, ag_role.ag_replica_role, props.ag_replica_role) AS ag_replica_role,
    props.is_hadr_enabled,
    props.socket_count,
    props.cores_per_socket,
    props.virtual_machine_type,
    mem.buffer_pool_mb,
    max_memory.value_in_use AS max_server_memory_mb,
    COALESCE(dag.is_forwarder, false) AS is_dag_forwarder
FROM (
    SELECT server_id, collection_time, edition, product_version, cpu_count, ag_replica_role, is_hadr_enabled, socket_count, cores_per_socket, virtual_machine_type
    FROM server_properties
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
) AS props
" + DarlingFinOpsInventoryReader.NewestAgRoleJoin + "\n" + DarlingFinOpsInventoryReader.DagForwarderJoin + @"
LEFT JOIN LATERAL (
    SELECT MAX(m.buffer_pool_mb) AS buffer_pool_mb
    FROM v_memory_stats AS m
    WHERE m.server_id = props.server_id
    AND   m.collection_time >= props.collection_time - INTERVAL '7 days'
) AS mem ON true
LEFT JOIN LATERAL (
    SELECT c.value_in_use
    FROM server_config AS c
    WHERE c.server_id = props.server_id
    AND   c.configuration_name = 'max server memory (MB)'
    ORDER BY c.capture_time DESC
    LIMIT 1
) AS max_memory ON true
LEFT JOIN LATERAL (
    SELECT bool_or(d.is_local AND d.role_desc = 'SECONDARY') AS is_forwarder
    FROM dag_link_states AS d
    WHERE d.server_id = props.server_id
    AND   d.collection_time =
    (
        SELECT MAX(n.collection_time)
        FROM dag_link_states AS n
        WHERE n.server_id = props.server_id
        AND   n.collection_time >= COALESCE(ag_role.taken, props.collection_time) - INTERVAL '1 hour'
    )
    AND   NOT EXISTS
    (
        SELECT 1
        FROM collection_log AS g
        WHERE g.server_id = props.server_id
        AND   g.collection_time > d.collection_time
        AND   g.collector_name = 'dag_link_states'
        AND   " + DistributedGroupRole.EmptyRunSql + @"
    )
) AS dag ON true";

    /// <summary>7-day P95 of Total Server Memory (MB) + sample count, for the memory right-sizing checks. $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string MemoryP95Sql = @"
SELECT
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY total_server_memory_mb) AS p95_mb,
    COUNT(*) AS sample_count,
    MIN(collection_time) AS first_sample,
    MAX(collection_time) AS last_sample,
    COUNT(total_server_memory_mb) AS window_samples
FROM v_memory_stats
WHERE server_id = $1
AND   collection_time >= $2";

    /// <summary>SQL Agent jobs that ran long at least 3 times in the window (maintenance-window efficiency). $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string MaintenanceWindowSql = @"
SELECT
    job_name,
    COUNT(*) AS run_count,
    AVG(current_duration_seconds) AS avg_duration_seconds,
    MAX(current_duration_seconds) AS max_duration_seconds,
    AVG(avg_duration_seconds) AS avg_historical,
    SUM(CASE WHEN is_running_long THEN 1 ELSE 0 END) AS times_ran_long
FROM v_running_jobs
WHERE server_id = $1
AND   collection_time >= $2
AND   avg_duration_seconds > 0
GROUP BY job_name
HAVING SUM(CASE WHEN is_running_long THEN 1 ELSE 0 END) >= 3
ORDER BY times_ran_long DESC
LIMIT 10";

    /// <summary>Per-database aggregate read/write I/O + stall over the window (storage-tier optimization). $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string StorageTierSql = @"
SELECT
    database_name,
    SUM(delta_reads) AS total_reads,
    SUM(delta_stall_read_ms) AS total_stall_read_ms,
    SUM(delta_writes) AS total_writes,
    SUM(delta_stall_write_ms) AS total_stall_write_ms,
    MIN(collection_time) FILTER (WHERE delta_reads > 0) AS first_sample,
    MAX(collection_time) FILTER (WHERE delta_reads > 0) AS last_sample,
    COUNT(*) FILTER (WHERE delta_reads > 0) AS window_samples
FROM v_file_io_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   (delta_reads > 0 OR delta_writes > 0)
GROUP BY database_name
HAVING SUM(delta_reads) > 1000";

    /// <summary>The first and last CPU sample in the window (the span the CPU right-sizing rules need to be 24 hours). $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string CpuSampleSpanSql = @"
SELECT MIN(collection_time), MAX(collection_time)
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   sqlserver_cpu_utilization IS NOT NULL";

    /// <summary>CPU utilization mean + standard deviation + sample count (reserved-capacity stability). $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string ReservedCapacitySql = @"
SELECT
    AVG(sqlserver_cpu_utilization) AS avg_cpu,
    STDDEV(sqlserver_cpu_utilization) AS stddev_cpu,
    COUNT(*) AS sample_count
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2
HAVING COUNT(*) >= 24";

    /// <summary>
    /// The server's latest collected <c>SERVERPROPERTY('EngineEdition')</c>, for the right-sizing rules that do not apply to Azure SQL Database.
    /// The newest collected <c>server_properties</c> row, as Lite reads (<c>GetSqlEngineEditionAsync</c>). $1 server_id.
    /// </summary>
    public const string EngineEditionSql = @"
SELECT engine_edition
FROM server_properties
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// Every database's collected state and encryption flag at the server's latest <c>database_config</c> capture,
    /// ordered by name. Same snapshot the viewer's database-configuration read returns. The capture time is projected so the read names the instant it anchors on. $1 server_id.
    /// </summary>
    public const string DatabaseEncryptionFactsSql = @"
SELECT database_name, state_desc, is_encrypted, capture_time
FROM v_database_config
WHERE server_id = $1
AND   capture_time = (SELECT MAX(capture_time) FROM v_database_config WHERE server_id = $1)
ORDER BY lower(database_name), database_name";

    /// <summary>
    /// #13610: the databases created after the server's latest <c>database_config</c> capture, from the newest <c>database_protection</c> capture
    /// after it. Both times are UTC. A row of that name in the configuration describes an earlier database. $1 server_id.
    /// </summary>
    public const string DatabasesCreatedSinceConfigSql = @"
WITH config AS (
    SELECT MAX(capture_time) AS capture_time FROM v_database_config WHERE server_id = $1
)
SELECT p.database_name
FROM collect.database_protection AS p
WHERE p.server_id = $1
AND   p.collection_time = (
        SELECT MAX(x.collection_time) FROM collect.database_protection AS x
        WHERE x.server_id = $1 AND x.collection_time > (SELECT capture_time FROM config))
AND   p.create_date > (SELECT capture_time FROM config)";

    /// <summary>Reads the server's latest collected edition / product-version-major / CPU count + AG role / HADR flag, or null when no server_properties row exists yet.</summary>
    public static async Task<FinOpsEditionFacts?> GetEditionFactsAsync(NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(EditionFactsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var edition = reader.IsDBNull(0) ? "" : reader.GetString(0);
        var productVersion = reader.IsDBNull(1) ? null : reader.GetString(1);
        var cpuCount = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture);
        /* The collected AG state: the role is the newest Availability Group snapshot's, else the properties row's (#13616), and is_hadr_enabled is SERVERPROPERTY('IsHadrEnabled').
           Absent/NULL (non-AG platforms, Azure SQL DB, nothing collected yet) => the Standalone / feature-off
           fallback — exactly Lite's own behaviour where the AG DMVs are unavailable. */
        var agReplicaRole = reader.IsDBNull(3) ? "Standalone" : reader.GetString(3);
        var isHadrEnabled = !reader.IsDBNull(4) && reader.GetBoolean(4);
        return new FinOpsEditionFacts(edition, DarlingFinOpsIndexAnalysisReader.ParseMajorVersion(productVersion), cpuCount, agReplicaRole, isHadrEnabled,
            reader.IsDBNull(5) ? null : Convert.ToInt32(reader.GetValue(5), CultureInfo.InvariantCulture),
            reader.IsDBNull(6) ? null : Convert.ToInt32(reader.GetValue(6), CultureInfo.InvariantCulture),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.IsDBNull(8) ? null : Convert.ToDouble(reader.GetValue(8), CultureInfo.InvariantCulture),
            reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9), CultureInfo.InvariantCulture),
            reader.GetBoolean(10));
    }

    /// <summary>
    /// The server's latest collected engine edition, or <see cref="CollectorEngineCapability.UnknownEngineEdition"/>
    /// when nothing is collected yet (or the row carries no edition).
    /// </summary>
    public static async Task<int> GetEngineEditionAsync(NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(EngineEditionSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0)
            ? Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture)
            : CollectorEngineCapability.UnknownEngineEdition;
    }

    /// <summary>True once the server's query stats hold a sample on each of the last 7 UTC days; see <see cref="DarlingFinOpsOptimizationReader.HasIdleCoverageAsync"/>.</summary>
    public static Task<bool> HasQueryStatsCoverageAsync(NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        DarlingFinOpsOptimizationReader.HasIdleCoverageAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);

    /// <summary>The oldest CPU sample since <paramref name="cutoff"/>, or null when there is none (the 24-hour rule's window check).</summary>
    public static async Task<DateTime?> GetOldestCpuSampleAsync(NpgsqlDataSource dataSource, int serverId, DateTime cutoff, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(CpuSampleSpanSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0) ? reader.GetDateTime(0) : null;
    }

    /// <summary>Reads the 7-day P95 Total Server Memory (MB) + sample count (shared by the memory + VM right-sizing checks).</summary>
    public static async Task<(int P95Mb, long SampleCount, string Window)> GetMemoryP95Async(NpgsqlDataSource dataSource, int serverId, DateTime cutoff, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(MemoryP95Sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            var p95Mb = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture);
            var sampleCount = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
            var window = RightSizingWindow.Describe(reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture), reader.IsDBNull(2) || reader.IsDBNull(3) ? TimeSpan.Zero : reader.GetDateTime(3) - reader.GetDateTime(2));
            return (p95Mb, sampleCount, window);
        }

        return (0, 0L, RightSizingWindow.Describe(0, TimeSpan.Zero));
    }

    /// <summary>Reads the SQL Agent jobs that ran long at least 3 times in the window, in read order (most long runs first), one row per job.</summary>
    public static async Task<List<MaintenanceJobRun>> GetMaintenanceJobRunsAsync(NpgsqlDataSource dataSource, int serverId, DateTime cutoff, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var runs = new List<MaintenanceJobRun>();
        await using var command = dataSource.CreateCommand(MaintenanceWindowSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var jobName = reader.IsDBNull(0) ? "" : reader.GetString(0);
            var avgDuration = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
            var maxDuration = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture);
            var avgHistorical = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture);
            var timesLong = reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5), CultureInfo.InvariantCulture);

            runs.Add(new MaintenanceJobRun(jobName, avgDuration, maxDuration, avgHistorical, timesLong));
        }

        return runs;
    }

    /// <summary>Reads the per-database aggregate read/write I/O + stall over the window, in read order, for the storage-tier check.</summary>
    public static async Task<List<StorageTierIo>> GetStorageTierIoAsync(NpgsqlDataSource dataSource, int serverId, DateTime cutoff, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var storageRows = new List<StorageTierIo>();

        await using (var command = dataSource.CreateCommand(StorageTierSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var dbName = reader.IsDBNull(0) ? "" : reader.GetString(0);
                var totalReads = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                var totalStallRead = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
                var totalWrites = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture);
                var totalStallWrite = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture);

                storageRows.Add(new StorageTierIo(dbName, totalReads, totalStallRead, totalWrites, totalStallWrite,
                    reader.IsDBNull(5) ? null : reader.GetDateTime(5),
                    reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                    reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7), CultureInfo.InvariantCulture)));
            }
        }

        return storageRows;
    }

    /// <summary>Reads the CPU utilization mean + standard deviation over the window (reserved-capacity stability), or null when the window holds too few samples (under 24) or no mean.</summary>
    public static async Task<(decimal AvgCpuPct, decimal StddevCpuPct)?> GetReservedCapacityAsync(NpgsqlDataSource dataSource, int serverId, DateTime cutoff, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(ReservedCapacitySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0))
        {
            var avgCpu = Convert.ToDecimal(reader.GetValue(0), CultureInfo.InvariantCulture);
            var stddevCpu = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1), CultureInfo.InvariantCulture);
            return (avgCpu, stddevCpu);
        }

        return null;
    }

    /// <summary>Reads each database's state and encryption flag at the server's latest configuration capture, ordered by name; empty when nothing was captured. A NULL state reads as empty and a NULL flag as not encrypted.</summary>
    public static async Task<List<DatabaseEncryptionFact>> GetDatabaseEncryptionFactsAsync(NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        (await ReadDatabaseEncryptionAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken)).Facts;

    /// <summary>The same facts with the capture's time (UTC), which is null when there is no capture.</summary>
    private static async Task<(List<DatabaseEncryptionFact> Facts, DateTime? CapturedAtUtc)> ReadDatabaseEncryptionAsync(
        NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var facts = new List<DatabaseEncryptionFact>();
        DateTime? capturedAtUtc = null;
        await using var command = dataSource.CreateCommand(DatabaseEncryptionFactsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            facts.Add(new DatabaseEncryptionFact(
                reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                !reader.IsDBNull(2) && reader.GetBoolean(2)));
            capturedAtUtc = reader.GetDateTime(3);
        }

        return (facts, capturedAtUtc);
    }

    /// <summary>The label of every check, as the failure callback names it.</summary>
    public static readonly IReadOnlyList<string> CheckLabels =
    [
        "Enterprise features",
        "CPU right-sizing",
        "Memory right-sizing",
        "Compression",
        "Dormant databases",
        "Dev/test detection",
        "Maintenance window",
        "VM right-sizing",
        "Storage tier",
        "Reserved capacity",
    ];

    /// <summary>Reads <see cref="DatabasesCreatedSinceConfigSql"/>. A database with no stored create time is not in the set.</summary>
    public static async Task<HashSet<string>> GetDatabasesCreatedSinceConfigAsync(NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        await using var command = dataSource.CreateCommand(DatabasesCreatedSinceConfigSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }

    /// <summary>
    /// Runs every FinOps recommendation check over the store, sorted by severity. A failing check drops only itself.
    /// <paramref name="monthlyCost"/> of 0 emits findings with no savings estimate, as Lite does.
    /// </summary>
    /// <param name="secondaryDatabases">Optional (#5558). Databases this node holds only as an AG secondary, from
    /// <c>PgSecondaryReplicaScope.ReadAsync</c> (the caller resolves it: Analysis depends on this project). Idle,
    /// dev/test, TDE-blocker and compression rules drop them since the primary reports them, low IO latency keeps them,
    /// and the edition note follows <c>server_properties.ag_replica_role</c>. Null or empty skips nothing.</param>
    /// <param name="onCheckFailed">Optional. Called per failed check with label and exception, but not for the VM check's
    /// inner CPU fallback, which degrades to the 24-hour window and still emits.</param>
    public static async Task<List<FinOpsRecommendation>> GetRecommendationsAsync(NpgsqlDataSource dataSource, int serverId, decimal monthlyCost, int commandTimeoutSeconds, Action<string, Exception>? onCheckFailed = null,
        IReadOnlyCollection<string>? secondaryDatabases = null, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var recommendations = new List<FinOpsRecommendation>();
        var memoryCutoff = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-7), DateTimeKind.Unspecified);

        /* #5633 item 4: the databases the server has now (its newest database_states snapshot; null when unknown, which skips
           nothing). A database dropped since its rows were collected is left out of the database-named rules below; the index
           read (compression) applies the same set at its own read. */
        var currentDatabases = await CurrentDatabaseScope.ReadAsync(dataSource, serverId, logger: logger, cancellationToken: cancellationToken);

        /* #7705: a secondary's load is only its work as a secondary, so rules 2, 3 and 12 give it one informational row in place of the CPU and
           memory right-sizing rows. They take the roles of the utilization read, as the Utilization verdict does (#13432), and this newest
           collected role, set by rule 1, only when that read has no row. */
        var isAgSecondary = false;
        /* #13799: rule 7 gives no row on an edition with nothing to save. Null while unread. */
        string? serverEdition = null;

        // 1. Enterprise feature / license audit (collected server_properties + database_config.is_encrypted).
        try
        {
            DateTime? tdeReadAtUtc = null;
            var facts = await GetEditionFactsAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
            if (facts is { } f)
            {
                isAgSecondary = ProvisioningVerdict.IsSecondaryReplicaRole(f.AgReplicaRole);
                serverEdition = f.Edition;
                var isEnterprise = FinOpsRecommendationFigures.EditionNeedsLicensingAdvice(f.Edition);

                // TDE is only the deciding factor on pre-2019 Enterprise — read the config snapshot just then.
                List<string>? tdeDbNames = null;
                List<string> notCaptured = [];
                var tdeSecondaryOnly = false;
                if (isEnterprise && f.MajorVersion < 15)
                {
                    (var encryption, tdeReadAtUtc) = await ReadDatabaseEncryptionAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
                    var hasCapture = encryption.Count > 0;
                    /* #13610: the captured row of a database created again since is about the dropped one, encrypted or not. */
                    var createdSince = await GetDatabasesCreatedSinceConfigAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
                    encryption.RemoveAll(row => createdSince.Contains(row.DatabaseName));
                    var tdeAllNames = FinOpsRecommendationFigures.SelectTdeDatabaseNames(encryption);
                    /* #5558: a secondary copy's TDE is the primary's to report. When every TDE database here is a secondary copy,
                       "no Enterprise-only features" would be false and the blocker is the primary's, so the audit says nothing
                       (a secondary-role instance keeps its own edition note, which never reads this list). */
                    var tdeHere = AgReplicaScope.WithoutSecondaries(tdeAllNames, secondaryDatabases)
                        .Where(name => !CurrentDatabaseScope.IsDropped(currentDatabases, name)).ToList();
                    if (hasCapture && tdeHere.Count == 0)
                    {
                        notCaptured = FinOpsRecommendationFigures.DatabasesNotCaptured(currentDatabases ?? (IEnumerable<string>)createdSince, encryption,
                            await DarlingDatabaseProtectionReader.ReadExcludedAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken));
                    }

                    tdeDbNames = hasCapture && notCaptured.Count == 0 ? tdeHere : null;
                    tdeSecondaryOnly = tdeAllNames.Count > 0 && tdeHere.Count == 0
                        && !isAgSecondary
                        && tdeAllNames.Exists(name => !CurrentDatabaseScope.IsDropped(currentDatabases, name));
                }

                if (!tdeSecondaryOnly)
                    recommendations.AddRange(
                        FinOpsRecommendationFigures.EditionAudit(
                            f.Edition, f.MajorVersion, f.CpuCount, tdeDbNames, monthlyCost, f.AgReplicaRole, f.IsHadrEnabled,
                            LicensedCores.For(f.CpuCount, f.SocketCount, f.CoresPerSocket, f.VirtualMachineType), notCaptured,
                            StandardEditionFit.For(f.MajorVersion, f.CpuCount, f.SocketCount, f.CoresPerSocket, f.VirtualMachineType, f.BufferPoolMb, f.MaxServerMemoryMb),
                            f.IsDistributedAgForwarder));
            }

            FinOpsRecommendationFigures.NameTdeReadTime(recommendations, tdeReadAtUtc);
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Enterprise features): {ex.Message}");
            onCheckFailed?.Invoke("Enterprise features", ex);
        }

        /* A server enrolled minutes ago holds only the ring-buffer backfill of its first collect ("68 samples over 4 minutes"), which
           is not a day of load, so the CPU right-sizing advice waits until the 24-hour window is watched: its oldest sample inside
           the last 24 hours has to be 23 hours old. Both CPU rows (2 and 12) read that same window and the same P95 the Utilization
           view shows, and speak only when its verdict is OVER_PROVISIONED, so they cannot disagree with it or with each other
           (#5633 item 11, #5644 W18). They never both land in the list: the one that keeps more cores wins. */
        var cpu24HourWatched = false;
        try
        {
            var now = DateTime.UtcNow;
            cpu24HourWatched = FinOpsRecommendationFigures.Cpu24HourWindowWatched(
                await GetOldestCpuSampleAsync(dataSource, serverId, DateTime.SpecifyKind(now.AddHours(-24), DateTimeKind.Unspecified), commandTimeoutSeconds, cancellationToken), now);
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (CPU sample span): {ex.Message}");
            onCheckFailed?.Invoke("CPU right-sizing", ex); // with no span that check gives no advice
        }

        FinOpsRecommendation? computeCpuRow = null;
        int? computeCpuTarget = null;
        FinOpsRecommendation? computeMemoryRow = null;
        int? computeMemoryTarget = null;

        /* #11777: rules 2, 3 and 12 share one utilization read, started by the first rule that asks. Each awaits it inside
           its own try block, so a failed read still reports under all three rule labels. */
        Task<UtilizationEfficiencyDto?>? utilizationRead = null;
        Task<UtilizationEfficiencyDto?> ReadUtilizationAsync() => utilizationRead ??=
            DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
        bool SizedByItsLoad(UtilizationEfficiencyDto? util) => util is null ? !isAgSecondary : !util.IsAgSecondary && !util.ReplicaRoleChanged;

        // 2. CPU right-sizing (collected utilization efficiency).
        try
        {
            var util = await ReadUtilizationAsync();
            computeCpuRow = cpu24HourWatched && SizedByItsLoad(util) ? FinOpsRecommendationFigures.CpuRightSizing(util, monthlyCost) : null;
            if (computeCpuRow != null)
            {
                computeCpuTarget = FinOpsRecommendationFigures.CpuRightSizingTargetCores(util);
                recommendations.Add(computeCpuRow);
            }
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (CPU right-sizing): {ex.Message}");
            onCheckFailed?.Invoke("CPU right-sizing", ex);
        }

        // 3. Memory right-sizing (7-day P95 Total Server Memory vs physical RAM).
        try
        {
            var util = await ReadUtilizationAsync();
            /* No memory advice on an Azure SQL Database (engine_edition 5): its memory comes with its service objective
               and cannot be resized on its own. util.PhysicalMemoryMb is the database's own memory limit there
               (memory_stats, filled from committed_target_kb), not the host's, so the skip is not about a wrong
               denominator: there is nothing to resize. Managed Instance (8) and SQL Server are unchanged. */
            if (SizedByItsLoad(util) && util != null && util.PhysicalMemoryMb > 8192
                && await GetEngineEditionAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken) != CollectorEngineCapability.AzureSqlDatabaseEngineEdition)
            {
                var (p95Mb, sampleCount, window) = await GetMemoryP95Async(dataSource, serverId, memoryCutoff, commandTimeoutSeconds, cancellationToken);

                var memoryRecommendation = FinOpsRecommendationFigures.MemoryRightSizing(util, p95Mb, sampleCount, window, monthlyCost);
                if (memoryRecommendation != null)
                {
                    recommendations.Add(memoryRecommendation);
                    computeMemoryRow = memoryRecommendation;
                    computeMemoryTarget = FinOpsRecommendationFigures.MemoryRightSizingTargetMb(p95Mb);
                }
            }
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Memory right-sizing): {ex.Message}");
            onCheckFailed?.Invoke("Memory right-sizing", ex);
        }

        // 5. Compression candidates (collected index_object_stats snapshot; Lite's check 4 is dropped — Darling
        //    has native Index Analysis, so the sp_IndexCleanup-existence prompt is obsolete).
        try
        {
            var indexes = await DarlingFinOpsIndexAnalysisReader.GetIndexCleanupInputsAsync(dataSource, serverId, commandTimeoutSeconds, logger, cancellationToken);
            var rec = FinOpsRecommendationFigures.Compression(
                indexes.Where(i => !AgReplicaScope.IsSkipped(secondaryDatabases, i.DatabaseName)));
            if (rec != null)
            {
                recommendations.Add(rec);
            }
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Compression): {ex.Message}");
            onCheckFailed?.Invoke("Compression", ex);
        }

        // 6. Dormant database detection with cost impact (collected idle DBs + database sizes).
        try
        {
            /* "No query activity in 7 days" is only true once each of the last 7 UTC days holds a query-stats sample: a server
               enrolled hours ago, or one that was not collected for a stretch, has not been watched long enough to call any
               database idle. */
            var idleDbs = (await DarlingFinOpsOptimizationReader.GetIdleDatabaseReadAsync(
                dataSource, serverId, DateTime.UtcNow.AddDays(-7), commandTimeoutSeconds, cancellationToken)).Rows
                .Where(d => !AgReplicaScope.IsSkipped(secondaryDatabases, d.DatabaseName)
                    && !CurrentDatabaseScope.IsDropped(currentDatabases, d.DatabaseName)).ToList();
            if (idleDbs.Count > 0)
            {
                var allocatedTotalMb = 0m;
                if (monthlyCost > 0)
                {
                    var totalMb = (await FinOpsUtilizationFigures.GetLatestStorageTotalsAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken))?.AllocatedMb ?? 0m;
                    if (totalMb > 0)
                        allocatedTotalMb = totalMb;
                }

                var dormantRecommendation = FinOpsRecommendationFigures.Dormant(
                    idleDbs.Select(d => (d.DatabaseName, d.TotalSizeMb)).ToList(), allocatedTotalMb, monthlyCost);
                if (dormantRecommendation != null)
                    recommendations.Add(dormantRecommendation);
            }
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Dormant databases): {ex.Message}");
            onCheckFailed?.Invoke("Dormant databases", ex);
        }

        // 7. Dev/test workload detection (collected database name list).
        try
        {
            var devDbs = FinOpsRecommendationFigures.MatchDevTestDatabases(
                (await GetDatabaseEncryptionFactsAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken))
                    .Select(r => r.DatabaseName).Where(name => !AgReplicaScope.IsSkipped(secondaryDatabases, name)
                        && !CurrentDatabaseScope.IsDropped(currentDatabases, name)));
            var devTestRecommendation = FinOpsRecommendationFigures.DevTest(devDbs, serverEdition);
            if (devTestRecommendation != null)
                recommendations.Add(devTestRecommendation);
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Dev/test detection): {ex.Message}");
            onCheckFailed?.Invoke("Dev/test detection", ex);
        }

        // 11. Maintenance window efficiency — jobs running long (collected running_jobs).
        try
        {
            foreach (var run in await GetMaintenanceJobRunsAsync(dataSource, serverId, memoryCutoff, commandTimeoutSeconds, cancellationToken))
                recommendations.Add(FinOpsRecommendationFigures.MaintenanceJob(run));
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Maintenance window): {ex.Message}");
            onCheckFailed?.Invoke("Maintenance window", ex);
        }

        // 12. VM right-sizing — prescriptive core/memory targets (collected 7-day P95 CPU + memory).
        try
        {
            var vmUtil = await ReadUtilizationAsync();
            if (vmUtil is { ReplicaRoleChanged: true })
            {
                recommendations.Add(FinOpsRecommendationFigures.RoleChangedSizing());
            }
            else if (!SizedByItsLoad(vmUtil))
            {
                recommendations.AddRange(FinOpsRecommendationFigures.VmRightSizing(0m, "", 0, 0, 0, 0, "", monthlyCost, includeCpuRow: false, isAgSecondary: true));
            }
            /* No VM to resize on Azure SQL Database (its cores and memory come with its service objective),
               and no advice from a window with no CPU sample (its P95 of 0 is not a measurement). */
            else if (vmUtil != null && FinOpsUtilizationFigures.HasCpuSample(vmUtil)
                && await GetEngineEditionAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken) != CollectorEngineCapability.AzureSqlDatabaseEngineEdition)
            {
                /* The CPU row reads the Utilization view's own window and P95 (the last 24 hours), not a 7-day P95 of its own: two
                   windows gave two P95s and two verdicts for one server (16.0% beside 7.0%, #5633 item 11). The memory row below
                   keeps its 7-day window; it has no Utilization verdict to agree with. */
                decimal p95Cpu24h = vmUtil.P95CpuPct;
                var cpuWindow = "the last 24 hours";
                int cpuCount = vmUtil.CpuCount;
                int physMb = vmUtil.PhysicalMemoryMb;

                var (p95MemMb, memSampleCount, memWindow) = await GetMemoryP95Async(dataSource, serverId, memoryCutoff, commandTimeoutSeconds, cancellationToken);

                /* One CPU right-sizing row per server: rule 2 may already have added its row, and this one then takes its place
                   only when it keeps more cores. */
                var vmCpuTarget = FinOpsRecommendationFigures.CpuVerdictAllowsDownsizing(vmUtil)
                    ? FinOpsRecommendationFigures.VmCpuTargetCores(p95Cpu24h, cpuCount) : null;
                var vmCpuRowWins = cpu24HourWatched && vmCpuTarget is int vmTarget && FinOpsRecommendationFigures.PrescriptiveCpuRowWins(computeCpuTarget, vmTarget);
                if (vmCpuRowWins && computeCpuRow != null)
                    recommendations.Remove(computeCpuRow);

                /* One memory right-sizing row per server, by the same rule. */
                var vmMemoryRowWins = FinOpsRecommendationFigures.VmMemoryTargetMb(physMb, p95MemMb, memSampleCount) is int vmMemoryTarget
                    && FinOpsRecommendationFigures.PrescriptiveMemoryRowWins(computeMemoryTarget, vmMemoryTarget);
                if (vmMemoryRowWins && computeMemoryRow != null)
                    recommendations.Remove(computeMemoryRow);

                foreach (var vmRecommendation in FinOpsRecommendationFigures.VmRightSizing(
                    p95Cpu24h, cpuWindow, cpuCount, physMb, p95MemMb, memSampleCount, memWindow, monthlyCost, includeCpuRow: vmCpuRowWins,
                    includeMemoryRow: vmMemoryRowWins))
                    recommendations.Add(vmRecommendation);
            }
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (VM right-sizing): {ex.Message}");
            onCheckFailed?.Invoke("VM right-sizing", ex);
        }

        // 13. Storage tier optimization — databases with low I/O latency (collected file_io_stats).
        try
        {
            var storageRows = await GetStorageTierIoAsync(dataSource, serverId, memoryCutoff, commandTimeoutSeconds, cancellationToken);

            var storageRecommendation = FinOpsRecommendationFigures.StorageTier(
                storageRows.Where(r => !CurrentDatabaseScope.IsDropped(currentDatabases, r.DatabaseName)));
            if (storageRecommendation != null)
                recommendations.Add(storageRecommendation);
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Storage tier): {ex.Message}");
            onCheckFailed?.Invoke("Storage tier", ex);
        }

        // 14. Reserved capacity candidates — stable CPU utilization (collected cpu_utilization_stats).
        try
        {
            if (await GetReservedCapacityAsync(dataSource, serverId, memoryCutoff, commandTimeoutSeconds, cancellationToken) is { } reserved)
            {
                var reservedRecommendation = FinOpsRecommendationFigures.ReservedCapacity(reserved.AvgCpuPct, reserved.StddevCpuPct);
                if (reservedRecommendation != null)
                    recommendations.Add(reservedRecommendation);
            }
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"Recommendation check failed (Reserved capacity): {ex.Message}");
            onCheckFailed?.Invoke("Reserved capacity", ex);
        }

        return FinOpsRecommendationFigures.Ordered(recommendations);
    }
}
