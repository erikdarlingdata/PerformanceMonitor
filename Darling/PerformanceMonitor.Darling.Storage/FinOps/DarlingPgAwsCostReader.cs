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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// Reads what the Aurora and RDS cost rules need (<see cref="PgAwsCostFigures"/>), one aggregated read per table. Every read is
/// bounded by <c>server_id</c> and <c>collection_time</c>, so old chunks are excluded.
/// </summary>
public static class DarlingPgAwsCostReader
{
    /* The newest snapshot's members, each with the newest role or class change and the newest capacity range change (a NULL is not a change).
       'instance' beside 'writer' or 'reader' is the same member without its cluster's description, so only roles of one kind are compared. */
    public const string MembersSql = """
WITH m AS (
    SELECT collection_time, item_id, role, instance_class, storage_type, min_acu, max_acu
    FROM collect.pg_instance_cluster
    WHERE server_id = $1 AND row_kind = 'member' AND collection_time >= $2),
roles AS (
    SELECT collection_time, role <> lag(role) OVER (PARTITION BY item_id, role IN ('writer', 'reader') ORDER BY collection_time) AS changed
    FROM m),
classes AS (
    SELECT collection_time, instance_class <> lag(instance_class) OVER (PARTITION BY item_id ORDER BY collection_time) AS changed
    FROM m
    WHERE instance_class IS NOT NULL),
ranges AS (
    SELECT collection_time, (min_acu, max_acu) <> lag((min_acu, max_acu)) OVER (PARTITION BY item_id ORDER BY collection_time) AS changed
    FROM m
    WHERE min_acu IS NOT NULL AND max_acu IS NOT NULL)
SELECT item_id, role, instance_class, storage_type, min_acu, max_acu,
    GREATEST((SELECT max(collection_time) FROM roles WHERE changed), (SELECT max(collection_time) FROM classes WHERE changed)) AS changed_at,
    (SELECT max(collection_time) FROM ranges WHERE changed) AS range_changed_at
FROM m
WHERE collection_time = (SELECT max(collection_time) FROM m)
ORDER BY item_id
""";

    /* Whether the target is a cluster endpoint: only that one stores signals under the cluster's own name, and the volume metrics.
       A cluster can share its member's name. $2 = the 30-day floor, $3 = the only member. */
    public const string ClusterSignalsSql = """
SELECT EXISTS (
    SELECT 1
    FROM collect.pg_instance_metrics
    WHERE server_id = $1 AND collection_time >= $2 AND (source_id <> $3 OR metric_name = 'VolumeReadIOPs'))
""";

    /* $2 = the 30-day floor or the newest change, $3 = the 7-day window start, $4 = the minimum ACU. */
    public const string CpuSql = """
WITH s AS (
    SELECT sample_time, cpu_percent, acu_utilization_percent, serverless_capacity_acu,
        (memory_free_bytes + memory_cached_bytes)::double precision / NULLIF(memory_total_bytes, 0) AS reclaimable
    FROM collect.pg_cpu_utilization
    WHERE server_id = $1 AND collection_time >= $2 AND sample_time >= $2)
SELECT
    (SELECT min(sample_time) FROM s),
    count(cpu_percent),
    percentile_cont(0.95) WITHIN GROUP (ORDER BY cpu_percent),
    percentile_cont(0.05) WITHIN GROUP (ORDER BY reclaimable),
    count(serverless_capacity_acu),
    count(*) FILTER (WHERE acu_utilization_percent >= 95),
    count(*) FILTER (WHERE serverless_capacity_acu <= $4 * 1.05),
    percentile_cont(0.95) WITHIN GROUP (ORDER BY cpu_percent) FILTER (WHERE serverless_capacity_acu <= $4 * 1.05),
    percentile_cont(0.10) WITHIN GROUP (ORDER BY serverless_capacity_acu),
    count(acu_utilization_percent)
FROM s
WHERE sample_time > $3
""";

    /* One row for the billed I/O (both volume metrics in a period), then one per reader metric.
       $2 = the 30-day floor, $3 = the 7-day window start, $4 = the 30-day floor or the newest change. */
    public const string MetricsSql = """
WITH m AS (
    SELECT source_id, metric_name, metric_time, metric_value
    FROM collect.pg_instance_metrics
    WHERE server_id = $1 AND collection_time >= $2 AND metric_time >= $2
      AND metric_name IN ('VolumeReadIOPs', 'VolumeWriteIOPs', 'DatabaseConnections', 'CPUUtilization')),
io AS (
    SELECT metric_time, sum(metric_value) AS operations
    FROM m
    WHERE metric_name IN ('VolumeReadIOPs', 'VolumeWriteIOPs')
    GROUP BY source_id, metric_time
    HAVING count(DISTINCT metric_name) = 2)
SELECT NULL::text AS source_id, 'io' AS metric_name, min(metric_time), count(*), sum(operations)
FROM io
UNION ALL
SELECT source_id, metric_name, min(metric_time), count(*) FILTER (WHERE metric_time > $3), max(metric_value) FILTER (WHERE metric_time > $3)
FROM m
WHERE metric_name IN ('DatabaseConnections', 'CPUUtilization') AND metric_time >= $4
GROUP BY source_id, metric_name
""";

    private sealed record Member(string Id, string? Role, string? Class, string? StorageType, double? MinAcu, double? MaxAcu, DateTime? ChangedAt, DateTime? RangeChangedAt);

    /// <summary>
    /// The checks for an Aurora or RDS PostgreSQL target, or null for every other target. The service and the Viewer both decide here.
    /// </summary>
    public static async Task<(PgAwsCostAnswer Answer, decimal Monthly)?> ReadIfAwsAsync(
        NpgsqlDataSource dataSource, int serverId, string serverName, string? engineKind, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (!MonitoredEngineKind.IsPostgres(engineKind) || MonitoredEngineKind.IsAzurePostgres(engineKind) || MonitoredEngineKind.IsGooglePostgres(engineKind))
        {
            return null;
        }

        /* Whether a postgres target is on RDS is not stored, so a recent run of the RDS-only collector says so. */
        var now = DateTime.UtcNow;
        if (CollectorEngineCapability.RdsEndpointGapMessage(serverName, engineKind, RdsOnlyCollector,
                await RanRecentlyAsync(dataSource, serverId, now, commandTimeoutSeconds, cancellationToken)) is not null)
        {
            return null;
        }

        var monthly = await FinOpsUtilizationFigures.GetMonthlyCostUsdAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
        var answer = await ReadAsync(
            dataSource, serverId, MonitoredEngineKind.IsAurora(engineKind), monthly, now,
            await CpuPreconditionAsync(dataSource, serverId, serverName, commandTimeoutSeconds, cancellationToken), commandTimeoutSeconds, cancellationToken);
        return (answer, monthly);
    }

    private const string RdsOnlyCollector = "pg_instance_cluster";

    /// <summary>A failed probe counts as a run, so it makes no claim.</summary>
    private static async Task<bool> RanRecentlyAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime now, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = dataSource.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM collection_log WHERE server_id = $1 AND collector_name = $4 AND collection_time >= $2 AND collection_time <= $3)");
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter { Value = DateTime.SpecifyKind(now - CollectorEngineCapability.RdsEndpointRunLookback, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp });
            command.Parameters.Add(new NpgsqlParameter { Value = DateTime.SpecifyKind(now, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = RdsOnlyCollector });
            return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return true;
        }
    }

    /// <summary>The message the CPU collector's last run stored (Performance Insights off, a refused call), or null.</summary>
    private static async Task<string?> CpuPreconditionAsync(
        NpgsqlDataSource dataSource, int serverId, string serverName, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        const string collector = "pg_cpu_utilization";
        try
        {
            await using var command = dataSource.CreateCommand(CollectorOutcomeStatements.LatestCollectorOutcomeSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collector });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            return CollectorRuntimePrecondition.CollectionOutcomeMessage(
                serverName, collector,
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <param name="aurora">True for Aurora. RDS has no billed I/O check, and only RDS counts low free memory.</param>
    /// <param name="cpuPrecondition">Why Performance Insights has no data for this server, or null.</param>
    public static async Task<PgAwsCostAnswer> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, bool aurora, decimal monthly, DateTime nowUtc, string? cpuPrecondition,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified);
        var floor = now.AddDays(-PgAwsCostFigures.IoWindowDays);
        var windowStart = now.AddDays(-PgAwsCostFigures.WindowDays);
        var checks = new List<PgAwsCostCheck>();
        var rows = new List<FinOpsRecommendation>();

        var members = new List<Member>();
        await using (var command = Command(dataSource, MembersSql, commandTimeoutSeconds, serverId, floor))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                members.Add(new Member(reader.GetString(0), Text(reader, 1), Text(reader, 2), Text(reader, 3), Number(reader, 4), Number(reader, 5),
                    reader.IsDBNull(6) ? null : reader.GetDateTime(6), reader.IsDBNull(7) ? null : reader.GetDateTime(7)));
            }
        }

        if (members.Count == 0)
        {
            checks.Add(PgAwsCostFigures.Check(PgAwsCostFigures.ClassCheck, PgAwsCostFigures.Unavailable,
                "No instance description is stored, so there is no answer.", 0, null));
            return new PgAwsCostAnswer(checks, rows);
        }

        var cluster = members.Any(m => m.Role is "writer" or "reader");

        /* A cluster member added by its own endpoint has a cluster role and no cluster signals (#14314). */
        if (cluster && members.Count == 1)
        {
            await using var command = Command(dataSource, ClusterSignalsSql, commandTimeoutSeconds, serverId, floor);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = members[0].Id });
            cluster = await command.ExecuteScalarAsync(cancellationToken) is true;
        }

        var instance = cluster ? members.FirstOrDefault(m => m.Role == "writer") : members[0];
        var readerIds = members.Where(m => cluster && m.Role == "reader").Select(m => m.Id).ToList();
        var restart = members[0].ChangedAt is DateTime changed && changed > floor ? changed : floor;

        var io = new PgAwsIoFacts(0, 0, 0);
        var readerRows = new Dictionary<(string Source, string Metric), (DateTime First, long Count, double? Max)>();
        if (cluster && (aurora || readerIds.Count > 0))
        {
            await using var command = Command(dataSource, MetricsSql, commandTimeoutSeconds, serverId, floor, windowStart, restart);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(2))
                {
                    continue;
                }

                var first = reader.GetDateTime(2);
                if (reader.IsDBNull(0))
                {
                    io = new PgAwsIoFacts((now - first).TotalDays, reader.GetInt64(3), Number(reader, 4) ?? 0);
                }
                else
                {
                    readerRows[(reader.GetString(0), reader.GetString(1))] = (first, reader.GetInt64(3), Number(reader, 4));
                }
            }
        }

        if (cluster && aurora)
        {
            checks.Add(PgAwsCostFigures.Io(io, instance?.StorageType, monthly));
        }
        else if (aurora)
        {
            checks.Add(PgAwsCostFigures.Check(PgAwsCostFigures.IoCheck, PgAwsCostFigures.Unavailable, PgAwsCostFigures.NeedsClusterText, 0, null));
        }

        if (instance?.Class is not string instanceClass)
        {
            checks.Add(PgAwsCostFigures.Check(PgAwsCostFigures.ClassCheck, PgAwsCostFigures.Unavailable,
                "The instance class is not stored, so there is no answer.", 0, null));
        }
        else
        {
            var serverless = instanceClass == PgAwsCostFigures.ServerlessClass;

            /* acu_utilization_percent is a share of the maximum at that time, so minutes from another range do not count. */
            var cpuStart = serverless && instance.RangeChangedAt is DateTime ranged && ranged > restart ? ranged : restart;
            var cpu = await ReadCpuAsync(dataSource, serverId, now, cpuStart, windowStart, instance.MinAcu, commandTimeoutSeconds, cancellationToken);
            PgAwsCostCheck check;
            if (serverless)
            {
                (check, var found) = PgAwsCostFigures.Serverless(cpu, instance.MinAcu, instance.MaxAcu);
                rows.AddRange(found);
            }
            else
            {
                (check, var row) = PgAwsCostFigures.InstanceSize(cpu, instance.Id, instanceClass, aurora);
                if (row != null) rows.Add(row);
            }

            checks.Add(cpuPrecondition != null && check.Status == PgAwsCostFigures.Unavailable
                ? check with { Status = PgAwsCostFigures.Precondition, Message = cpuPrecondition }
                : check);
        }

        if (cluster && readerIds.Count > 0)
        {
            var facts = readerIds.Select(id =>
            {
                var hasConnections = readerRows.TryGetValue((id, "DatabaseConnections"), out var connections);
                var hasCpu = readerRows.TryGetValue((id, "CPUUtilization"), out var load);
                if (!hasConnections || !hasCpu)
                {
                    return new PgAwsReaderFacts(id, 0, 0, null, null);
                }

                var first = connections.First > load.First ? connections.First : load.First;
                return new PgAwsReaderFacts(id, (now - first).TotalDays, Math.Min(connections.Count, load.Count), connections.Max, load.Max);
            }).ToList();

            var (check, found) = PgAwsCostFigures.Readers(facts, aurora);
            checks.Add(check);
            rows.AddRange(found);
        }
        else if (!cluster && aurora)
        {
            checks.Add(PgAwsCostFigures.Check(PgAwsCostFigures.ReadersCheck, PgAwsCostFigures.Unavailable, PgAwsCostFigures.NeedsClusterText, 0, null));
        }

        var ordered = rows.OrderBy(r => r.Severity == "High" ? 0 : r.Severity == "Medium" ? 1 : 2).ToList();
        return new PgAwsCostAnswer(checks, ordered);
    }

    private static async Task<PgAwsCpuFacts> ReadCpuAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime now, DateTime restart, DateTime windowStart, double? minAcu,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = Command(dataSource, CpuSql, commandTimeoutSeconds, serverId, restart, windowStart);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = minAcu is double m ? m : DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        var storedDays = reader.IsDBNull(0) ? 0 : (now - reader.GetDateTime(0)).TotalDays;
        return new PgAwsCpuFacts(
            storedDays, reader.GetInt64(1), Number(reader, 2), Number(reader, 3),
            reader.GetInt64(4), reader.GetInt64(5), reader.GetInt64(6), Number(reader, 7), Number(reader, 8), reader.GetInt64(9));
    }

    private static NpgsqlCommand Command(NpgsqlDataSource dataSource, string sql, int timeoutSeconds, int serverId, params DateTime[] times)
    {
        var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        foreach (var time in times)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = time });
        }

        return command;
    }

    private static string? Text(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static double? Number(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : Convert.ToDouble(reader.GetValue(ordinal));
}
