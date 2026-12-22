/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One sample hour of a server's CPU, combined from every <see cref="CpuHourlyRollup"/> row holding part of it (#10530).</summary>
/// <param name="ServerId">The server.</param>
/// <param name="SampleHourUtc">The UTC hour the minutes measure.</param>
/// <param name="SampleCount">The rows stored for the hour.</param>
/// <param name="MeanCpu">The mean CPU percent over the hour's rows.</param>
/// <param name="MaxCpu">The highest CPU percent of the hour.</param>
/// <param name="P95Cpu">The hour's p95 from the combined histogram: exact for SQL Server, the whole percent at or below
/// exact for PostgreSQL. Null when the histogram is empty or NULL.</param>
/// <param name="OverCounted">More rows than the engine writes (<see cref="CpuHourlyRollup.MaxRowsPerSampleHourFor"/>), so
/// a sample is counted twice above. Flagged, never trimmed.</param>
/// <param name="CpuCount">The server's own CPU count for the hour (<see cref="ServerHardwareScope.OwnCpuCount"/>). Null
/// before the first stored row, for Azure SQL Database without vCores, and always for PostgreSQL.</param>
/// <param name="MeanCoresUsed">Mean CPU percent times CPU count over 100. Null when the count is.</param>
/// <param name="P95CoresUsed">The same from the p95. Null when the count or p95 is.</param>
/// <param name="OtherSampleCount">SQL Server rows carrying an other-process value. Zero for PostgreSQL and for Azure SQL
/// Database, whose collector writes a literal 0.</param>
/// <param name="MeanOtherCpu">The mean other-process percent over those rows, null when none.</param>
/// <param name="MaxOtherCpu">The highest other-process percent, null when none.</param>
public sealed record CpuHourlyRollupHour(
    int ServerId,
    DateTime SampleHourUtc,
    long SampleCount,
    double MeanCpu,
    double MaxCpu,
    double? P95Cpu,
    bool OverCounted,
    int? CpuCount,
    double? MeanCoresUsed,
    double? P95CoresUsed,
    long OtherSampleCount,
    double? MeanOtherCpu,
    double? MaxOtherCpu);

/// <summary>
/// The read side of <see cref="CpuHourlyRollup"/> (#10530): one server's sample hours in <c>[from, to)</c>, combined
/// across rollup rows (counts add, maxima max, histograms add by slot).
/// <para>The engine edition is the newest one a <c>server_properties</c> snapshot names, skipping NULLs, else the newest
/// older one (<see cref="SqlServerOlderEngineSql"/>, the engine only, never its CPU count). With none, the server is
/// not an Azure SQL Database. Each hour's CPU count is the newest collected before it ends
/// (<see cref="ServerHardwareScope.OwnCpuCount"/>), looking back 396 days.</para>
/// <para>The lower bound on <c>bucket</c>, the chunk column, lets TimescaleDB exclude older chunks, with an hour of
/// margin for stamp skew. No upper bound: a sample can be collected hours after its minute.</para>
/// </summary>
public static class CpuHourlyRollupReader
{
    /// <summary>The SQL Server read: the rollup rows of the window by sample hour.</summary>
    internal const string SqlServerSql = """
        SELECT r.sample_hour, r.sample_count, r.cpu_sum, r.cpu_max, r.cpu_histogram,
               r.other_sample_count, r.other_cpu_sum, r.other_cpu_max
        FROM collect.cpu_utilization_hourly AS r
        WHERE r.server_id = $1
        AND   r.sample_hour >= $2
        AND   r.sample_hour < $3
        AND   r.bucket >= date_trunc('hour', $2) - interval '1 hour'
        ORDER BY r.sample_hour
        """;

    /// <summary>The snapshots that give a SQL Server window its CPU counts: the newest <c>server_properties</c> row at or before the
    /// window start, then every row inside the window, oldest first. One index descent and one range scan, whatever the window's length.</summary>
    internal const string SqlServerCpuCountSql = """
        SELECT p.collection_time, p.engine_edition, p.cpu_count, p.vcore_count
        FROM (
            SELECT s.collection_time, s.engine_edition, s.cpu_count, s.vcore_count
            FROM collect.server_properties AS s
            WHERE s.server_id = $1
            AND   s.collection_time <= $2
            ORDER BY s.collection_time DESC
            LIMIT 1
        ) AS p
        UNION ALL
        SELECT s.collection_time, s.engine_edition, s.cpu_count, s.vcore_count
        FROM collect.server_properties AS s
        WHERE s.server_id = $1
        AND   s.collection_time > $2
        AND   s.collection_time < $3
        ORDER BY 1
        """;

    /// <summary>The engine for a SQL Server window whose snapshots name none: the newest <c>server_properties</c> row at or before the
    /// window start that names an engine. Run only when the snapshots hold no engine, so a read whose snapshots name one costs nothing
    /// more. A descent of <c>idx_server_properties_time (server_id, collection_time)</c> that stops at the first row naming an engine.</summary>
    internal const string SqlServerOlderEngineSql = """
        SELECT s.engine_edition
        FROM collect.server_properties AS s
        WHERE s.server_id = $1
        AND   s.collection_time <= $2
        AND   s.engine_edition IS NOT NULL
        ORDER BY s.collection_time DESC
        LIMIT 1
        """;

    /// <summary>The PostgreSQL read: the rollup rows of the window by sample hour. No CPU count is collected for a PostgreSQL target.</summary>
    internal const string PostgresSql = """
        SELECT r.sample_hour, r.sample_count, r.cpu_sum, r.cpu_max, r.cpu_histogram,
               0::bigint AS other_sample_count, NULL::double precision AS other_cpu_sum, NULL::double precision AS other_cpu_max
        FROM collect.pg_cpu_utilization_hourly AS r
        WHERE r.server_id = $1
        AND   r.sample_hour >= $2
        AND   r.sample_hour < $3
        AND   r.bucket >= date_trunc('hour', $2) - interval '1 hour'
        ORDER BY r.sample_hour
        """;

    /// <summary>One SQL Server's sample hours in <c>[fromUtc, toUtc)</c>, oldest first.</summary>
    public static Task<IReadOnlyList<CpuHourlyRollupHour>> ReadSqlServerAsync(
        NpgsqlConnection connection, int serverId, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
        => ReadAsync(connection, SqlServerSql, withCpuCount: true, serverId, fromUtc, toUtc, cancellationToken);

    /// <summary>One PostgreSQL target's sample hours in <c>[fromUtc, toUtc)</c>, oldest first.</summary>
    public static Task<IReadOnlyList<CpuHourlyRollupHour>> ReadPostgresAsync(
        NpgsqlConnection connection, int serverId, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
        => ReadAsync(connection, PostgresSql, withCpuCount: false, serverId, fromUtc, toUtc, cancellationToken);

    private sealed class Pieces
    {
        public long Count;
        public double Sum;
        public double Max = double.MinValue;
        public readonly long[] Histogram = new long[CpuHourlyRollup.HistogramSlots];
        public long OtherCount;
        public double OtherSum;
        public double? OtherMax;
    }

    private static async Task<IReadOnlyList<CpuHourlyRollupHour>> ReadAsync(
        NpgsqlConnection connection, string sql, bool withCpuCount, int serverId, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        var hours = new SortedDictionary<DateTime, Pieces>();
        await using (var command = new NpgsqlCommand(sql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(toUtc, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var hour = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
                if (!hours.TryGetValue(hour, out var pieces))
                {
                    pieces = new Pieces();
                    hours.Add(hour, pieces);
                }

                pieces.Count += Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
                pieces.Sum += Convert.ToDouble(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture);
                pieces.Max = Math.Max(pieces.Max, Convert.ToDouble(reader.GetValue(3), System.Globalization.CultureInfo.InvariantCulture));
                if (!reader.IsDBNull(4))
                {
                    var histogram = reader.GetFieldValue<int[]>(4);
                    for (var slot = 0; slot < histogram.Length && slot < pieces.Histogram.Length; slot++)
                    {
                        pieces.Histogram[slot] += histogram[slot];
                    }
                }

                pieces.OtherCount += Convert.ToInt64(reader.GetValue(5), System.Globalization.CultureInfo.InvariantCulture);
                if (!reader.IsDBNull(6))
                {
                    pieces.OtherSum += Convert.ToDouble(reader.GetValue(6), System.Globalization.CultureInfo.InvariantCulture);
                }

                if (!reader.IsDBNull(7))
                {
                    var otherMax = Convert.ToDouble(reader.GetValue(7), System.Globalization.CultureInfo.InvariantCulture);
                    pieces.OtherMax = pieces.OtherMax is double known ? Math.Max(known, otherMax) : otherMax;
                }
            }
        }

        var snapshots = withCpuCount && hours.Count > 0
            ? await ReadCpuCountSnapshotsAsync(connection, serverId, fromUtc, toUtc, cancellationToken)
            : Array.Empty<CpuCountSnapshot>();

        /* A server's engine does not change between snapshots, while its CPU count can, and a snapshot can record no engine
           (engine_edition NULL). So the engine is the newest one a snapshot names, carried across every snapshot that names none, and an
           hour before the first snapshot that names one reads that engine backward. Only the engine is read backward. When the snapshots
           name none, the newest older stored row that names an engine gives it, its engine only. When no stored row collected before
           the window end names an engine, the engine stays unknown and the hour reads as not an Azure SQL Database: the 60-row bound, the
           other-process CPU as measured, and the stored cpu_count. */
        int? engineEdition = null;
        foreach (var snapshot in snapshots)
        {
            if (snapshot.EngineEdition is int named)
            {
                engineEdition = named;
                break;
            }
        }

        if (engineEdition is null && snapshots.Count > 0)
        {
            engineEdition = await ReadOlderEngineEditionAsync(connection, serverId, fromUtc, cancellationToken);
        }

        var result = new List<CpuHourlyRollupHour>(hours.Count);
        var next = 0;
        int? cpuCount = null;
        foreach (var (hour, pieces) in hours)
        {
            /* Carry forward: the hour takes the newest snapshot collected before it ends, its CPU count resolved through the carried engine,
               so a snapshot that records no engine on an Azure SQL Database still counts the vCores. */
            while (next < snapshots.Count && snapshots[next].CollectedUtc < hour.AddHours(1))
            {
                engineEdition = snapshots[next].EngineEdition ?? engineEdition;
                cpuCount = ServerHardwareScope.OwnCpuCount(engineEdition, snapshots[next].CpuCount, snapshots[next].VcoreCount);
                next++;
            }

            /* Azure SQL Database's collector reads sys.dm_db_resource_stats and writes other_process_cpu_utilization as a literal 0, so
               its other-process value is not measured and reads as none. */
            var otherMeasured = !ServerHardwareScope.HardwareIsTheHosts(engineEdition);
            var mean = pieces.Sum / pieces.Count;
            var p95 = PercentileDisc(pieces.Histogram, 0.95);
            result.Add(new CpuHourlyRollupHour(
                serverId,
                hour,
                pieces.Count,
                mean,
                pieces.Max,
                p95,
                pieces.Count > CpuHourlyRollup.MaxRowsPerSampleHourFor(engineEdition),
                cpuCount,
                cpuCount is int cores ? mean * cores / 100.0 : null,
                cpuCount is int cores95 && p95 is double p95Value ? p95Value * cores95 / 100.0 : null,
                otherMeasured ? pieces.OtherCount : 0,
                otherMeasured && pieces.OtherCount > 0 ? pieces.OtherSum / pieces.OtherCount : null,
                otherMeasured ? pieces.OtherMax : null));
        }

        return result;
    }

    /// <summary>One <c>server_properties</c> snapshot as stored. The hour loop resolves its CPU count through
    /// <see cref="ServerHardwareScope.OwnCpuCount"/> with the server's carried engine, not this row's own engine edition, which can be NULL:
    /// the vCores on Azure SQL Database (null for a DTU objective or an elastic pool, which expose none), the stored CPU count everywhere else.</summary>
    private readonly record struct CpuCountSnapshot(DateTime CollectedUtc, int? EngineEdition, int? CpuCount, int? VcoreCount);

    /// <summary>The window's <c>server_properties</c> snapshots, oldest first.</summary>
    private static async Task<IReadOnlyList<CpuCountSnapshot>> ReadCpuCountSnapshotsAsync(
        NpgsqlConnection connection, int serverId, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        var snapshots = new List<CpuCountSnapshot>();
        await using var command = new NpgsqlCommand(SqlServerCpuCountSql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(toUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            snapshots.Add(new CpuCountSnapshot(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                NullableInt(reader, 1),
                NullableInt(reader, 2),
                NullableInt(reader, 3)));
        }

        return snapshots;
    }

    /// <summary>The newest engine edition a <c>server_properties</c> row at or before the window start names, null when none does.</summary>
    private static async Task<int?> ReadOlderEngineEditionAsync(
        NpgsqlConnection connection, int serverId, DateTime fromUtc, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(SqlServerOlderEngineSql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is null or DBNull ? null : Convert.ToInt32(value, System.Globalization.CultureInfo.InvariantCulture);
    }

    private static int? NullableInt(NpgsqlDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : Convert.ToInt32(reader.GetValue(ordinal), System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// <c>percentile_disc(fraction)</c> over the values a <see cref="CpuHourlyRollup"/> histogram counts: the value at 1-based position
    /// <c>ceil(fraction * n)</c> (at least 1), the position rule PostgreSQL uses. Slot k (0-based) holds the values whose
    /// <c>width_bucket(value, 0, 128, 128)</c> is k, so slots 1 to 128 are the whole value k - 1, slot 0 reads as 0 and slot 129 as 128.
    /// Null when the histogram counts no value.
    /// </summary>
    public static double? PercentileDisc(IReadOnlyList<long> histogram, double fraction)
    {
        long total = 0;
        foreach (var count in histogram)
        {
            total += count;
        }

        if (total == 0)
        {
            return null;
        }

        var position = Math.Max(1L, (long)Math.Ceiling(fraction * total));
        long seen = 0;
        for (var slot = 0; slot < histogram.Count; slot++)
        {
            seen += histogram[slot];
            if (seen >= position)
            {
                return Math.Max(slot - 1, 0);
            }
        }

        return CpuHourlyRollup.HistogramBuckets;
    }
}
