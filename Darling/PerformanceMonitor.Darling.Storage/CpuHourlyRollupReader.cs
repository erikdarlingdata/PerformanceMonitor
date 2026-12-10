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

/// <summary>One sample hour of a server's CPU, combined from every <see cref="CpuHourlyRollup"/> row that holds a piece of it (#10530).</summary>
/// <param name="ServerId">The server.</param>
/// <param name="SampleHourUtc">The UTC hour the minutes measure.</param>
/// <param name="SampleCount">The rows stored for the hour, one per sampled minute unless a minute is stored twice.</param>
/// <param name="MeanCpu">The mean CPU percent over the hour's rows.</param>
/// <param name="MaxCpu">The highest CPU percent of the hour.</param>
/// <param name="P95Cpu">The hour's p95 CPU percent, <c>percentile_disc(0.95)</c> over the hour's rows, read from the combined histogram:
/// exact for SQL Server's whole percents, the whole percent at or below the exact value for PostgreSQL's fractional ones. Null when the
/// hour's histogram is empty or NULL.</param>
/// <param name="OverCounted">The hour holds more rows than its engine writes in an hour (<see cref="CpuHourlyRollup.MaxRowsPerSampleHourFor"/>),
/// so at least one sample is stored twice and counted twice in every value above. Flagged, never trimmed.</param>
/// <param name="CpuCount">The server's CPU count for the hour, from the newest <c>server_properties</c> row collected before the hour ends,
/// through <see cref="ServerHardwareScope.OwnCpuCount"/> with the server's engine edition carried across rows that record none, or taken from
/// an older stored row when no row the read holds names one. The stored cpu_count when no stored row collected before the window end names
/// an engine. Null before the server's first stored row, null for an Azure SQL Database without vCores, and always null for PostgreSQL,
/// which collects no CPU count.</param>
/// <param name="MeanCoresUsed">CPU percent times the hour's CPU count over 100, from the mean. Null when the CPU count is.</param>
/// <param name="P95CoresUsed">The same from the p95. Null when the CPU count or the p95 is.</param>
/// <param name="OtherSampleCount">The SQL Server rows of the hour carrying an other-process CPU value. Zero for PostgreSQL, and zero for
/// Azure SQL Database, whose collector writes a literal 0 that measures nothing.</param>
/// <param name="MeanOtherCpu">The mean other-process CPU percent over those rows, null when there are none.</param>
/// <param name="MaxOtherCpu">The highest other-process CPU percent of the hour, null when there is none.</param>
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
/// The read side of <see cref="CpuHourlyRollup"/> (#10530): one server's sample hours in <c>[from, to)</c>, each combined from its rollup
/// rows. A sample hour sits in more than one row when its minutes were collected in more than one collection hour, so the reader adds
/// counts and sums, takes the max of the maxima and adds the histograms slot by slot, then takes the mean, the max and the p95 of the whole
/// hour. A minute stored twice is counted twice: the raw tables have no key on the sample minute, so nothing removes the copy, and a sample
/// hour with more rows than its engine writes in an hour (<see cref="CpuHourlyRollup.MaxRowsPerSampleHourFor"/>, by the server's engine
/// edition) comes back with <see cref="CpuHourlyRollupHour.OverCounted"/> set. A plain view under the rollup's name (a store without TimescaleDB) answers the same rows.
///
/// <para>The engine edition is the newest one a <c>server_properties</c> snapshot names, carried across snapshots whose
/// <c>engine_edition</c> is NULL, and read backward from the first snapshot that names one, since a server's engine does not change. It
/// sets the row bound, whether the other-process CPU is measured, and the CPU count rule. When the read holds snapshots and none of them
/// names an engine, the engine is the newest one an older stored row names (<see cref="SqlServerOlderEngineSql"/>), and only the engine
/// comes from that row, never its CPU count. When no stored <c>server_properties</c> row collected before the window end names an engine
/// (the server has none, or every one is NULL), the engine is unknown and the read takes the server as not an Azure SQL Database: the
/// 60-row bound, the other-process CPU as measured, and the stored cpu_count.</para>
///
/// <para>The hour's CPU count comes from <c>collect.server_properties</c>, never stored in the rollup. The collector writes a snapshot
/// when it connects and then about once a day (the on-load recapture), so most hours have none of their own. One query per server reads the newest snapshot at
/// or before the window start and every snapshot inside the window, and each hour takes the newest snapshot collected before it ends,
/// carried forward, resolved through <see cref="ServerHardwareScope.OwnCpuCount"/>, the rule the rest of the product uses for a
/// server's own CPUs. <c>server_properties</c> keeps 396 days by default, the rollups' horizon. The limit: a server with no
/// <c>server_properties</c> row in the 396 days before the window start, and none inside the window, reads no count.</para>
///
/// <para>The window is the <c>sample_hour</c> range, plus a lower bound on <c>bucket</c>, the column the aggregate is chunked on, so
/// TimescaleDB excludes every chunk older than the window. A row's bucket is its collection hour, at or after its sample hour, so
/// <c>bucket &gt;= date_trunc('hour', from) - 1 hour</c> keeps every row of the window, the hour of margin covering a collection stamp a
/// little behind its sample stamp. There is no upper bound on <c>bucket</c>: a sample can be collected hours after the minute it measures
/// (the SQL Server CPU ring buffer holds about 4 hours), and the newest chunks are the ones a window ending in the past rarely reaches.</para>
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
    /// <c>ceil(fraction * n)</c> (at least 1) of the sorted values, the position rule PostgreSQL uses. Slot k (0-based here) holds the values
    /// whose <c>width_bucket(value, 0, 128, 128)</c> is k, so slot k from 1 to 128 is the whole value k - 1, slot 0 (below 0) reads as 0
    /// and slot 129 (128 and above) as 128. Null when the histogram counts no value.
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
