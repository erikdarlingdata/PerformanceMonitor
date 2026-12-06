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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One of the top consumers of one kind in one hour of the week (#10531): <paramref name="HourOfWeek"/> is
/// <see cref="PerfCastConsumerReader.HourOfWeek"/> of the hours it was measured in, <paramref name="Rank"/> its place (1 is the largest).</summary>
public sealed record PerfCastHourOfWeekConsumer(int HourOfWeek, string Kind, int Rank, string Name, double Value, double? Share);

/// <summary>One consumer read: the kinds its rows fill, and the read over one server's [start, end) with a command timeout in seconds.</summary>
public sealed record PerfCastConsumerRead(
    IReadOnlyList<string> Kinds,
    Func<NpgsqlDataSource, int, DateTime, DateTime, int, CancellationToken, Task<IReadOnlyList<PerfCastHourOfWeekConsumer>>> Read);

/// <summary>
/// The top consumers behind a saved PerfCast projection (#10531): per hour of the week (UTC), the top <see cref="TopPerKind"/> of each kind
/// measured in that hour of the week over the lookback. Each kind reads the source its existing reader reads, grouped by hour of the week
/// instead of over the whole window.
/// </summary>
public static class PerfCastConsumerReader
{
    /// <summary>The hours in a week, and the most hour slots a projection's consumers fill.</summary>
    public const int HoursPerWeek = 168;

    /// <summary>The most consumers of one kind in one hour of the week.</summary>
    public const int TopPerKind = 5;

    /// <summary>The hour of the week of a UTC time: Sunday 00:00 is 0 and Saturday 23:00 is 167, as PostgreSQL's
    /// <c>extract(dow ...) * 24 + extract(hour ...)</c> numbers it.</summary>
    public static int HourOfWeek(DateTime utc) => (int)utc.DayOfWeek * 24 + utc.Hour;

    /// <summary>$1 server_id, $2 as_of: the newest server_properties row's physical memory at or before as_of.</summary>
    public const string MemorySql = @"
SELECT physical_memory_mb
FROM collect.server_properties
WHERE server_id = $1
AND   collection_time <= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>The physical memory in MB of the newest server_properties row at or before <paramref name="asOf"/>, or null when there is none
    /// or it names none.</summary>
    public static async Task<long?> ReadMemoryMbAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOf, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(MemorySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is null or DBNull ? null : Convert.ToInt64(value, System.Globalization.CultureInfo.InvariantCulture);
    }

    private static string HowOf(string column) => $"(extract(dow FROM {column})::int * 24 + extract(hour FROM {column})::int)";

    /// <summary>The top $4 of <paramref name="per"/>'s (how, name, v) rows in each hour of the week by v, each with its share of that hour of
    /// the week's total, ties broken by name.</summary>
    private static string Ranked(string per) => "WITH per AS (" + per + @"
), ranked AS (
    SELECT how, name, v, v / NULLIF(sum(v) OVER (PARTITION BY how), 0) AS share,
           row_number() OVER (PARTITION BY how ORDER BY v DESC, name) AS rn
    FROM per
    WHERE v > 0
)
SELECT how, name, v, share, rn
FROM ranked
WHERE rn <= $4
ORDER BY how, rn";

    /// <summary>query: CPU ms by query hash from the hourly rollup the top-queries reader names (<c>query_stats_io_hourly</c>, which stands
    /// for the frozen interval hourly since #10226; worker time in microseconds), buckets in [$2, $3). Never query text.</summary>
    public static readonly string QuerySql = Ranked($@"
SELECT {HowOf("bucket")} AS how, query_hash AS name, sum(worker_time_sum)::double precision / 1000.0 AS v
FROM collect.{TimescaleSupport.QueryStatsIoHourlyView}
WHERE server_id = $1 AND bucket >= $2 AND bucket < $3 AND query_hash IS NOT NULL
GROUP BY 1, 2");

    /// <summary>query on a store without that rollup: the raw query_stats rows it is built from, with its filter, collection_time in ($2, $3].</summary>
    public static readonly string QueryRawSql = Ranked($@"
SELECT {HowOf("collection_time")} AS how, query_hash AS name, sum(delta_worker_time)::double precision / 1000.0 AS v
FROM collect.query_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND query_hash IS NOT NULL
AND sample_interval_seconds IS DISTINCT FROM 0
GROUP BY 1, 2");

    /// <summary>procedure: CPU ms by schema.name from the hourly rollup the top-procedures reader names (<c>procedure_stats_io_hourly</c>),
    /// buckets in [$2, $3).</summary>
    public static readonly string ProcedureSql = Ranked($@"
SELECT {HowOf("bucket")} AS how, coalesce(schema_name, '') || '.' || object_name AS name, sum(worker_time_sum)::double precision / 1000.0 AS v
FROM collect.{TimescaleSupport.ProcedureStatsIoHourlyView}
WHERE server_id = $1 AND bucket >= $2 AND bucket < $3 AND object_name IS NOT NULL
GROUP BY 1, 2");

    /// <summary>procedure on a store without that rollup: the raw procedure_stats rows, with its filter, collection_time in ($2, $3].</summary>
    public static readonly string ProcedureRawSql = Ranked($@"
SELECT {HowOf("collection_time")} AS how, coalesce(schema_name, '') || '.' || object_name AS name, sum(delta_worker_time)::double precision / 1000.0 AS v
FROM collect.procedure_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND object_name IS NOT NULL
AND sample_interval_seconds IS DISTINCT FROM 0
GROUP BY 1, 2");

    /// <summary>database_cpu: statement CPU ms by database from the per-database hourly rollup (<c>query_stats_db_interval_hourly</c>, one
    /// row per database per hour), buckets in [$2, $3). A row with no database is named '' as the CPU-by-database reader names it.</summary>
    public static readonly string DatabaseCpuSql = Ranked($@"
SELECT {HowOf("bucket")} AS how, coalesce(database_name, '') AS name, sum(worker_time_sum)::double precision / 1000.0 AS v
FROM collect.{TimescaleSupport.QueryStatsDbIntervalHourlyView}
WHERE server_id = $1 AND bucket >= $2 AND bucket < $3
GROUP BY 1, 2");

    /// <summary>database_cpu on a store without that rollup: the raw query_stats rows, with its filter, collection_time in ($2, $3].</summary>
    public static readonly string DatabaseCpuRawSql = Ranked($@"
SELECT {HowOf("collection_time")} AS how, coalesce(database_name, '') AS name, sum(delta_worker_time)::double precision / 1000.0 AS v
FROM collect.query_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
AND delta_worker_time IS NOT NULL AND sample_interval_seconds IS DISTINCT FROM 0
GROUP BY 1, 2");

    /// <summary>database_io: MB read and written by database, from file_io_stats with the file IO trend reader's filter (collections with
    /// reads or writes and a sample interval), collection_time in ($2, $3]. No hourly rollup of file IO exists.</summary>
    public static readonly string DatabaseIoSql = Ranked($@"
SELECT {HowOf("collection_time")} AS how, coalesce(database_name, '') AS name,
       sum(coalesce(delta_read_bytes, 0) + coalesce(delta_write_bytes, 0))::double precision / 1048576.0 AS v
FROM collect.file_io_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
AND (delta_reads > 0 OR delta_writes > 0) AND sample_interval_seconds IS DISTINCT FROM 0
GROUP BY 1, 2");

    /// <summary>database_size: each database's size in MB (the sum of its files' total_size_mb) in the newest database_size_stats snapshot
    /// taken in that hour of the week, collection_time in ($2, $3], as the database sizes reader sums one snapshot.</summary>
    public static readonly string DatabaseSizeSql = Ranked($@"
WITH snapshots AS (
    SELECT DISTINCT ON ({HowOf("collection_time")}) {HowOf("collection_time")} AS how, collection_time
    FROM collect.database_size_stats
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
    ORDER BY {HowOf("collection_time")}, collection_time DESC
)
SELECT s.how, coalesce(d.database_name, '') AS name, sum(d.total_size_mb)::double precision AS v
FROM snapshots AS s
JOIN collect.database_size_stats AS d ON d.server_id = $1 AND d.collection_time = s.collection_time
GROUP BY 1, 2");

    /// <summary>wait: wait ms by wait type (trailing spaces trimmed, as the wait stats reader groups them), from wait_stats, collection_time in
    /// ($2, $3]. The wait reader reads the raw rows: the hourly wait rollup keeps 5 days, shorter than a lookback.</summary>
    public static readonly string WaitSql = Ranked($@"
SELECT {HowOf("collection_time")} AS how, rtrim(wait_type) AS name, sum(delta_wait_time_ms)::double precision AS v
FROM collect.wait_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND delta_wait_time_ms > 0
GROUP BY 1, 2");

    /// <summary>sqlserver_cpu and other_cpu: the mean SQL Server and other-process CPU percent per hour of the week from the V337 CPU hourly
    /// rollup (<see cref="CpuHourlyRollup"/>), sample hours in [$2, $3), the bucket bound as <see cref="CpuHourlyRollupReader"/> sets it.</summary>
    public static readonly string CpuSplitSql = $@"
SELECT {HowOf("sample_hour")} AS how,
       sum(cpu_sum)::double precision / NULLIF(sum(sample_count), 0) AS sqlserver_mean,
       sum(other_cpu_sum)::double precision / NULLIF(sum(other_sample_count), 0) AS other_mean
FROM collect.cpu_utilization_hourly
WHERE server_id = $1 AND sample_hour >= $2 AND sample_hour < $3
AND bucket >= date_trunc('hour', $2::timestamp) - interval '1 hour'
GROUP BY 1
ORDER BY 1";

    /// <summary>The name of the sqlserver_cpu row.</summary>
    public const string SqlServerCpuName = "SQL Server";

    /// <summary>The name of the other_cpu row.</summary>
    public const string OtherCpuName = "other processes";

    /// <summary>Every consumer read save_perfcast_projection runs, by the kinds each fills.</summary>
    public static readonly IReadOnlyList<PerfCastConsumerRead> Reads =
    [
        RollupOrRaw("query", TimescaleSupport.QueryStatsIoHourlyView, QuerySql, QueryRawSql),
        RollupOrRaw("procedure", TimescaleSupport.ProcedureStatsIoHourlyView, ProcedureSql, ProcedureRawSql),
        RollupOrRaw("database_cpu", TimescaleSupport.QueryStatsDbIntervalHourlyView, DatabaseCpuSql, DatabaseCpuRawSql),
        Of("database_io", DatabaseIoSql),
        Of("database_size", DatabaseSizeSql),
        Of("wait", WaitSql),
        new(["sqlserver_cpu", "other_cpu"], ReadCpuSplitAsync),
    ];

    private static PerfCastConsumerRead Of(string kind, string sql) =>
        new([kind], (postgres, serverId, start, end, timeout, ct) => RankedAsync(postgres, sql, kind, serverId, start, end, timeout, ct));

    /// <summary>A kind read from its hourly rollup where the store has it, and from the raw rows the rollup is built from where it does not
    /// (a store without TimescaleDB builds none of them), as the existing readers fall back.</summary>
    private static PerfCastConsumerRead RollupOrRaw(string kind, string rollup, string rollupSql, string rawSql) =>
        new([kind], async (postgres, serverId, start, end, timeout, ct) =>
        {
            await using var probe = postgres.CreateCommand("SELECT to_regclass($1) IS NOT NULL");
            probe.CommandTimeout = timeout;
            probe.Parameters.AddWithValue("collect." + rollup);
            var hasRollup = await probe.ExecuteScalarAsync(ct) is true;
            return await RankedAsync(postgres, hasRollup ? rollupSql : rawSql, kind, serverId, start, end, timeout, ct);
        });

    /// <summary>One sqlserver_cpu and one other_cpu row per hour of the week: the mean CPU percent as the value and as a share of the box.</summary>
    public static async Task<IReadOnlyList<PerfCastHourOfWeekConsumer>> ReadCpuSplitAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(CpuSplitSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        var rows = new List<PerfCastHourOfWeekConsumer>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var how = reader.GetInt32(0);
            if (!reader.IsDBNull(1))
            {
                var mean = reader.GetDouble(1);
                rows.Add(new PerfCastHourOfWeekConsumer(how, "sqlserver_cpu", 1, SqlServerCpuName, mean, mean / 100.0));
            }

            if (!reader.IsDBNull(2))
            {
                var mean = reader.GetDouble(2);
                rows.Add(new PerfCastHourOfWeekConsumer(how, "other_cpu", 1, OtherCpuName, mean, mean / 100.0));
            }
        }

        return rows;
    }

    /// <summary>Reads one ranked consumer query: its columns are hour of week, name, value, share and rank, in that order.</summary>
    private static async Task<IReadOnlyList<PerfCastHourOfWeekConsumer>> RankedAsync(
        NpgsqlDataSource postgres, string sql, string kind, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(TopPerKind);
        var rows = new List<PerfCastHourOfWeekConsumer>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PerfCastHourOfWeekConsumer(
                reader.GetInt32(0), kind, (int)reader.GetInt64(4), reader.GetString(1), reader.GetDouble(2), reader.IsDBNull(3) ? null : reader.GetDouble(3)));
        }

        return rows;
    }
}
