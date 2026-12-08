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

    /* The rollup arm of each stitched kind: its (how, name, v) rows over $ROLLUP$ (the relation alias f) and $BUCKETS$ (its bucket bounds). */
    private const string RollupFromPlaceholder = "$ROLLUP$";
    private const string RollupBucketsPlaceholder = "$BUCKETS$";

    /// <summary>The raw rows between the window start and the first whole hour the rollup serves: collection_time in ($2, $5).</summary>
    private const string RawBelowRollup = "collection_time > $2 AND collection_time < $5";

    /// <summary>The raw rows from the rollup's last served hour to the window end: collection_time in [$6, $3].</summary>
    private const string RawAboveRollup = "collection_time >= $6 AND collection_time <= $3";

    /// <summary>The whole window over the raw rows: collection_time in ($2, $3].</summary>
    private const string RawWindow = "collection_time > $2 AND collection_time <= $3";

    /* The raw arms (QueryRaw, ProcedureRaw, DatabaseCpuRaw) count each row by the ceilings' rule (PerfCastRawCpu.SumMs, #10899): in an edge
       hour, only the part of its interval inside the window and inside that hour, and in a whole hour the whole row. The rollup arms
       (QueryRollup, ProcedureRollup, DatabaseCpuRollup) sum whole buckets, which hold no per-row interval, so they cannot be trimmed: a
       rollup hour counts each row whole, the raw rule for a whole hour. */
    private static string QueryRaw(string time) => $@"
SELECT {HowOf("collection_time")} AS how, query_hash AS name, {PerfCastRawCpu.SumMs("")} AS v
FROM collect.query_stats
WHERE server_id = $1 AND {time} AND query_hash IS NOT NULL
AND sample_interval_seconds IS DISTINCT FROM 0 AND {PerfCastRawCpu.Counts("")}
GROUP BY 1, 2";

    private static readonly string QueryRollup = $@"
SELECT {HowOf("f.bucket")} AS how, f.query_hash AS name, sum(f.worker_time_sum)::double precision / 1000.0 AS v
FROM {RollupFromPlaceholder}
WHERE f.server_id = $1 AND {RollupBucketsPlaceholder} AND f.query_hash IS NOT NULL
GROUP BY 1, 2";

    private static string ProcedureRaw(string time) => $@"
SELECT {HowOf("collection_time")} AS how, coalesce(database_name, '') || '.' || coalesce(schema_name, '') || '.' || object_name AS name, {PerfCastRawCpu.SumMs("")} AS v
FROM collect.procedure_stats
WHERE server_id = $1 AND {time} AND object_name IS NOT NULL
AND sample_interval_seconds IS DISTINCT FROM 0 AND {PerfCastRawCpu.Counts("")}
GROUP BY 1, 2";

    private static readonly string ProcedureRollup = $@"
SELECT {HowOf("f.bucket")} AS how, coalesce(f.database_name, '') || '.' || coalesce(f.schema_name, '') || '.' || f.object_name AS name, sum(f.worker_time_sum)::double precision / 1000.0 AS v
FROM {RollupFromPlaceholder}
WHERE f.server_id = $1 AND {RollupBucketsPlaceholder} AND f.object_name IS NOT NULL
GROUP BY 1, 2";

    private static string DatabaseCpuRaw(string time) => $@"
SELECT {HowOf("collection_time")} AS how, coalesce(database_name, '') AS name, {PerfCastRawCpu.SumMs("")} AS v
FROM collect.query_stats
WHERE server_id = $1 AND {time}
AND delta_worker_time IS NOT NULL AND sample_interval_seconds IS DISTINCT FROM 0 AND {PerfCastRawCpu.Counts("")}
GROUP BY 1, 2";

    private static readonly string DatabaseCpuRollup = $@"
SELECT {HowOf("f.bucket")} AS how, coalesce(f.database_name, '') AS name, sum(f.worker_time_sum)::double precision / 1000.0 AS v
FROM {RollupFromPlaceholder}
WHERE f.server_id = $1 AND {RollupBucketsPlaceholder}
GROUP BY 1, 2";

    /// <summary>A rollup arm over one named relation, buckets in [$2, the hour floor of $3) (#10912), as the tenant reader's rollup-alone
    /// read bounds them: a bucket holds its whole hour, so an as_of of 14:30 never reads the 14:00 bucket, which holds CPU stamped up to
    /// 14:59. A start inside an hour leaves that hour unread, and as_of's own hour is unread too. An on-the-hour as_of reads every bucket
    /// below it.</summary>
    private static string RollupAlone(string rollupArm, string relation) =>
        rollupArm.Replace(RollupFromPlaceholder, $"collect.{relation} AS f", StringComparison.Ordinal)
                 .Replace(RollupBucketsPlaceholder, "f.bucket >= $2 AND f.bucket < date_trunc('hour', $3::timestamp)", StringComparison.Ordinal);

    /// <summary>The three arms of a stitched read summed per hour of the week and name: the raw rows in ($2, $5), the rollup's whole hours in
    /// [$5, $6) over <see cref="RollupFromPlaceholder"/>, and the raw rows in [$6, $3]. Each row is read from one arm.</summary>
    private static string Stitched(Func<string, string> rawArm, string rollupArm) => $@"
SELECT how, name, sum(v) AS v
FROM ({rawArm(RawBelowRollup)}
UNION ALL{rollupArm.Replace(RollupBucketsPlaceholder, "f.bucket >= $5 AND f.bucket < $6", StringComparison.Ordinal)}
UNION ALL{rawArm(RawAboveRollup)}
) AS arms
GROUP BY 1, 2";

    /// <summary>query: CPU ms by query hash (worker time in microseconds) from the rollup the top-queries reader names
    /// (<c>query_stats_io_hourly</c>, which stands for the frozen interval hourly since #10226), buckets in [$2, the hour floor of $3) (<see cref="RollupAlone"/>). Read only where the
    /// store holds that rollup and its coverage is not measured (<see cref="PlanHourly"/>). Never query text.</summary>
    public static readonly string QuerySql = Ranked(RollupAlone(QueryRollup, TimescaleSupport.QueryStatsIoHourlyView));

    /// <summary>query on a store without that rollup: the raw query_stats rows it is built from, with its filter, collection_time in ($2, $3].</summary>
    public static readonly string QueryRawSql = Ranked(QueryRaw(RawWindow));

    /// <summary>query over the stitched hourly (<see cref="RollupCoverage.StitchedRelationSql"/> in place of <see cref="RollupFromPlaceholder"/>)
    /// for its whole hours in [$5, $6) and the raw rows at the edges.</summary>
    public static readonly string QueryStitchedSql = Ranked(Stitched(QueryRaw, QueryRollup));

    /// <summary>procedure: CPU ms by database.schema.name (the same procedure in two databases is two consumers, #10531) from the rollup the top-procedures reader names (<c>procedure_stats_io_hourly</c>), buckets
    /// in [$2, the hour floor of $3), where the store holds it and its coverage is not measured.</summary>
    public static readonly string ProcedureSql = Ranked(RollupAlone(ProcedureRollup, TimescaleSupport.ProcedureStatsIoHourlyView));

    /// <summary>procedure on a store without that rollup: the raw procedure_stats rows, with its filter, collection_time in ($2, $3].</summary>
    public static readonly string ProcedureRawSql = Ranked(ProcedureRaw(RawWindow));

    /// <summary>procedure over the stitched hourly for its whole hours in [$5, $6) and the raw rows at the edges.</summary>
    public static readonly string ProcedureStitchedSql = Ranked(Stitched(ProcedureRaw, ProcedureRollup));

    /// <summary>database_cpu: statement CPU ms by database from the per-database hourly rollup (<c>query_stats_db_interval_hourly</c>, one
    /// row per database per hour), buckets in [$2, the hour floor of $3), where the store holds it and its coverage is not measured. A row with no database is
    /// named '' as the CPU-by-database reader names it.</summary>
    public static readonly string DatabaseCpuSql = Ranked(RollupAlone(DatabaseCpuRollup, TimescaleSupport.QueryStatsDbIntervalHourlyView));

    /// <summary>database_cpu on a store without that rollup: the raw query_stats rows, with its filter, collection_time in ($2, $3].</summary>
    public static readonly string DatabaseCpuRawSql = Ranked(DatabaseCpuRaw(RawWindow));

    /// <summary>database_cpu over the stitched per-database hourly for its whole hours in [$5, $6) and the raw rows at the edges.</summary>
    public static readonly string DatabaseCpuStitchedSql = Ranked(Stitched(DatabaseCpuRaw, DatabaseCpuRollup));

    /// <summary>database_io: MB read and written by database, from file_io_stats with the file IO trend reader's filter (collections with
    /// reads or writes and a sample interval), collection_time in ($2, $3]. No hourly rollup of file IO exists. Each row counts by the CPU
    /// kinds' rule (<see cref="PerfCastRawCpu"/>, #10910): in an edge hour only the part of its interval inside the window and inside that
    /// hour, and in a whole hour the whole row.</summary>
    public static readonly string DatabaseIoSql = Ranked($@"
SELECT {HowOf("collection_time")} AS how, coalesce(database_name, '') AS name,
       {PerfCastRawCpu.Sum("", "(coalesce(delta_read_bytes, 0) + coalesce(delta_write_bytes, 0))")}::double precision / 1048576.0 AS v
FROM collect.file_io_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
AND (delta_reads > 0 OR delta_writes > 0) AND sample_interval_seconds IS DISTINCT FROM 0 AND {PerfCastRawCpu.Counts("")}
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
    /// ($2, $3]. The wait reader reads the raw rows: the hourly wait rollup keeps 5 days, shorter than a lookback. Each row counts by the CPU
    /// kinds' rule (<see cref="PerfCastRawCpu"/>, #10910) over its sample_interval_seconds: in an edge hour only the part of its interval
    /// inside the window and inside that hour, and in a whole hour the whole row. A row with a zero sample interval is left out, as
    /// <see cref="DatabaseIoSql"/> and the CPU kinds leave it, and a row with no interval (collected before V127) counts whole.</summary>
    public static readonly string WaitSql = Ranked($@"
SELECT {HowOf("collection_time")} AS how, rtrim(wait_type) AS name, {PerfCastRawCpu.Sum("", "delta_wait_time_ms")}::double precision AS v
FROM collect.wait_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND delta_wait_time_ms > 0
AND sample_interval_seconds IS DISTINCT FROM 0 AND {PerfCastRawCpu.Counts("")}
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

    /// <summary>Every consumer read save_perfcast_projection runs, by the kinds each fills. The hourly kinds route on the store's cached rollup
    /// coverage (<see cref="ComposeStoreAvailability.GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/>), the one the other hourly readers route on.</summary>
    public static readonly IReadOnlyList<PerfCastConsumerRead> Reads =
        ReadsOver(async (postgres, ct) => (await ComposeStoreAvailability.GetRollupsAsync(postgres, ct)).Coverage);

    /// <summary><see cref="Reads"/> with the hourly kinds routed on the coverage <paramref name="coverageOf"/> answers.</summary>
    internal static IReadOnlyList<PerfCastConsumerRead> ReadsOver(Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf) =>
    [
        Hourly("query", coverageOf, TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIoHourlyView, QueryStitchedSql, QuerySql, QueryRawSql),
        Hourly("procedure", coverageOf, TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView, ProcedureStitchedSql, ProcedureSql, ProcedureRawSql),
        Hourly("database_cpu", coverageOf, TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbIntervalHourlyView, DatabaseCpuStitchedSql, DatabaseCpuSql, DatabaseCpuRawSql),
        Of("database_io", DatabaseIoSql),
        Of("database_size", DatabaseSizeSql),
        Of("wait", WaitSql),
        new(["sqlserver_cpu", "other_cpu"], ReadCpuSplitAsync),
    ];

    private static PerfCastConsumerRead Of(string kind, string sql) =>
        new([kind], (postgres, serverId, start, end, timeout, ct) => RankedAsync(postgres, sql, kind, serverId, start, end, timeout, ct));

    /// <summary>The stitched hourly read of one kind: the FROM item <see cref="RollupCoverage.StitchedRelationSql"/> builds, and the whole hours
    /// [<paramref name="From"/>, <paramref name="To"/>) it serves.</summary>
    internal sealed record HourlyPlan(string Relation, DateTime From, DateTime To);

    /// <summary>
    /// How one hourly kind reads [<paramref name="startUtc"/>, <paramref name="endUtc"/>] over <paramref name="coverage"/>, as the query heat map
    /// plans its rollup read: the relation <see cref="RollupCoverage.IoServedHourlyFor"/> names for <paramref name="legacyHourly"/> (the io hourly
    /// where it serves, since the interval hourlies are frozen behind it, #10226), read through <see cref="RollupCoverage.StitchedRelationSql"/>
    /// from the hourly tier's floor (<see cref="RollupCoverage.For"/>) to below its ceiling (<see cref="RollupCoverage.HourlyEndCeiling"/>), each
    /// cut to whole hours, with the raw rows outside them. <c>Measured</c> is false when the coverage has no floor or no ceiling for the
    /// relation (a store without TimescaleDB, a failed probe). A measured coverage whose rollup serves no whole hour of the window has no plan:
    /// the whole window reads raw.
    /// </summary>
    internal static (bool Measured, HourlyPlan? Plan) PlanHourly(RollupCoverage coverage, string legacyHourly, DateTime startUtc, DateTime endUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        /* #11016: the SQL reads $2 and $3 at microsecond precision, so the plan takes both cut the same way, each on its own. A start under
           1 us past an hour is on the hour to the raw arms, so the rollup serves that hour, as it does at the hour itself, and the hour
           still reads once its raw rows have expired. */
        startUtc = PerfCastRawCpu.ToMicrosecond(startUtc);
        endUtc = PerfCastRawCpu.ToMicrosecond(endUtc);
        var hourly = coverage.IoServedHourlyFor(legacyHourly, startUtc);
        if (coverage.HourlyEndCeiling(hourly, startUtc) is not DateTime ceiling
            || coverage.For(legacyHourly, null).HourlyFloorUtc is not DateTime floor)
        {
            return (false, null);
        }

        /* Buckets are [start, end): the rollup's first hour is the window start's hour when the start is on the hour, else the next one, and
           never before the floor's hour. Its hours stop below the end's hour and below the ceiling's hour, so a ceiling inside an hour leaves
           that hour to raw. The raw rows read the rest: ($2, $5) below the rollup's hours and [$6, $3] above them. */
        var from = CeilingHour(startUtc >= floor ? startUtc : floor);
        var endHour = FloorHour(endUtc);
        var ceilingHour = FloorHour(ceiling);
        var to = endHour < ceilingHour ? endHour : ceilingHour;
        return (true, to <= from
            ? null
            : new HourlyPlan(coverage.StitchedRelationSql(hourly, "f", startUtc, RollupCoverage.StitchTier.Hourly), from, to));
    }

    private static DateTime FloorHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    private static DateTime CeilingHour(DateTime t)
    {
        var hour = FloorHour(t);
        return hour == DateTime.SpecifyKind(t, DateTimeKind.Unspecified) ? hour : hour.AddHours(1);
    }

    /// <summary>
    /// A kind read as the other readers of its hourly read it (#10531): the stitched hourly for the whole hours it serves and the raw rows
    /// at the edges, so an hourly younger than the lookback and the hours above its refresh ceiling are read from raw. Where the coverage
    /// is not measured, the rollup <paramref name="rollup"/> alone where the store holds it, and the raw rows where it does not (a store
    /// without TimescaleDB builds none of them).
    /// </summary>
    private static PerfCastConsumerRead Hourly(
        string kind, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, string legacyHourly, string rollup,
        string stitchedSql, string rollupSql, string rawSql) =>
        new([kind], async (postgres, serverId, start, end, timeout, ct) =>
        {
            var (measured, plan) = PlanHourly(await coverageOf(postgres, ct), legacyHourly, start, end);
            if (plan is not null)
            {
                return await RankedAsync(
                    postgres, stitchedSql.Replace(RollupFromPlaceholder, plan.Relation, StringComparison.Ordinal), kind, serverId, start, end, timeout, ct,
                    plan.From, plan.To);
            }

            if (measured)
            {
                return await RankedAsync(postgres, rawSql, kind, serverId, start, end, timeout, ct);
            }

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

    /// <summary>Reads one ranked consumer query: its columns are hour of week, name, value, share and rank, in that order. A stitched read
    /// also binds the rollup's whole hours, $5 <paramref name="rollupFrom"/> and $6 <paramref name="rollupTo"/>.</summary>
    private static async Task<IReadOnlyList<PerfCastHourOfWeekConsumer>> RankedAsync(
        NpgsqlDataSource postgres, string sql, string kind, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, CancellationToken cancellationToken,
        DateTime? rollupFrom = null, DateTime? rollupTo = null)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(TopPerKind);
        if (rollupFrom is DateTime from && rollupTo is DateTime to)
        {
            command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        }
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
