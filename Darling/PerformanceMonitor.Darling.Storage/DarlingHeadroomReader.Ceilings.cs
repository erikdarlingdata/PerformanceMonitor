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
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What the PerfCast ceilings read for one server (#10533): the lookback's hourly SQL Server and other-process CPU, and each
/// listed consumer's CPU per UTC hour with one rest sample per hour and kind for the consumers not listed.</summary>
public sealed record HeadroomCeilingsRead(IReadOnlyList<CeilingSplitHour> Split, IReadOnlyList<ConsumerHourSample> Consumers);

public static partial class DarlingHeadroomReader
{
    /// <summary>The most consumers of one kind the ceilings read lists by name, above the answer's display cap so the ranking by ceiling
    /// has room. Every other consumer's CPU still counts, in its kind's rest sample per hour.</summary>
    public const int CeilingsConsumersPerKind = 25;

    /// <summary>The longest label the ceilings read returns, in characters. The key is the consumer's whole identity (a procedure key is
    /// database.schema.name, never text), so two consumers whose first 128 characters match stay two consumers.</summary>
    public const int CeilingsLabelLength = 128;

    /// <summary>The kind of a query consumer.</summary>
    public const string QueryKind = "query";

    /// <summary>The kind of a procedure consumer.</summary>
    public const string ProcedureKind = "procedure";

    /// <summary>Hourly SQL Server and other-process CPU, by the same hour key and window rules as <see cref="CpuHoursSql"/>, at the UTC
    /// hours in $4 only. Other-process CPU is NULL on SQL Server on Linux when SystemIdle is 0 (#1048), so a NULL there keeps the hour.</summary>
    internal const string CeilingsSplitSql = @"
SELECT
    date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time)) AS hour_utc,
    avg(u.sqlserver_cpu_utilization)::double precision AS sqlserver_percent,
    avg(u.other_process_cpu_utilization)::double precision AS other_process_percent
FROM collect.cpu_utilization_stats AS u
WHERE u.server_id = $1
AND   u.collection_time >= $2 - interval '2 hours'
AND   u.collection_time < $3
AND   coalesce(u.sample_time_utc, u.collection_time) >= $2
AND   coalesce(u.sample_time_utc, u.collection_time) < $3
AND   u.sqlserver_cpu_utilization IS NOT NULL
AND   date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time)) = ANY($4::timestamp[])
GROUP BY date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time))
ORDER BY hour_utc";

    /* The stitched hourly relation (alias f) a stitched consumer statement reads its whole hours from. */
    private const string CeilingsRollupPlaceholder = "$ROLLUP$";

    /// <summary>
    /// A raw row's CPU in milliseconds inside the window and inside its hour (#10892, #10899), by the rule the tenants and consumers share
    /// (<see cref="PerfCastRawCpu.SumMs"/>): with a window start ($2) inside its hour, a row in that hour counts only the part of its
    /// interval at or after $2, a row in a last hour that as_of cuts short counts only the part inside that hour, and a row in a whole
    /// hour counts whole.
    /// </summary>
    private static string CeilingsRawCpuMs => PerfCastRawCpu.SumMs("s.");

    /// <summary>
    /// One kind's CPU per UTC hour (worker time in microseconds summed and turned to milliseconds) at the hours in $4 inside [$2, $3], from
    /// <paramref name="per"/>'s (hour_utc, consumer_key, cpu_ms) rows. Consumers are grouped by their whole key. The $5 consumers with the most
    /// CPU over those hours are listed per hour with the key and its first <see cref="CeilingsLabelLength"/> characters as the label, and
    /// every other consumer's CPU is one rest row per hour (rest true, key and label null).
    /// </summary>
    private static string CeilingsListingSql(string per) => $@"
WITH hours AS (
    SELECT DISTINCT h.hour_utc
    FROM unnest($4::timestamp[]) AS h(hour_utc)
    WHERE h.hour_utc >= date_trunc('hour', $2::timestamp)
    AND   h.hour_utc < $3
),
per AS ({per}
),
listed AS (
    SELECT p.consumer_key
    FROM per AS p
    GROUP BY p.consumer_key
    HAVING sum(p.cpu_ms) > 0
    ORDER BY sum(p.cpu_ms) DESC, p.consumer_key
    LIMIT $5
)
SELECT p.hour_utc, p.consumer_key, false AS rest, p.cpu_ms, left(p.consumer_key, {CeilingsLabelLength}) AS label
FROM per AS p
WHERE p.consumer_key IN (SELECT l.consumer_key FROM listed AS l)
UNION ALL
SELECT p.hour_utc, NULL, true, sum(p.cpu_ms), NULL
FROM per AS p
WHERE p.consumer_key NOT IN (SELECT l.consumer_key FROM listed AS l)
GROUP BY p.hour_utc
ORDER BY 1, 3, 2";

    /// <summary>
    /// The raw rows of one kind at the hours in $4 (collection_time's hour), each hour its own range on collection_time inside [$2, $3], so
    /// the read stays on the crossing hours' rows. A row collected at as_of ($3) is in and one after it is out (#10677): rows are instants,
    /// read to as_of inclusive. With a window start inside its hour, a row at $2 with a positive interval holds no CPU inside the window,
    /// so it is left out, not read as a measured zero (<see cref="PerfCastRawCpu.Counts"/>), and a row at $2 with a NULL or negative
    /// interval stays in. With an on-the-hour start, a row at $2 is in a whole hour and counts whole, as the rollup's bucket counts it,
    /// since a bucket holds no per-row interval, unless as_of falls in that same hour: the hour is then cut short, a last hour that starts
    /// at $2, so a row at $2 with a positive interval is left out and one with a NULL or negative interval stays in. The raw filters are the hourly
    /// rollups' own (#10686): a NULL delta or a zero sample interval is left out and a negative delta counts, as the io hourlies sum it, so
    /// an hour reads the same CPU from raw and from the rollup. A zero is a measured zero. In an edge hour, a row whose sample interval
    /// starts before a window start inside that hour, or before the start of a last hour that as_of cuts short, counts only its part
    /// inside the window and that hour, and a whole hour counts each row whole (<see cref="CeilingsRawCpuMs"/>).
    /// </summary>
    private static string CeilingsRawPerHour(string relation, string key, string filter) => $@"
    SELECT
        h.hour_utc,
        {key} AS consumer_key,
        {CeilingsRawCpuMs} AS cpu_ms
    FROM hours AS h
    JOIN {relation} AS s
      ON  s.server_id = $1
      AND s.collection_time >= h.hour_utc
      AND s.collection_time < h.hour_utc + interval '1 hour'
    WHERE s.collection_time >= $2
    AND   s.collection_time <= $3
    AND   s.delta_worker_time IS NOT NULL
    AND   s.sample_interval_seconds IS DISTINCT FROM 0
    AND   {PerfCastRawCpu.Counts("s.")}
    AND   {filter}
    GROUP BY h.hour_utc, {key}";

    /// <summary>
    /// The raw rows of one kind in one time range (<paramref name="time"/>), at the hours in $4: one range scan, its rows keyed by
    /// collection_time's hour. The edges of a stitched read, never one raw scan per edge hour. A row whose sample interval starts before
    /// the window start $2, or before the start of a last hour that as_of cuts short, counts only its part inside the window and that hour
    /// (<see cref="CeilingsRawCpuMs"/>).
    /// </summary>
    private static string CeilingsRawRange(string relation, string key, string filter, string time) => $@"
    SELECT
        date_trunc('hour', s.collection_time) AS hour_utc,
        {key} AS consumer_key,
        {CeilingsRawCpuMs} AS cpu_ms
    FROM {relation} AS s
    WHERE s.server_id = $1
    AND   {time}
    AND   date_trunc('hour', s.collection_time) IN (SELECT h.hour_utc FROM hours AS h)
    AND   s.delta_worker_time IS NOT NULL
    AND   s.sample_interval_seconds IS DISTINCT FROM 0
    AND   {PerfCastRawCpu.Counts("s.")}
    AND   {filter}
    GROUP BY 1, 2";

    /// <summary>
    /// A stitched read of one kind (#10686): the hours in $4 inside the rollup's whole hours [$6, $7) from the stitched hourly
    /// (<see cref="CeilingsRollupPlaceholder"/>, alias f) by bucket, and the raw rows at the edges as two ranges, [$2, $6) below and
    /// [$7, $3] above, a row collected at as_of in (#10677). Raw retention keeps 4 days, so the rollup is what answers a crossing hour older than that. Each hour is read from
    /// one arm only. The raw arms count each row by <see cref="PerfCastRawCpu"/> (<see cref="CeilingsRawCpuMs"/>, #10899): in an edge hour
    /// (the start's hour when $2 is past its hour floor, as_of's hour when $3 is past its) only the part of its interval inside the window
    /// and inside that hour, and in a whole hour the whole row. The rollup sums its bucket's rows with no interval each, so it counts every
    /// row whole, and its hours [$6, $7) are whole hours only, where the raw arms count each row whole too.
    /// </summary>
    private static string CeilingsStitched(string relation, string rawKey, string rawFilter, string rollupKey, string rollupFilter) => $@"
{CeilingsRawRange(relation, rawKey, rawFilter, "s.collection_time >= $2 AND s.collection_time < $6")}
    UNION ALL
    SELECT
        h.hour_utc,
        {rollupKey} AS consumer_key,
        sum(f.worker_time_sum)::double precision / 1000.0 AS cpu_ms
    FROM hours AS h
    JOIN {CeilingsRollupPlaceholder}
      ON  f.server_id = $1
      AND f.bucket = h.hour_utc
    WHERE h.hour_utc >= $6
    AND   h.hour_utc < $7
    AND   f.worker_time_sum IS NOT NULL
    AND   {rollupFilter}
    GROUP BY h.hour_utc, {rollupKey}
    UNION ALL
{CeilingsRawRange(relation, rawKey, rawFilter, "s.collection_time >= $7 AND s.collection_time <= $3")}";

    private const string QueryKey = "s.query_hash";
    private const string QueryFilter = "s.query_hash IS NOT NULL";
    private const string ProcedureKeyRaw = "coalesce(s.database_name, '') || '.' || coalesce(s.schema_name, '') || '.' || s.object_name";
    private const string ProcedureFilter = "s.object_name IS NOT NULL";

    /// <summary>Query CPU by query hash, from the raw query_stats rows only: a store that holds no io hourly, or whose measured rollup
    /// serves no whole hour of the window.</summary>
    internal static readonly string CeilingsQuerySql = CeilingsListingSql(CeilingsRawPerHour("collect.query_stats", QueryKey, QueryFilter));

    /// <summary>Query CPU by query hash over the stitched hourly for its whole hours and the raw query_stats rows at the edges.</summary>
    internal static readonly string CeilingsQueryStitchedSql = CeilingsListingSql(CeilingsStitched(
        "collect.query_stats", QueryKey, QueryFilter, "f.query_hash", "f.query_hash IS NOT NULL"));

    /// <summary>Procedure CPU by database.schema.name (the same procedure in two databases is two consumers), from the raw procedure_stats
    /// rows only.</summary>
    internal static readonly string CeilingsProcedureSql = CeilingsListingSql(CeilingsRawPerHour("collect.procedure_stats", ProcedureKeyRaw, ProcedureFilter));

    /// <summary>Procedure CPU by database.schema.name over the stitched hourly for its whole hours and the raw procedure_stats rows at the edges.</summary>
    internal static readonly string CeilingsProcedureStitchedSql = CeilingsListingSql(CeilingsStitched(
        "collect.procedure_stats", ProcedureKeyRaw, ProcedureFilter, ProcedureKeyRaw.Replace("s.", "f.", StringComparison.Ordinal), "f.object_name IS NOT NULL"));

    /// <summary>
    /// Reads one server's hourly CPU split and its query and procedure CPU per UTC hour inside [<paramref name="start"/>,
    /// <paramref name="end"/>), at <paramref name="hoursUtc"/> only (the lookback hours at the crossing hours of the week, on the clock the
    /// projection keyed them on). Query and procedure CPU is read only at the hours the split returned, the hours that hold a SQL Server
    /// CPU sample: those are the hours the ceilings engine matches, so the top consumers are ranked over matched hours only, and a CPU
    /// collection gap cannot fill the list with consumers the engine then drops. Rows are bounded: at most the hours given times
    /// <paramref name="consumersPerKind"/> plus one per kind.
    /// </summary>
    public static Task<HeadroomCeilingsRead> ReadCeilingsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> hoursUtc, int consumersPerKind,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        ReadCeilingsAsync(
            postgres, serverId, start, end, hoursUtc, consumersPerKind, commandTimeoutSeconds,
            async (source, ct) => (await ComposeStoreAvailability.GetRollupsAsync(source, ct)).Coverage, cancellationToken);

    /// <summary><see cref="ReadCeilingsAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyList{DateTime}, int, int, CancellationToken)"/>
    /// with the query and procedure reads routed on the coverage <paramref name="coverageOf"/> answers, as the PerfCast consumer reads route
    /// (<see cref="PerfCastConsumerReader.PlanHourly"/>): the stitched hourly for the whole hours it serves and the raw rows at the edges, the
    /// raw rows alone where a measured rollup serves no whole hour of the window, and where the coverage is not measured the io hourly alone
    /// where the store holds it, else the raw rows alone.</summary>
    internal static async Task<HeadroomCeilingsRead> ReadCeilingsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> hoursUtc, int consumersPerKind,
        int commandTimeoutSeconds, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(coverageOf);
        ArgumentNullException.ThrowIfNull(hoursUtc);
        var hours = hoursUtc.Select(h => DateTime.SpecifyKind(CpuHeadroomEngine.HourOf(h), DateTimeKind.Unspecified)).Distinct().ToArray();
        if (hours.Length == 0)
        {
            return new HeadroomCeilingsRead([], []);
        }

        var split = new List<CeilingSplitHour>();
        await using (var command = CeilingsCommand(postgres, CeilingsSplitSql, serverId, start, end, hours, null, commandTimeoutSeconds))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                split.Add(new CeilingSplitHour(
                    DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                    reader.GetDouble(1),
                    reader.IsDBNull(2) ? double.NaN : reader.GetDouble(2)));
            }
        }

        var matchedHours = split.Select(s => DateTime.SpecifyKind(s.HourUtc, DateTimeKind.Unspecified)).Distinct().ToArray();
        var consumers = new List<ConsumerHourSample>();
        if (matchedHours.Length == 0)
        {
            return new HeadroomCeilingsRead(split, consumers);
        }

        var coverage = await coverageOf(postgres, cancellationToken);
        foreach (var (kind, legacyHourly, ioHourly, stitchedSql, rawSql) in new[]
                 {
                     (QueryKind, TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIoHourlyView, CeilingsQueryStitchedSql, CeilingsQuerySql),
                     (ProcedureKind, TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView, CeilingsProcedureStitchedSql, CeilingsProcedureSql),
                 })
        {
            var (relation, rollupFrom, rollupTo) = await QueryRouteAsync(postgres, coverage, legacyHourly, ioHourly, start, end, commandTimeoutSeconds, cancellationToken);
            var sql = relation is null ? rawSql : stitchedSql.Replace(CeilingsRollupPlaceholder, relation, StringComparison.Ordinal);
            await using var command = CeilingsCommand(postgres, sql, serverId, start, end, matchedHours, Math.Max(consumersPerKind, 0), commandTimeoutSeconds);
            if (relation is not null)
            {
                command.Parameters.AddWithValue(DateTime.SpecifyKind(rollupFrom, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(DateTime.SpecifyKind(rollupTo, DateTimeKind.Unspecified));
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var hour = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
                bool rest = reader.GetBoolean(2);
                string key = rest ? "" : reader.GetString(1);
                string label = rest ? $"every other {kind}" : reader.GetString(4);
                consumers.Add(new ConsumerHourSample(hour, kind, key, label, reader.GetDouble(3), rest));
            }
        }

        return new HeadroomCeilingsRead(split, consumers);
    }

    /// <summary>The stitched relation one kind's read takes (alias f) and the whole hours [From, To) it serves, or a null relation for the raw
    /// rows alone: <see cref="PerfCastConsumerReader.PlanHourly"/>'s plan, and where the coverage is not measured the io hourly where the
    /// store holds it.</summary>
    private static async Task<(string? Relation, DateTime From, DateTime To)> QueryRouteAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, string legacyHourly, string ioHourly, DateTime start, DateTime end,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var (measured, plan) = PerfCastConsumerReader.PlanHourly(coverage, legacyHourly, start, end);
        string? relation = plan?.Relation;
        DateTime rollupFrom = plan?.From ?? default;
        DateTime rollupTo = plan?.To ?? default;
        if (plan is null && !measured && await HasRelationAsync(postgres, ioHourly, commandTimeoutSeconds, cancellationToken))
        {
            /* Coverage not measured (a failed probe on a TimescaleDB store): the io hourly where the store holds it, as
               PerfCastConsumerReader.Hourly reads it, so a crossing hour past raw retention still lists its consumers. Its whole
               hours are those PlanHourly gives with no floor or ceiling, [the first whole hour at or after start, end's hour), and
               the raw rows read only the partial hours at the edges, [start, that first hour) and [end's hour, end], so the hours
               match the split's window. A window with no whole hour (inside one clock hour) reads the raw rows alone, so the
               upper raw arm never starts before the window start. The start is cut to the microsecond first, as PlanHourly cuts it
               (#11016), so a start under 1 us past an hour is on the hour here as it is to the SQL. */
            var cutStart = DateTime.SpecifyKind(PerfCastRawCpu.ToMicrosecond(start), DateTimeKind.Unspecified);
            var startHour = new DateTime(cutStart.Year, cutStart.Month, cutStart.Day, cutStart.Hour, 0, 0, DateTimeKind.Unspecified);
            var from = startHour == cutStart ? startHour : startHour.AddHours(1);
            var to = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Unspecified);
            if (to > from)
            {
                relation = "collect." + ioHourly + " AS f";
                rollupFrom = from;
                rollupTo = to;
            }
        }

        return (relation, rollupFrom, rollupTo);
    }

    /// <summary>Does the store hold the relation collect.<paramref name="name"/>? A store without TimescaleDB builds no io hourly.</summary>
    private static async Task<bool> HasRelationAsync(NpgsqlDataSource postgres, string name, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var probe = postgres.CreateCommand("SELECT to_regclass($1) IS NOT NULL");
        probe.CommandTimeout = timeoutSeconds;
        probe.Parameters.AddWithValue("collect." + name);
        return await probe.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static NpgsqlCommand CeilingsCommand(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, DateTime[] hours, int? limit, int timeoutSeconds)
    {
        var command = Command(postgres, sql, serverId, start, end, timeoutSeconds);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, hours);
        if (limit is int n)
        {
            command.Parameters.AddWithValue(n);
        }

        return command;
    }
}
