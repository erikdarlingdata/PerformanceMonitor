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

    /// <summary>
    /// One kind's CPU per UTC hour (collection_time's hour, worker time in microseconds summed and turned to milliseconds) at the hours in
    /// $4 inside [$2, $3), with the PerfCast consumer reader's filters. Each hour is its own range on collection_time, so the read stays
    /// on the crossing hours' rows. Consumers are grouped by their whole key. The $5 consumers with the most CPU over those hours are
    /// listed per hour with the key and its first <see cref="CeilingsLabelLength"/> characters as the label, and every other consumer's
    /// CPU is one rest row per hour (rest true, key and label null). A NULL or negative delta is left out, a zero is a measured zero.
    /// </summary>
    private static string CeilingsConsumerSql(string relation, string key, string filter) => $@"
WITH hours AS (
    SELECT DISTINCT h.hour_utc
    FROM unnest($4::timestamp[]) AS h(hour_utc)
    WHERE h.hour_utc >= date_trunc('hour', $2::timestamp)
    AND   h.hour_utc < $3
),
per AS (
    SELECT
        h.hour_utc,
        {key} AS consumer_key,
        sum(s.delta_worker_time)::double precision / 1000.0 AS cpu_ms
    FROM hours AS h
    JOIN {relation} AS s
      ON  s.server_id = $1
      AND s.collection_time >= h.hour_utc
      AND s.collection_time < h.hour_utc + interval '1 hour'
    WHERE s.collection_time >= $2
    AND   s.collection_time < $3
    AND   s.delta_worker_time >= 0
    AND   s.sample_interval_seconds IS DISTINCT FROM 0
    AND   {filter}
    GROUP BY h.hour_utc, {key}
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

    /// <summary>Query CPU by query hash, from query_stats.</summary>
    internal static readonly string CeilingsQuerySql = CeilingsConsumerSql("collect.query_stats", "s.query_hash", "s.query_hash IS NOT NULL");

    /// <summary>Procedure CPU by database.schema.name (the same procedure in two databases is two consumers), from procedure_stats.</summary>
    internal static readonly string CeilingsProcedureSql = CeilingsConsumerSql(
        "collect.procedure_stats", "coalesce(s.database_name, '') || '.' || coalesce(s.schema_name, '') || '.' || s.object_name", "s.object_name IS NOT NULL");

    /// <summary>
    /// Reads one server's hourly CPU split and its query and procedure CPU per UTC hour inside [<paramref name="start"/>,
    /// <paramref name="end"/>), at <paramref name="hoursUtc"/> only (the lookback hours at the crossing hours of the week, on the clock the
    /// projection keyed them on). Query and procedure CPU is read only at the hours the split returned, the hours that hold a SQL Server
    /// CPU sample: those are the hours the ceilings engine matches, so the top consumers are ranked over matched hours only, and a CPU
    /// collection gap cannot fill the list with consumers the engine then drops. Rows are bounded: at most the hours given times
    /// <paramref name="consumersPerKind"/> plus one per kind.
    /// </summary>
    public static async Task<HeadroomCeilingsRead> ReadCeilingsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> hoursUtc, int consumersPerKind,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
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

        foreach (var (kind, sql) in new[] { (QueryKind, CeilingsQuerySql), (ProcedureKind, CeilingsProcedureSql) })
        {
            await using var command = CeilingsCommand(postgres, sql, serverId, start, end, matchedHours, Math.Max(consumersPerKind, 0), commandTimeoutSeconds);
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
