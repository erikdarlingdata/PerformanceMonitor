/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13117: the Query Store duration trend from <see cref="QueryStoreTrendHourly.Table"/>, each interval counted once. The Viewer, the web chart and
/// get_query_store_duration_trend read it here. Hours the table does not hold for the server come from <c>query_store_interval_wide</c> in the same snapshot.
/// </summary>
public static class QueryStoreTrendHourlyRead
{
    /// <summary>What a surface calls this source, beside <see cref="QueryStoreTrendRouting.SourceWord"/>'s words.</summary>
    public const string SourceWord = "interval totals";

    /// <summary>The most closed hours read from the interval table. More of them (a fill still running) cost more than the older route.</summary>
    public const int MaxClosedHoursFromIntervalTable = 6;

    /// <summary>A statement of this read gets at most this long, so a slow try adds no more than that before the older route answers.</summary>
    internal const int MaxStatementSeconds = 15;

    /// <summary>One Query Store interval start. The rates are NULL where the covered time is unknown or under 60 seconds.</summary>
    public readonly record struct Point(
        DateTime IntervalStartUtc, double? DurationMsPerSecond, double? ExecutionsPerSecond, long? Executions, double? CoveredSeconds, DateTime? IntervalEndUtc);

    /// <summary>The rung makes the table and its ledger column in one transaction, so the table's name proves the version.</summary>
    private const string ExistsSql = "SELECT to_regclass('" + QueryStoreTrendHourly.Table + "') IS NOT NULL";

    /// <summary>
    /// $1 server, $2 range start: the hours the table answers, the hours the interval table must, how many of those are closed, and whether both tables
    /// reach the start. The hours begin a day early for an interval that straddles the start (#13035), and end an hour ahead for a collector clock that is.
    /// </summary>
    private const string HoursSql = @"
WITH clock AS
(
    SELECT date_trunc('hour', timezone('UTC', now())) AS open_hour
),
hours AS
(
    SELECT
        g.hour,
        EXISTS (SELECT 1 FROM collect.query_store_compose_stamp_hours AS h WHERE h.hour = g.hour)
        AND NOT EXISTS
            (
                SELECT 1
                FROM collect.query_store_compose_stamp_built AS b
                WHERE b.server_id = $1
                AND   b.hour = g.hour
                AND   b.trend_built_seq IS DISTINCT FROM b.late_seq
            ) AS built
    FROM clock
    CROSS JOIN LATERAL generate_series(date_trunc('hour', $2 - interval '1 day'), clock.open_hour + interval '1 hour', interval '1 hour') AS g(hour)
)
SELECT
    coalesce(array_agg(hours.hour) FILTER (WHERE hours.built), '{}') AS built_hours,
    coalesce(array_agg(hours.hour) FILTER (WHERE NOT hours.built), '{}') AS other_hours,
    count(*) FILTER (WHERE NOT hours.built AND hours.hour < (SELECT open_hour FROM clock)) AS other_closed_hours,
    coalesce((SELECT min(h.hour) <= $2 FROM collect.query_store_compose_stamp_hours AS h), false)
    AND EXISTS (SELECT 1 FROM collect.query_store_interval_wide_coverage AS c WHERE c.server_id = $1 AND c.filled_since <= $2)
    AND NOT EXISTS (SELECT 1 FROM collect.query_store_interval_wide_pending AS p WHERE p.server_id = $1) AS reaches_start
FROM hours";

    private const string StraddlesStart = @"interval_start_time_utc >= $2 - interval '1 day'
           AND (interval_start_time_utc >= $2 OR interval_end_time_utc > $2)
           AND interval_start_time_utc < $3";

    /// <summary>
    /// $1 server, $2/$3 range, $4 databases or NULL, $5 the built hours as <see cref="PeriodRuns"/> binds them, $6 the other hours. A row with no interval start gives a point with no time,
    /// and the reader then leaves the range to the older route. The interval table is read per run of hours with the bounds the hourly build uses.
    /// </summary>
    internal static string PointsSql(IReadOnlyCollection<DateTime> builtHours) => $@"
WITH {QueryStoreTrendOpenInterval.Ctes},
parts AS
(
    SELECT
        t.database_name,
        t.interval_start_time_utc AS point_time,
        t.interval_end_time_utc,
        t.last_collection_time AS snapshot_time,
        t.ec_sum,
        t.dur_wsum
    FROM collect.query_store_trend_hourly AS t
    WHERE t.server_id = $1
    AND   {PeriodRuns.Predicate("t.hour", 5, builtHours, TimeSpan.FromHours(1))}
    AND   ($4::text[] IS NULL OR t.database_name = ANY($4))
    AND   (({StraddlesStart})
           OR (t.interval_start_time_utc IS NULL AND t.last_collection_time >= $2))

    UNION ALL

    SELECT w.*
    FROM
    (
        /* Neighbouring hours are one read, because each read scans more than a day of first_execution_time around its hours. */
        SELECT
            MIN(numbered.hour) AS from_hour,
            MAX(numbered.hour) + interval '1 hour' AS to_hour
        FROM
        (
            SELECT
                u.hour,
                u.hour - ROW_NUMBER() OVER (ORDER BY u.hour) * interval '1 hour' AS run
            FROM unnest($6) AS u(hour)
        ) AS numbered
        GROUP BY numbered.run
    ) AS o
    CROSS JOIN LATERAL
    (
        SELECT
            f.database_name,
            f.interval_start_time_utc,
            f.interval_end_time_utc,
            MAX(f.collection_time) AS last_collection_time,
            SUM(f.execution_count) AS ec_sum,
            SUM(f.avg_duration_us * f.execution_count) AS dur_wsum
        FROM collect.query_store_interval_wide AS f
        WHERE f.server_id = $1
        AND   f.collection_time >= o.from_hour
        AND   f.collection_time < o.to_hour
        AND   f.first_execution_time >= o.from_hour - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
        AND   f.first_execution_time <= o.to_hour + {QueryStoreIntervalWide.FirstExecUpperSlackSql}
        AND   ($4::text[] IS NULL OR f.database_name = ANY($4))
        AND   (({StraddlesStart})
               OR (f.interval_start_time_utc IS NULL AND f.collection_time >= $2))
        GROUP BY f.database_name, f.interval_start_time_utc, f.interval_end_time_utc
    ) AS w
),
{QueryStoreTrendOpenInterval.PerDatabaseSql("parts", "SUM(p.dur_wsum) / 1000.0", "SUM(p.ec_sum)", " AND ($4::text[] IS NULL OR database_name = ANY($4))")},
points AS
(
    SELECT
        point_time,
        MAX(interval_end_time_utc) AS interval_end,
        SUM(duration_ms) AS total_duration_ms,
        SUM(executions) AS total_executions,
        SUM(stored_executions) AS stored_executions,
        /* #4765: the interval's own length. A point that stored no end keeps the gap to the previous point. */
        COALESCE(
            extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))),
            extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time))))
        ) AS interval_seconds,
        /* #13895: the shortest covered time of the databases whose interval was not read after its end or that holds a part of a skipped range (#13927). NULL when there is none. */
        MIN(open_covered_seconds) AS covered_seconds
    FROM per_database
    GROUP BY point_time
),
rated AS
(
    SELECT
        point_time,
        interval_end,
        total_duration_ms,
        total_executions,
        stored_executions,
        /* #8575: a rate over under 60 seconds is noise. One open database under that leaves the point unrated. */
        CASE WHEN covered_seconds IS NULL OR covered_seconds >= 60 THEN interval_seconds END AS interval_seconds,
        covered_seconds
    FROM points
)
SELECT
    point_time,
    CAST(CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS double precision) AS duration_ms_per_second,
    CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS double precision) / CAST(interval_seconds AS double precision) END AS executions_per_second,
    CAST(stored_executions AS bigint) AS execution_count,
    CAST(covered_seconds AS double precision) AS covered_seconds,
    interval_end
FROM rated
ORDER BY point_time NULLS FIRST";

    /// <summary>
    /// The points of [<paramref name="startUtc"/>, <paramref name="endUtc"/>), or null where the older route answers: no table, a start before the
    /// tables' history, too many hours not built, no index for the hours not built, a row with no interval start, or a failed read, which
    /// <paramref name="onFailed"/> gets for the caller's log. An empty list is a quiet range.
    /// </summary>
    public static async Task<IReadOnlyList<Point>?> TryReadAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        int commandTimeoutSeconds, Action<Exception>? onFailed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        commandTimeoutSeconds = commandTimeoutSeconds == 0 ? MaxStatementSeconds : Math.Min(commandTimeoutSeconds, MaxStatementSeconds);

        try
        {
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            await using (var exists = new NpgsqlCommand(ExistsSql, connection) { CommandTimeout = commandTimeoutSeconds })
            {
                if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return null;
                }
            }

            /* One snapshot, so a row that moves to a later hour is read in one of the two and never in both. */
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
            await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction) { CommandTimeout = commandTimeoutSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* Built in the background after a start. Without it the open hour alone reads every row the interval table holds. */
            if (!await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, transaction, QueryStoreBackgroundIndexes.WideServerFirstExec, commandTimeoutSeconds, cancellationToken))
            {
                return null;
            }

            DateTime[] builtHours;
            DateTime[] otherHours;
            await using (var hours = new NpgsqlCommand(HoursSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
            {
                hours.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                hours.Parameters.Add(Timestamp(startUtc));
                await using var reader = await hours.ExecuteReaderAsync(cancellationToken);
                await reader.ReadAsync(cancellationToken);
                if (!reader.GetBoolean(3) || reader.GetInt64(2) > MaxClosedHoursFromIntervalTable)
                {
                    return null;
                }

                builtHours = reader.GetFieldValue<DateTime[]>(0);
                otherHours = reader.GetFieldValue<DateTime[]>(1);
            }

            await using var command = new NpgsqlCommand(PointsSql(builtHours), connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Timestamp(startUtc));
            command.Parameters.Add(Timestamp(endUtc));
            command.Parameters.Add(databases.Parameter());
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = PeriodRuns.Values(builtHours, TimeSpan.FromHours(1)) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = otherHours });

            var points = new List<Point>();
            await using var rows = await command.ExecuteReaderAsync(cancellationToken);
            while (await rows.ReadAsync(cancellationToken))
            {
                if (rows.IsDBNull(0))
                {
                    return null;
                }

                points.Add(new Point(
                    rows.GetDateTime(0),
                    rows.IsDBNull(1) ? null : rows.GetDouble(1),
                    rows.IsDBNull(2) ? null : rows.GetDouble(2),
                    rows.IsDBNull(3) ? null : rows.GetInt64(3),
                    rows.IsDBNull(4) ? null : rows.GetDouble(4),
                    rows.IsDBNull(5) ? null : rows.GetDateTime(5)));
            }

            return points;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            onFailed?.Invoke(ex);
            return null;
        }
    }

    private static NpgsqlParameter<DateTime> Timestamp(DateTime value) =>
        new() { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) };
}
