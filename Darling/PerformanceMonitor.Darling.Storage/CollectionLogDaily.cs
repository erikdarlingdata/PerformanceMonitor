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
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V359 (#11247): <c>collect.collection_log_daily</c>, the per-day run and error counts of <c>collect.collection_log</c> that the Daily
/// Summary's <c>coll</c> family reads for the closed days of its window. One row per (server, closed day). The read plans only the chunks
/// of the days the table does not hold (the head of the window, a gap, today), so a 366-day window no longer plans every raw chunk.
///
/// <para><b>What a row holds.</b> <c>runs</c> and <c>errs</c> of the day, with the raw arm's own filter
/// (<see cref="CollectionCycleRow.NotCycleRowSql"/>, the filter <see cref="CollectionLogHourly"/> bakes into every hourly row). A day with no run
/// for a server holds a row with <c>runs = 0</c>, so the stored run of days stays contiguous across a quiet day; the read filters
/// <c>runs &gt; 0</c> so its rows equal the raw read's (which has no row for an empty day).</para>
///
/// <para><b>How it is kept.</b> <see cref="RollUpAsync"/> runs after <see cref="CollectionLogHourly.RollUpAsync"/>. It finds the closed days
/// the table lacks with an indexed read of the primary key, then stores one day per statement (so each statement's bounds are plain
/// parameters and only that day's chunks are planned): the day's hourly rows wherever the hourly table covers an hour (an hour with no hourly
/// row for the server reads raw, the rule the read uses), and the raw log only for the hours it does not cover. So a steady pass reads 24 hourly
/// rows per server, and only the first backfill of days older than the hourly table reads raw. A day is stored once its last hour is
/// <see cref="CollectionLogHourly.RecomputeHours"/> old, the hourly rollup's grace for a late writer. The trim deletes the days whose raw rows
/// the raw retention may have removed.</para>
///
/// <para><b>Read run.</b> <see cref="ReadRunAsync"/> returns the contiguous run of stored days inside a window as <c>[lo, hi)</c>. The statement binds
/// them as plain parameters, so its raw arms outside the run plan only their own chunks.</para>
/// </summary>
public static class CollectionLogDaily
{
    /// <summary>The schema version of the rung that creates the table.</summary>
    public const int Version = 359;

    /// <summary>The rung's script: the table only. An older build never reads it, so a rollback needs nothing.</summary>
    public const string MigrationSql = @"
CREATE TABLE IF NOT EXISTS collect.collection_log_daily
(
    server_id integer NOT NULL,
    day timestamp NOT NULL,
    runs bigint NOT NULL,
    errs bigint NOT NULL,
    CONSTRAINT pk_collection_log_daily PRIMARY KEY (server_id, day)
);";

    /// <summary>Command timeout of each statement of a pass.</summary>
    public const int PassTimeoutSeconds = 120;

    /// <summary>The pass's own slice of the housekeeping budget.</summary>
    public static readonly TimeSpan PassSliceBudget = TimeSpan.FromSeconds(PassTimeoutSeconds);

    /// <summary>Days the raw retention's purge may remove between two passes, kept clear of the stored days.</summary>
    private const int PurgeMarginDays = 1;

    /// <summary>
    /// The first whole day a stored row may name: the whole day must be in raw, so it is the day after the oldest raw row
    /// (or that instant when it is a midnight) and the day after <see cref="DarlingRetentionHorizons.CollectionLogRetentionDays"/> back,
    /// the later of the two, plus <see cref="PurgeMarginDays"/> so a purge between two passes cannot remove the raw rows of a stored day. The purge
    /// drops chunks or deletes rows older than its own cutoff, so the oldest raw row is the horizon that holds, not the constant alone.
    /// </summary>
    public static DateTime FirstStorableDay(DateTime? oldestRawUtc, DateTime nowUtc)
    {
        var constant = CeilingDay(DarlingRetentionHorizons.CollectionLogHorizon(nowUtc));
        var actual = oldestRawUtc.HasValue ? CeilingDay(oldestRawUtc.Value) : DateTime.MaxValue.Date.AddDays(-PurgeMarginDays - 1);
        return (actual > constant ? actual : constant).AddDays(PurgeMarginDays);
    }

    /// <summary>The first midnight at or after <paramref name="value"/>, as naive UTC.</summary>
    public static DateTime CeilingDay(DateTime value)
    {
        var day = new DateTime(value.Year, value.Month, value.Day, 0, 0, 0, DateTimeKind.Unspecified);
        return value > day ? day.AddDays(1) : day;
    }

    /// <summary>The end of the newest closed day: the day whose last hour is <see cref="CollectionLogHourly.RecomputeHours"/> old is closed.</summary>
    public static DateTime ClosedDaysEnd(DateTime nowUtc)
    {
        var cut = nowUtc.AddHours(-CollectionLogHourly.RecomputeHours);
        return new DateTime(cut.Year, cut.Month, cut.Day, 0, 0, 0, DateTimeKind.Unspecified);
    }

    /// <summary>The oldest hour the hourly table can hold at <paramref name="nowUtc"/>: the statement's <c>$6</c>.</summary>
    public static DateTime HourlyFloor(DateTime nowUtc) =>
        new DateTime(nowUtc.Year, nowUtc.Month, nowUtc.Day, nowUtc.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-CollectionLogHourly.RetentionHours);

    /// <summary>The oldest raw row the counts read (the cycle rows are not counted), or null when there is none. An ordered index probe.</summary>
    internal const string OldestRawSql = $@"
SELECT x.collection_time FROM collect.collection_log AS x WHERE x.{CollectionCycleRow.NotCycleRowSql} ORDER BY x.collection_time LIMIT 1;";

    /// <summary>
    /// The closed days from <c>$1</c> to <c>$2</c> (exclusive) that some monitored server has no stored row for, newest first: an
    /// existence probe of the primary key per (server, day), nothing read from the raw log or the hourly table.
    /// </summary>
    internal const string MissingDaysSql = @"
SELECT g.d
FROM generate_series($1::timestamp, $2::timestamp - INTERVAL '1 day', INTERVAL '1 day') AS g(d)
WHERE EXISTS
(
    SELECT 1
    FROM config.config_monitored_servers AS c
    WHERE NOT EXISTS (SELECT 1 FROM collect.collection_log_daily AS x WHERE x.server_id = c.server_id AND x.day = g.d)
)
ORDER BY g.d DESC;";

    /// <summary>
    /// One day's rows for every monitored server that has none: <c>$1</c> the day, <c>$2</c> the day's end. The hourly table's rows
    /// where it covers an hour for the server (<c>hr</c>), the raw log only for the (server, hour) pairs it does not (<c>unc</c>, one bounded probe
    /// per pair, <c>OFFSET 0</c> so the planner does not flatten it into a scan of the day), and a row with zero runs for a server with neither. The raw
    /// filter is <see cref="CollectionCycleRow.NotCycleRowSql"/>, which every hourly row also carries.
    /// </summary>
    internal static readonly string StoreDaySql = $@"
WITH srv AS
(
    SELECT c.server_id
    FROM config.config_monitored_servers AS c
    WHERE NOT EXISTS (SELECT 1 FROM collect.collection_log_daily AS x WHERE x.server_id = c.server_id AND x.day = $1::timestamp)
),
hr AS MATERIALIZED
(
    SELECT h.server_id, h.hour_start, SUM(h.total_runs) AS runs, SUM(h.error_count) AS errs
    FROM collect.collection_log_hourly AS h
    WHERE h.hour_start >= $1::timestamp AND h.hour_start < $2::timestamp
    AND   h.server_id IN (SELECT s.server_id FROM srv AS s)
    GROUP BY h.server_id, h.hour_start
),
unc AS MATERIALIZED
(
    SELECT s.server_id, g.hour_start
    FROM srv AS s
    CROSS JOIN generate_series($1::timestamp, $2::timestamp - INTERVAL '1 hour', INTERVAL '1 hour') AS g(hour_start)
    WHERE NOT EXISTS (SELECT 1 FROM hr AS r WHERE r.server_id = s.server_id AND r.hour_start = g.hour_start)
),
rw AS
(
    SELECT u.server_id, l.runs, l.errs
    FROM unc AS u
    CROSS JOIN LATERAL
    (
        SELECT COUNT(*) AS runs, COUNT(*) FILTER (WHERE y.status = 'ERROR') AS errs
        FROM
        (
            SELECT x.status
            FROM v_collection_log AS x
            WHERE x.server_id = u.server_id
            AND   x.collection_time >= u.hour_start AND x.collection_time < u.hour_start + INTERVAL '1 hour'
            AND   x.collection_time >= $1::timestamp AND x.collection_time < $2::timestamp
            AND   x.{CollectionCycleRow.NotCycleRowSql}
            OFFSET 0
        ) AS y
    ) AS l
)
INSERT INTO collect.collection_log_daily (server_id, day, runs, errs)
SELECT s.server_id, $1::timestamp, COALESCE(SUM(p.runs), 0)::bigint, COALESCE(SUM(p.errs), 0)::bigint
FROM srv AS s
LEFT JOIN
(
    SELECT r.server_id, r.runs, r.errs FROM hr AS r
    UNION ALL
    SELECT w.server_id, w.runs, w.errs FROM rw AS w
) AS p ON p.server_id = s.server_id
GROUP BY s.server_id
ON CONFLICT (server_id, day) DO NOTHING;";

    /// <summary>The trim: stored days before <c>$1</c>, whose raw rows the raw retention may have removed.</summary>
    internal const string TrimSql = @"
DELETE FROM collect.collection_log_daily WHERE day < $1::timestamp;";

    /// <summary>What a pass did: days stored (one statement each), rows inserted, rows trimmed.</summary>
    public readonly record struct RollUpResult(int DaysStored, int RowsStored, int RowsTrimmed);

    /// <summary>
    /// One pass, on the connection the hourly pass used. Trims first (a trimmed day must not be answered), then stores each missing closed day
    /// from <see cref="FirstStorableDay"/> on, newest first, until the token is canceled. One Information line when it stored or trimmed rows.
    /// Each day is its own autocommit statement, so a cancel keeps the days stored before it and the next pass stores the days it lacks.
    /// <paramref name="afterDayStored"/> is called with the number of days stored so far after each day that stored rows, for a caller that cancels at a known point.
    /// </summary>
    public static async Task<RollUpResult> RollUpAsync(
        NpgsqlConnection connection, DateTime nowUtc, ILogger? logger, CancellationToken cancellationToken, Action<int>? afterDayStored = null)
    {
        DateTime? oldestRaw = null;
        await using (var oldest = new NpgsqlCommand(OldestRawSql, connection) { CommandTimeout = PassTimeoutSeconds })
        {
            var value = await oldest.ExecuteScalarAsync(cancellationToken);
            if (value is DateTime moment)
            {
                oldestRaw = moment;
            }
        }

        var first = FirstStorableDay(oldestRaw, nowUtc);
        var end = ClosedDaysEnd(nowUtc);

        int trimmed;
        await using (var trim = new NpgsqlCommand(TrimSql, connection) { CommandTimeout = PassTimeoutSeconds })
        {
            trim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = first });
            trimmed = await trim.ExecuteNonQueryAsync(cancellationToken);
        }

        var missing = new List<DateTime>();
        if (first < end)
        {
            await using var find = new NpgsqlCommand(MissingDaysSql, connection) { CommandTimeout = PassTimeoutSeconds };
            find.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = first });
            find.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
            await using var reader = await find.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                missing.Add(reader.GetDateTime(0));
            }
        }

        var days = 0;
        var rows = 0;
        foreach (var day in missing)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await using var store = new NpgsqlCommand(StoreDaySql, connection) { CommandTimeout = PassTimeoutSeconds };
            store.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = day });
            store.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = day.AddDays(1) });
            var inserted = await store.ExecuteNonQueryAsync(cancellationToken);
            if (inserted > 0)
            {
                days++;
                rows += inserted;
                afterDayStored?.Invoke(days);
            }
        }

        var result = new RollUpResult(days, rows, trimmed);
        if (rows > 0 || trimmed > 0)
        {
            logger?.LogInformation("collection_log_daily stored {Rows} rows for {Days} days and trimmed {Trimmed} rows", rows, days, trimmed);
        }

        return result;
    }

    /// <summary>The caller's read: <c>$1</c> server, <c>$2</c> window start, <c>$3</c> window end. The first stored day inside the window and
    /// the end of the contiguous run of days from it; an empty table gives <c>lo = hi = $2</c>.</summary>
    internal const string ReadRunSql = @"
WITH st AS MATERIALIZED
(
    /* #11682: s.day < $3 is the end bound the index and chunk exclusion can use. The interval form beside it keeps the whole-day rule. */
    SELECT s.day FROM collect.collection_log_daily AS s
    WHERE s.server_id = $1 AND s.day >= $2 AND s.day < $3 AND s.day + INTERVAL '1 day' <= $3
),
l AS (SELECT MIN(st.day) AS lo FROM st)
SELECT COALESCE(l.lo, $2) AS lo,
       COALESCE((SELECT MIN(a.day) + INTERVAL '1 day' FROM st AS a
                 WHERE a.day >= l.lo AND NOT EXISTS (SELECT 1 FROM st AS b WHERE b.day = a.day + INTERVAL '1 day')), $2) AS hi
FROM l;";

    /// <summary>The three values the Daily Summary statement binds beyond <c>$1</c> to <c>$5</c>: <c>$6</c> the hourly floor, <c>$7</c> the first
    /// stored day, <c>$8</c> the end of the stored run.</summary>
    public readonly record struct Run(DateTime HourlyFloor, DateTime Lo, DateTime Hi);

    /// <summary>
    /// Opens the transaction both statements of a Daily Summary read run in: <c>REPEATABLE READ READ ONLY</c>, so a writer pass or trim between the run read and
    /// the statement cannot move a stored day out from under the run, and <c>plan_cache_mode = force_custom_plan</c> for it, so the statement is planned
    /// with its bound values whatever the connection prepares (a generic plan holds every raw chunk). Dispose or commit it after the statement.
    /// </summary>
    public static async Task<NpgsqlTransaction> BeginReadAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var settings = new NpgsqlCommand("SET TRANSACTION READ ONLY; SET LOCAL plan_cache_mode = force_custom_plan;", connection, transaction);
        settings.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        await settings.ExecuteNonQueryAsync(cancellationToken);
        return transaction;
    }

    /// <summary>Binds <c>$5</c> to <c>$8</c> after <c>$1</c> to <c>$4</c>: <c>$5</c> is the master-scope list when the caller bound it
    /// (<paramref name="listBound"/>) and a typed NULL otherwise, so the statement's parameters stay numbered without a gap.</summary>
    public static void BindRun(NpgsqlParameterCollection parameters, Run run, bool listBound)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        if (!listBound)
        {
            parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        }

        parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = run.HourlyFloor });
        parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = run.Lo });
        parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = run.Hi });
    }

    /// <summary>
    /// The run of stored days for <paramref name="serverId"/> inside <c>[startUtc, endUtc)</c>, with the hourly floor, on the transaction
    /// <see cref="BeginReadAsync"/> opened. Every executor of the Daily Summary statement calls it first and binds the three values.
    /// </summary>
    public static async Task<Run> ReadRunAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime startUtc, DateTime endUtc, DateTime nowUtc, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ReadRunSql, connection, transaction);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new Run(HourlyFloor(nowUtc), reader.GetDateTime(0), reader.GetDateTime(1));
    }
}
