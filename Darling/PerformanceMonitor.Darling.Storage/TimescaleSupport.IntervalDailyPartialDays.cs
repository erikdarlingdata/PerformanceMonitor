/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #10775: the days the interval daily built from only part of a day.
/// <para><b>Why.</b> With no interval daily row for the interval hourly's partial first day D, the interval daily's own repair builds D
/// from the hours the interval hourly still holds, so the interval daily's D is partial. The day-grain daily's refresh skips D so it does
/// not read that partial row as a whole day (#10720). It found D from the interval hourly's oldest bucket as it is now, and once the
/// interval hourly's retention moves on that bucket falls on a later day, so the old D was no longer found and a later forced refresh
/// replaced the day-grain daily's totals for D with the partial ones. The skip needs every such day, not only the current one.</para>
/// <para><b>The record.</b> One <c>collect.collector_state</c> row (server 0, <see cref="IntervalDailyPartialDaysOwner"/>, key
/// <see cref="IntervalDailyPartialDaysKey"/>) holds the days as comma-joined <c>yyyy-MM-dd</c> text, so no store migration is needed. A
/// day is added by <see cref="RecordIntervalDailyPartialDayAsync"/> before the interval daily's refresh that builds it (the refresh is a
/// <c>CALL</c> that cannot run inside a transaction block, so the record cannot share a transaction with the build: written first, a
/// build that is cut short leaves a recorded day that is at worst skipped, never an unrecorded partial one). A day is cleared by
/// <see cref="ClearIntervalDailyWholeDaysAsync"/> when a later forced refresh rebuilds it from an interval hourly that holds the whole day, or
/// pruned by <see cref="ReadIntervalDailyPartialDaysAsync"/> once the interval daily no longer holds it. The row holds at most the days
/// inside the interval daily's retention.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>The <c>collect.collector_state</c> owner of the partial-day record (#10775), under server 0.</summary>
    internal const string IntervalDailyPartialDaysOwner = "interval_daily_partial_days";

    /// <summary>The state key of the record's one row (#10775).</summary>
    internal const string IntervalDailyPartialDaysKey = "days";

    private const string IntervalDailyPartialDayFormat = "yyyy-MM-dd";

    /// <summary>Adds the day in $1 to the record. A set union in one statement, so two writers do not lose each other's day.</summary>
    private const string RecordIntervalDailyPartialDaySql = $@"
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{IntervalDailyPartialDaysOwner}', '{IntervalDailyPartialDaysKey}', $1, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET
    state_value = (SELECT string_agg(d, ',' ORDER BY d)
                   FROM (SELECT DISTINCT unnest(string_to_array(s.state_value, ',') || string_to_array(EXCLUDED.state_value, ',')) AS d) AS x),
    updated_at = EXCLUDED.updated_at";

    /// <summary>Takes the days in $1 (text array) out of the record.</summary>
    private const string RemoveIntervalDailyPartialDaysSql = $@"
UPDATE collect.collector_state
SET state_value = coalesce((SELECT string_agg(d, ',' ORDER BY d)
                            FROM unnest(string_to_array(state_value, ',')) AS d
                            WHERE d <> ALL($1::text[])), ''),
    updated_at = now() AT TIME ZONE 'UTC'
WHERE server_id = 0 AND collector_name = '{IntervalDailyPartialDaysOwner}' AND state_key = '{IntervalDailyPartialDaysKey}'";

    /// <summary>Deletes the record's row once it holds no day.</summary>
    private const string DeleteEmptyIntervalDailyPartialDaysSql = $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{IntervalDailyPartialDaysOwner}' AND state_key = '{IntervalDailyPartialDaysKey}' AND state_value = ''";

    private const string ReadIntervalDailyPartialDaysSql = $@"
SELECT state_value FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{IntervalDailyPartialDaysOwner}' AND state_key = '{IntervalDailyPartialDaysKey}'";

    /// <summary>
    /// The days recorded as built from part of a day, oldest first. A day is dropped from the record here once it is both older than the
    /// interval daily's retention as of <paramref name="utcNow"/> (the wall clock when null) and below the interval daily's oldest
    /// bucket: retention drops whole chunks, so a day past the span can still be held and still be partial. A day built now comes from
    /// the interval hourly's 7 days, so it is never old enough to be dropped while its build runs.
    /// </summary>
    public static async Task<IReadOnlyList<DateTime>> ReadIntervalDailyPartialDaysAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, DateTime? utcNow = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var days = new List<DateTime>();
        using (var read = new NpgsqlCommand(ReadIntervalDailyPartialDaysSql, connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            if (await read.ExecuteScalarAsync(cancellationToken) is string text)
            {
                foreach (var part in text.Split(',', StringSplitOptions.RemoveEmptyEntries))
                {
                    if (DateTime.TryParseExact(part, IntervalDailyPartialDayFormat, CultureInfo.InvariantCulture, DateTimeStyles.None, out var day))
                    {
                        days.Add(day);
                    }
                }
            }
        }

        var cutoff = ((utcNow ?? DateTime.UtcNow) - IntervalDailyRetentionSpan).Date;
        var stale = days.Where(day => day < cutoff).ToList();
        if (stale.Count > 0)
        {
            var oldestHeld = await ReadOldestBucketOfAsync(connection, QueryStoreStatsIntervalDailyView, cancellationToken);
            stale = stale.Where(day => oldestHeld is not DateTime held || day < held).ToList();
            if (stale.Count > 0)
            {
                await RemoveIntervalDailyPartialDaysAsync(connection, stale, cancellationToken);
                days.RemoveAll(stale.Contains);
            }
        }

        days.Sort();
        return days;
    }

    /// <summary>
    /// Before the interval daily's refresh of [<paramref name="fromUtc"/>, <paramref name="toUtc"/>): records the interval hourly's partial
    /// first day D when the range reaches it, because the refresh then builds D from the hours the interval hourly holds (#10775). Returns
    /// true for the interval daily over a non-empty interval hourly, so the caller clears days after the refresh (see
    /// <see cref="ClearIntervalDailyWholeDaysAsync"/>), and false for another view. A range that starts above D builds nothing of it (the
    /// floor skips D when the interval daily holds a row for it), so nothing is recorded then.
    /// </summary>
    internal static async Task<bool> RecordIntervalDailyPartialDayAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken, DateTime? utcNow = null)
    {
        if (!string.Equals(view, QueryStoreStatsIntervalDailyView, StringComparison.Ordinal)
            || await ReadOldestBucketOfAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken) is not DateTime oldest)
        {
            return false;
        }

        if (oldest > oldest.Date && fromUtc <= oldest.Date && toUtc > oldest.Date)
        {
            /* Pruned first, so the row stays small and bounded however often the repair runs. */
            _ = await ReadIntervalDailyPartialDaysAsync(connection, cancellationToken, utcNow);
            using var record = new NpgsqlCommand(RecordIntervalDailyPartialDaySql, connection) { CommandTimeout = SetupTimeoutSeconds };
            record.Parameters.AddWithValue(oldest.Date.ToString(IntervalDailyPartialDayFormat, CultureInfo.InvariantCulture));
            await record.ExecuteNonQueryAsync(cancellationToken);
        }

        return true;
    }

    /// <summary>
    /// After a FORCED interval daily refresh of [<paramref name="fromUtc"/>, <paramref name="toUtc"/>): clears the recorded days in that
    /// range the interval hourly holds whole now (#10775). The interval hourly's oldest bucket is read here, after the refresh, because
    /// the retention only moves it up: a day the hourly holds whole after the refresh was held whole while the refresh built it, while a
    /// read taken before the refresh can sit below a chunk the retention dropped under a refresh that ran for hours, and would clear a day
    /// built from part of its hours. A plain refresh is never asked: with no invalidation over the range it rebuilds nothing, so it
    /// proves nothing about a day. The partial day D (the day of a non-midnight oldest bucket) is below that bucket and stays recorded.
    /// </summary>
    internal static async Task ClearIntervalDailyWholeDaysAsync(
        NpgsqlConnection connection, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken, DateTime? utcNow = null)
    {
        if (await ReadOldestBucketOfAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken) is not DateTime oldestAfter)
        {
            return;
        }

        var whole = (await ReadIntervalDailyPartialDaysAsync(connection, cancellationToken, utcNow))
            .Where(day => day >= fromUtc && day < toUtc && day >= oldestAfter)
            .ToList();
        if (whole.Count > 0)
        {
            await RemoveIntervalDailyPartialDaysAsync(connection, whole, cancellationToken);
        }
    }

    private static async Task RemoveIntervalDailyPartialDaysAsync(NpgsqlConnection connection, IReadOnlyList<DateTime> days, CancellationToken cancellationToken)
    {
        using (var remove = new NpgsqlCommand(RemoveIntervalDailyPartialDaysSql, connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            remove.Parameters.AddWithValue(days.Select(day => day.ToString(IntervalDailyPartialDayFormat, CultureInfo.InvariantCulture)).ToArray());
            await remove.ExecuteNonQueryAsync(cancellationToken);
        }

        using var delete = new NpgsqlCommand(DeleteEmptyIntervalDailyPartialDaysSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await delete.ExecuteNonQueryAsync(cancellationToken);
    }
}
