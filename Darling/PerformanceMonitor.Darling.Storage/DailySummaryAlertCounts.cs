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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The calendar's alert count per UTC day (#14310). Dismissing or restoring an alert changes a closed day, which
/// <see cref="DailySummaryRangeCache{TRow}"/> keeps, so a live read takes the counts from the store each time and lays them over the kept rows.
/// </summary>
public static class DailySummaryAlertCounts
{
    /// <summary>Actionable alerts per day: no dismissed rows and no recoveries. <c>$1</c> the server, <c>[$2, $3)</c> the days.</summary>
    public static readonly string CountsSql = $"""
        SELECT date_trunc('day', alert_time) AS d, COUNT(*) AS c
            FROM config_alert_log
            WHERE server_id = $1 AND alert_time >= $2 AND alert_time < $3
              AND dismissed = FALSE
              AND {AlertMetricClassifier.NotResolutionSql("metric_name")}
            GROUP BY 1
        """;

    /// <summary>The counts for <paramref name="serverId"/> over <c>[fromDate, toDate)</c>, only for the days that have one.</summary>
    public static async Task<Dictionary<DateTime, long>> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime fromDate, DateTime toDate, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        await using var command = dataSource.CreateCommand(CountsSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(fromDate.Date, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(toDate.Date, DateTimeKind.Unspecified) });

        var counts = new Dictionary<DateTime, long>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            counts[reader.GetDateTime(0)] = reader.GetInt64(1);
        }

        return counts;
    }

    /// <summary>
    /// <paramref name="rows"/> with each day's count from <paramref name="counts"/>, oldest day first. The range statement lists a day
    /// that has only alerts, so a day left with neither a count nor other evidence is dropped, and a counted day with no row is added.
    /// </summary>
    /// <param name="hasOtherEvidence">Whether anything but an alert puts the row's day in the range.</param>
    /// <param name="alertOnlyDay">The row of a day that has only alerts.</param>
    public static List<TRow> LayOver<TRow>(
        IReadOnlyList<TRow> rows,
        IReadOnlyDictionary<DateTime, long> counts,
        Func<TRow, DateTime> day,
        Func<TRow, bool> hasOtherEvidence,
        Func<TRow, long, TRow> withCount,
        Func<DateTime, long, TRow> alertOnlyDay)
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(counts);
        var held = rows.Select(row => day(row).Date).ToHashSet();
        return rows
            .Where(row => counts.ContainsKey(day(row).Date) || hasOtherEvidence(row))
            .Select(row => withCount(row, counts.GetValueOrDefault(day(row).Date)))
            .Concat(counts.Where(count => !held.Contains(count.Key)).Select(count => alertOnlyDay(count.Key, count.Value)))
            .OrderBy(day)
            .ToList();
    }

    /// <summary>Whether a range row's day is in the range for something other than an alert. A NULL <paramref name="uniqueQueries"/> is a
    /// day the rollup did not carry, which the query stats part lists, and a blocking wait can come from a source that holds no other row.</summary>
    public static bool HasOtherEvidence(long collectionRuns, int signalSourcesPresent, long? uniqueQueries, long blockingEvents) =>
        collectionRuns > 0 || signalSourcesPresent > 0 || uniqueQueries is null || blockingEvents > 0;
}
