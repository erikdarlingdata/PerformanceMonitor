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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12131: the decision behind <see cref="PgTargetFactKeys.InvalidIndex"/>. It takes the invalid indexes
/// <see cref="DarlingPgIndexUsageReader.GetInvalidIndexesAsync"/> returns, which read <c>is_valid</c> and <c>is_ready</c> as
/// <c>get_pg_index_usage</c> does. The two-sample rule is the read's, because only it sees both samples.
/// </summary>
public static class PgTargetInvalidIndexFinding
{
    /// <summary>The collector whose samples the rule reads, and whose effective interval is the rule's gap.</summary>
    public const string CollectorName = "pg_index_usage_stats";

    /// <summary>The fact's key figures for a ranked index: its size, and 1 when it is not ready.</summary>
    public static Fact? ToFact(IReadOnlyList<DarlingPgIndexUsageReader.PgInvalidIndexRow> rows, int serverId)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (rows.Count == 0)
            return null;

        /* Largest first, the order the read gives: the biggest dead index costs the most disk and write work, and it names the card. */
        var ordered = rows.OrderByDescending(r => r.IndexBytes).ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ThenBy(r => r.SchemaName, StringComparer.Ordinal).ThenBy(r => r.IndexName, StringComparer.Ordinal).ToList();
        var top = ordered[0];
        var notReady = ordered.Count(r => !r.IsReady);
        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.InvalidIndex,
            Value = ordered.Count,
            ServerId = serverId,
            DatabaseName = top.DatabaseName,
            ObjectName = Name(top),
        };
        fact.Metadata[PgTargetAdvice.InvalidIndexNotReadyKey] = notReady;
        fact.Metadata[PgTargetAdvice.InvalidIndexReadyKey] = ordered.Count - notReady;
        foreach (var r in ordered.Take(FactRanked.MaxObjects))
        {
            fact.Ranked.Add(new RankedObject(
                Name(r), r.DatabaseName, Math.Max(r.IndexBytes, 0),
                new Dictionary<string, double>(StringComparer.Ordinal)
                {
                    [PgTargetAdvice.InvalidIndexFigureNotReady] = r.IsReady ? 0 : 1,
                    [PgTargetAdvice.InvalidIndexFigureBytes] = r.IndexBytes,
                    [PgTargetAdvice.InvalidIndexFigureAttached] = r.IsAttached == true ? 1 : 0,
                },
                PgRelationName.From(r.SchemaName, r.IndexName)));
        }

        return fact;
    }

    /// <summary><c>schema.index ON table</c>: what <c>DROP INDEX</c> takes, then the table the index is on.</summary>
    public static string Name(DarlingPgIndexUsageReader.PgInvalidIndexRow r) =>
        $"{r.SchemaName}.{r.IndexName}{PgTargetAdvice.InvalidIndexTableSeparator}{r.TableName}";
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>The collector's schedule overrides for this server and the fleet, the two levels the scheduler layers (<c>PgLatestValueBounds</c> reads the same table).</summary>
    private const string InvalidIndexScheduleSql = @"
SELECT server_id, frequency_minutes
FROM config_collector_schedules
WHERE collector_name = $1
AND   (server_id = $2 OR server_id IS NULL)";

    /// <summary>A collector's effective interval on this server: the server's override, else the fleet's, else the default. Read on <paramref name="connection"/> when the caller holds one (#13139).</summary>
    private async Task<int> ReadCollectorIntervalMinutesAsync(string collectorName, AnalysisContext context, NpgsqlConnection? connection = null)
    {
        int? perServer = null;
        int? fleet = null;
        await using (var schedule = connection is null ? _postgres.CreateCommand(InvalidIndexScheduleSql) : new NpgsqlCommand(InvalidIndexScheduleSql, connection))
        {
            schedule.CommandTimeout = PgFactCollector.FactCommandTimeoutSeconds;
            schedule.Parameters.AddWithValue(collectorName);
            schedule.Parameters.AddWithValue(context.ServerId);
            await using var reader = await schedule.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                int? frequency = reader.IsDBNull(1) ? null : reader.GetInt32(1);
                if (reader.IsDBNull(0))
                    fleet = frequency;
                else
                    perServer = frequency;
            }
        }

        return CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            CollectorScheduleDefaults.ResolveFrequencyMinutes(collectorName, perServer, fleet));
    }

    /// <summary>
    /// #12131: <c>PG_INVALID_INDEX</c>. An index must be invalid in the newest stored sample of its database and in an older sample at least
    /// half a collection interval before it. A running <c>CREATE INDEX CONCURRENTLY</c> also leaves an invalid index and one sample cannot tell
    /// a build from a failure (samples are stamped with their real start time, so two daily samples are often a little under a day apart).
    /// The interval is the collector's effective schedule (server override, else fleet, else the daily default), and both samples lie inside
    /// its latest-value lookback.
    /// </summary>
    private async Task ReadInvalidIndexFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var interval = await ReadCollectorIntervalMinutesAsync(PgTargetInvalidIndexFinding.CollectorName, context);
            var end = context.TimeRangeEnd;
            var lookback = AnalysisContext.LatestValueLookbackFor(interval)!.Value;
            var rows = await DarlingPgIndexUsageReader.GetInvalidIndexesAsync(
                _postgres, context.ServerId, end - lookback, end, interval, context.CancellationToken);

            if (PgTargetInvalidIndexFinding.ToFact(rows, context.ServerId) is { } fact)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
