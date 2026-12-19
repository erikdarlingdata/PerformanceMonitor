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
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12130: the <c>corruption</c> family of <c>pg_log_events</c> (SQLSTATE XX001 and XX002), one row per database: the events in the
    /// window, counted once each by <c>raw_line_hash</c> (a tail read that overlaps the last one stores a line again), and the newest
    /// message with its time. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC). The window test is the cancel read's:
    /// <c>occurred_at</c> inside it and the row collected inside it.
    /// </summary>
    public const string PgTargetCorruptionEventsSql = @"
WITH in_window AS (
    SELECT DISTINCT ON (e.raw_line_hash)
        e.database_name,
        e.occurred_at,
        e.message
    FROM pg_log_events AS e
    WHERE e.server_id = $1
    AND   e.occurred_at > $2
    AND   e.occurred_at <= $3
    AND   e.collection_time >= $2
    AND   e.family = 'corruption'
    AND   e.raw_line_hash IS NOT NULL
    ORDER BY e.raw_line_hash, e.collection_time
)
SELECT
    w.database_name,
    CAST(count(*) AS bigint) AS events,
    max(w.occurred_at) AS last_at,
    (array_agg(w.message ORDER BY w.occurred_at DESC))[1] AS last_message
FROM in_window AS w
GROUP BY w.database_name";

    /* What the server names in these messages, in its own English wording: `invalid page in block 4 of relation base/16384/16385`,
       `could not read block 4 in file ""base/16384/16385"": read only 0 of 8192 bytes`, `index ""orders_pk"" contains unexpected zero page
       at block 0`. Best effort for the advice only: the family is judged by the SQLSTATE, so a message in another language still
       counts as an event and simply names nothing. */
    private static readonly Regex s_corruptionBlock = new(
        @"\bblock (?<block>\d+)\b", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_corruptionObject = new(
        @"\bof relation (?<rel>[^\s:;,]+)|\bin file ""(?<file>[^""]+)""|\bindex ""(?<index>[^""]+)""",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>The relation file, file or index a stored corruption message names, and its block number, either null when it names none.</summary>
    internal static (string? Object, long? Block) LiftCorruptionTarget(string? message)
    {
        if (string.IsNullOrEmpty(message)) return (null, null);

        var obj = s_corruptionObject.Match(message);
        var name = !obj.Success ? null
            : obj.Groups["rel"].Success ? obj.Groups["rel"].Value
            : obj.Groups["file"].Success ? obj.Groups["file"].Value
            : obj.Groups["index"].Value;

        var block = s_corruptionBlock.Match(message);
        long? number = block.Success && long.TryParse(block.Groups["block"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;
        return (name, number);
    }

    /// <summary>
    /// #12130: <c>PG_CORRUPTION_LOG_EVENTS</c>, one fact for the server: the window's events summed over every database
    /// (<see cref="PgTargetCorruptionEventsSql"/>), <see cref="Fact.DatabaseName"/> the database with the most, <see cref="Fact.ObjectName"/>
    /// and <c>block</c> from the newest message across all of them. No fact when the window holds none, which is also what a log with no
    /// SQLSTATE produces, because nothing is classified there.
    /// </summary>
    private async Task AddCorruptionLogEventsFactAsync(AnalysisContext context, List<Fact> facts)
    {
        long total = 0, topCount = 0;
        int affected = 0;
        string? topDatabase = null, newestMessage = null;
        var newestAt = DateTime.MinValue;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            using var cmd = new NpgsqlCommand(PgTargetCorruptionEventsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var name = reader.IsDBNull(0) ? null : reader.GetString(0);
                var events = ToInt64(reader.GetValue(1));
                if (events <= 0) continue;

                total += events;
                affected++;
                if (events > topCount)
                {
                    topCount = events;
                    topDatabase = name;
                }

                var at = reader.IsDBNull(2) ? DateTime.MinValue : reader.GetDateTime(2);
                if (newestMessage is null || at > newestAt)
                {
                    newestAt = at;
                    newestMessage = reader.IsDBNull(3) ? null : reader.GetString(3);
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return;
        }

        if (total <= 0) return;

        var (target, block) = LiftCorruptionTarget(newestMessage);
        var fact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.CorruptionLogEvents,
            Value = total,
            ServerId = context.ServerId,
            DatabaseName = topDatabase,
            ObjectName = target,
            Metadata =
            {
                ["databases_affected"] = affected,
                ["top_database_count"] = topCount,
                ["window_hours"] = (context.TimeRangeEnd - context.TimeRangeStart).TotalHours,
            },
        };
        if (block is { } b)
            fact.Metadata["block"] = b;
        facts.Add(fact);
    }
}
