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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12050: <c>PG_SLOWER_DATABASE</c>. Reads, through <see cref="DarlingPgFingerprintFleetReader.ReadSlowerDatabasesAsync"/>, the databases of
    /// this server that <c>get_query_fleet_summary</c>'s PostgreSQL arm flags (<c>slower_than_median_x</c>): the same entries and the same
    /// <see cref="PgFingerprintSignal"/>, so the tool and the analysis agree. When one or more are flagged the fact carries the worst one's multiple of the
    /// median as its value, its fingerprint as its object and its database as its database name. A server with no flagged database emits nothing. Transaction
    /// control and session housekeeping (COMMIT, SET, SELECT $1) are not candidates, and the read is one statement per server.
    /// </summary>
    private async Task ReadSlowerDatabaseFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var slower = await DarlingPgFingerprintFleetReader.ReadSlowerDatabasesAsync(
                _postgres, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);
            if (slower.Count == 0) return;

            var worst = slower[0];
            facts.Add(new Fact
            {
                /* A measured symptom of statement timing, so the source the bad actors use: on the config source the engine would treat it as a
                   setting (a config advisory, filed under "PostgreSQL settings", a standing state to the recurrence labeler). */
                Source = PgTargetSources.QueriesSource,
                Key = PgTargetFactKeys.SlowerDatabase,
                Value = worst.SlowerThanMedianX,
                ObjectName = worst.Fingerprint,
                DatabaseName = worst.DatabaseName,
                ServerId = context.ServerId,
                Metadata =
                {
                    [SlowerDatabaseFinding.StatementsKey] = slower.Select(d => d.Fingerprint).Distinct(StringComparer.Ordinal).Count(),
                    [SlowerDatabaseFinding.DatabasesKey] = slower.Count,
                    [SlowerDatabaseFinding.MeanExecMsKey] = worst.MeanExecTimeMs,
                    [SlowerDatabaseFinding.MedianMeanExecMsKey] = worst.MedianMeanExecTimeMs,
                    [SlowerDatabaseFinding.CallsKey] = worst.Calls,
                    [SlowerDatabaseFinding.ComparedEntriesKey] = worst.ComparedEntries,
                    [SlowerDatabaseFinding.MinCallsKey] = PgFingerprintSignal.MinCalls,
                    [SlowerDatabaseFinding.MinRatioKey] = PgFingerprintSignal.MinRatio,
                },
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
