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
    /// <see cref="PgFingerprintSignal"/>, so the tool and the analysis agree on what is flagged. #12213: only a flagged database whose extra statement time,
    /// <c>(mean - median mean) x calls</c>, reaches <see cref="PgTargetScorer.SlowerDatabaseFloorSecondsPerHour"/> per hour read is kept: the hours read run from the later of the hour the
    /// window starts in (the reader reads that first partial hour whole) and the server's first hour with a row (the read leaves out unbuilt hours) to the end of the window, at least 1.
    /// The fact is made from the kept database with the most extra time (ties: the higher multiple, then fingerprint, then database name): its multiple of the median is the value, its
    /// fingerprint the object and its database the database name. The statement and database counts cover the kept databases only, and the databases the floor left out are counted beside them.
    /// A server with no kept database emits nothing. Transaction control and session housekeeping (COMMIT, SET, SELECT $1) are not candidates, and the read is one statement per server.
    /// </summary>
    private async Task ReadSlowerDatabaseFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var slower = await DarlingPgFingerprintFleetReader.ReadSlowerDatabasesAsync(
                _postgres, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);
            if (slower.Count == 0) return;

            /* #12213: the hours read run from the later of the hour the window starts in and the server's first hour with a row (the read leaves out
               unbuilt hours, and a server that began collecting mid-window has none before it) to the window's end, so the rate divides by what the read holds. */
            var windowStartHour = new DateTime(
                context.TimeRangeStart.Year, context.TimeRangeStart.Month, context.TimeRangeStart.Day, context.TimeRangeStart.Hour, 0, 0, context.TimeRangeStart.Kind);
            var readFrom = slower[0].ServerFirstHour > windowStartHour ? slower[0].ServerFirstHour : windowStartHour;
            var windowHours = Math.Max(1.0, (context.TimeRangeEnd - readFrom).TotalHours);
            var kept = slower
                .Select(d => (Database: d, ExtraMs: (d.MeanExecTimeMs - d.MedianMeanExecTimeMs) * d.Calls))
                .Where(d => d.ExtraMs / 1_000 / windowHours >= PgTargetScorer.SlowerDatabaseFloorSecondsPerHour)
                .ToList();
            if (kept.Count == 0) return;

            var (worst, extraMs) = kept
                .OrderByDescending(d => d.ExtraMs)
                .ThenByDescending(d => d.Database.SlowerThanMedianX)
                .ThenBy(d => d.Database.Fingerprint, StringComparer.Ordinal)
                .ThenBy(d => d.Database.DatabaseName, StringComparer.Ordinal)
                .First();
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
                    [SlowerDatabaseFinding.StatementsKey] = kept.Select(d => d.Database.Fingerprint).Distinct(StringComparer.Ordinal).Count(),
                    [SlowerDatabaseFinding.DatabasesKey] = kept.Count,
                    [SlowerDatabaseFinding.LeftOutByFloorKey] = slower.Count - kept.Count,
                    [SlowerDatabaseFinding.ExtraMsKey] = extraMs,
                    [SlowerDatabaseFinding.ExtraSecondsPerHourKey] = extraMs / 1_000 / windowHours,
                    [SlowerDatabaseFinding.WindowHoursKey] = windowHours,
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
