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
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The queries family (#12054, #12050): its own facts, then the JIT share, then the slower-database read. The JIT read takes the window's rows from
    /// <c>pg_statement_stats</c> and the statement text, the same heavy read as the family's own, and the slower-database read (one statement over the
    /// fingerprint rollup and the raw tail of every server) reads the same tables, so both run under the family deadline an on-demand pass gives them
    /// (<see cref="RunUnderTheFamilyDeadlineAsync"/>): a cut pass leaves them out with the family and removes their facts with it, rather than waiting on
    /// the store unbounded or holding up every family after it on a long window.
    /// </summary>
    private async Task ReadQueriesFamilyWithJitShareAsync(AnalysisContext context, List<Fact> facts)
    {
        await CollectQueryFactsAsync(context, facts);
        await ReadJitShareFactAsync(context, facts);
        await ReadSlowerDatabaseFactAsync(context, facts);
    }

    /// <summary>
    /// #12054: <c>PG_JIT_SHARE</c>. Reads the window's top statements through <see cref="DarlingPgStatementReader"/>, the read
    /// <c>get_pg_top_queries</c> serves, so the JIT time here is the one the tool shows: the stored cumulative JIT counters differenced over the
    /// window, NULL where the target reports none. The service's own statements are left out. <see cref="JitShareFinding.Decide"/> picks the
    /// statements whose JIT time is a large share of their execution time, and when one does the fact carries the worst one's share as its value
    /// and its queryid as its object. The execution time it is set against is that of the intervals the JIT time was differenced over (<c>JitMeasuredExecTimeMs</c>), so a window that straddles V369 does not dilute the share with intervals that reported no JIT. A window with no JIT figure (a target below PostgreSQL 15, or rows stored before V369) emits nothing.
    /// </summary>
    private async Task ReadJitShareFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(
                _postgres, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd, DarlingPgStatementReader.PgTopQueriesGridRowCap,
                includeServiceStatements: false, context.CancellationToken);

            var verdict = JitShareFinding.Decide(page.Rows.Select(r => new JitShareFinding.Statement(r.QueryId, r.JitMeasuredExecTimeMs ?? 0, r.JitTimeMs)));
            if (verdict is null) return;

            facts.Add(new Fact
            {
                Source = PgTargetSources.ConfigSource,
                Key = PgTargetFactKeys.JitShare,
                Value = verdict.WorstShare,
                ObjectName = verdict.Worst.QueryId.ToString(CultureInfo.InvariantCulture),
                ServerId = context.ServerId,
                Metadata =
                {
                    [JitShareFinding.StatementsKey] = verdict.Count,
                    [JitShareFinding.JitTimeMsKey] = verdict.Worst.JitTimeMs ?? 0,
                    [JitShareFinding.TotalExecMsKey] = verdict.Worst.TotalExecMs,
                },
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
