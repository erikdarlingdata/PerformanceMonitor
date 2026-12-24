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
    /// The queries family (#12054, #12050): its own facts, then the JIT share, then the slower-database read. Both later reads hit the same
    /// heavy tables, so they run under the family deadline an on-demand pass gives (<see cref="RunUnderTheFamilyDeadlineAsync"/>).
    /// </summary>
    private async Task ReadQueriesFamilyWithJitShareAsync(AnalysisContext context, List<Fact> facts)
    {
        await CollectQueryFactsAsync(context, facts);
        await ReadJitShareFactAsync(context, facts);
        await ReadSlowerDatabaseFactAsync(context, facts);
    }

    /// <summary>
    /// #12054: <c>PG_JIT_SHARE</c>. Reads top statements through <see cref="DarlingPgStatementReader"/> (the <c>get_pg_top_queries</c>
    /// read, so JIT time matches the tool), leaving out the service's own. <see cref="JitShareFinding.Decide"/> picks those with a
    /// large JIT share of <c>JitMeasuredExecTimeMs</c> (only intervals that reported JIT, so a window straddling V369 is not diluted).
    /// No JIT figure (below PostgreSQL 15, or rows before V369) emits nothing.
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
