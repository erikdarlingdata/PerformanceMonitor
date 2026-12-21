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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Drill-down for a PostgreSQL-target pass (#3542), the engine sibling of <see cref="PgDrillDownCollector"/> behind the
/// same <see cref="IDrillDownCollector"/> seam and the same walk: per finding, split the story path into keys, run the
/// drill-downs those keys ask for, keep whatever was collected when one fails, and let shutdown residue unwind to the
/// pass's one Information line (#2299).
///
/// <para>There is no <c>DeSkew</c> here: <c>pg_statement_stats</c> stamps <c>collection_time</c> host-UTC, and the SQL
/// Server twin's <c>CreationTimeClockFrameDisciplineTests</c> counts are pinned by exact file path and do not list these
/// files.</para>
/// </summary>
public sealed partial class PgTargetDrillDownCollector : IDrillDownCollector
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    public PgTargetDrillDownCollector(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
    }

    /// <summary>
    /// Enriches each finding's DrillDown dictionary based on its story path, <see cref="PgDrillDownCollector"/>'s walk with
    /// the PostgreSQL keys. The 0.5 display gate is the same: below it only a drill-down marked cheap-and-required may run.
    ///
    /// <para>#9966: the walk is <see cref="PgDrillDownCollector.EnrichEachAsync"/>. It checks the pass's token between
    /// findings (#2299), and when the context carries a <see cref="AnalysisContext.DrillDownDeadline"/> (an on-demand pass)
    /// each drill-down runs through a token that also ends at the deadline. A finding whose drill-down has not finished, or
    /// is not reached, keeps no drill-down and is named in <see cref="AnalysisContext.DrillDownsLeftOutForTime"/> by its
    /// root fact key. With no deadline (the scheduled pass) every drill-down runs to its end.</para>
    /// </summary>
    public Task EnrichFindingsAsync(List<AnalysisFinding> findings, AnalysisContext context)
    {
        ArgumentNullException.ThrowIfNull(findings);
        ArgumentNullException.ThrowIfNull(context);

        return PgDrillDownCollector.EnrichEachAsync(findings, context, EnrichFindingAsync);
    }

    /// <summary>
    /// The drill-down of one finding. Its catch does not swallow a stop from the token the flow reads, so a stop of the
    /// pass (#2299) or of the drill-down deadline (#9966) reaches <see cref="PgDrillDownCollector.EnrichEachAsync"/>.
    /// </summary>
    private async Task EnrichFindingAsync(AnalysisFinding finding, AnalysisContext context)
    {
        try
        {
            finding.DrillDown = new Dictionary<string, object>();
            /* #3859: the finding's OWN typed keys, not a re-parse of its display string — see
               AnalysisFinding.PathKeys. The PostgreSQL keys are the ones with prefixes long enough that a
               half-split key would still have looked plausible in a debugger. Same keys, same order. */
            var pathKeys = finding.PathKeys.ToHashSet(StringComparer.Ordinal);

            if (finding.Severity >= 0.5)
            {
                /* The deadlock exemplars, on either deadlock root (#3691). The regular rate never reached 5 per hour on the
                   measured population, so PG_DEADLOCK_RATE never roots a card there. What roots is the first-occurrence
                   anomaly at the 1-per-hour bar. Both facts are emitted only with a non-zero counter. */
                if (pathKeys.Contains(PgTargetFactKeys.DeadlockRate) || pathKeys.Contains(PgTargetFactKeys.AnomalyDeadlockRate))
                    await CollectDeadlockExemplarsAsync(finding, context);

                /* Lane 29 of #3691: what the buffer cache HOLDS, beside the composite that said it is short. On the
                   pressure key only — the composite scores 0 below its concerning line and ≥ 0.5 at it, so "on the
                   path" is "fired"; the shared_buffers advisory rooting alone on a quiet server is not enriched. */
                if (pathKeys.Contains(PgTargetFactKeys.BufferCachePressure))
                    await CollectBufferCompositionAsync(finding, context);

                if (pathKeys.Any(k => k.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal))
                    || pathKeys.Contains(PgTargetFactKeys.TempSpill))
                {
                    await CollectTopStatementsAsync(finding, context, pathKeys);
                }
            }

            if (finding.DrillDown.Count == 0)
                finding.DrillDown = null;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetDrillDownCollector] Drill-down failed for {StoryPath}: {ExceptionType}: {Message}",
                finding.StoryPath, ex.GetType().Name, ex.Message);
            /* Don't null out — keep whatever was collected before the error. */
        }
    }

    /// <summary>Kind-Unspecified for parameter binds — Npgsql 6+ rejects Kind-Utc against <c>timestamp</c>.</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /* ── Drill-downs, one per file. ── */

    private partial Task CollectTopStatementsAsync(AnalysisFinding finding, AnalysisContext context, HashSet<string> pathKeys);

    private partial Task CollectDeadlockExemplarsAsync(AnalysisFinding finding, AnalysisContext context);

    private partial Task CollectBufferCompositionAsync(AnalysisFinding finding, AnalysisContext context);
}
