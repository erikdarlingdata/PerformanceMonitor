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

/// <summary>
/// #12052: the decision behind <see cref="PgTargetFactKeys.SequenceHeadroom"/>. It grades every stored sequence with the same
/// <see cref="PgSequenceHeadroom.Evaluate"/> that <c>get_pg_sequence_capacity</c> uses, so the analysis result and the read cannot
/// disagree, and fires on the worst band: a warning or a critical one. A cycling sequence, an unreadable one and one with no
/// bounded range have no figure and never fire.
/// </summary>
public static class PgSequenceHeadroomFinding
{
    /// <summary>The hours of stored captures read, the same as the read's default <c>hours_back</c>. The collector runs daily.</summary>
    public const int WindowHours = 168;

    /// <summary>The sequence the fact is about and the band it reached.</summary>
    /// <param name="Rank">1 for a warning, 2 for a critical band (<see cref="PgSequenceHeadroom.Rank"/>).</param>
    /// <param name="AtRisk">How many sequences are in the warning band or worse.</param>
    public sealed record Decision(
        int Rank, DarlingPgSequenceCapacityReader.PgSequenceRow Worst, PgSequenceHeadroomResult Result, int AtRisk);

    /// <summary>The worst band over <paramref name="rows"/> (the newest row per sequence), or null when no gradable sequence is at the warning band.</summary>
    public static Decision? Decide(IEnumerable<DarlingPgSequenceCapacityReader.PgSequenceRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        var graded = rows
            .Select(r => (Row: r, Result: PgSequenceHeadroom.Evaluate(
                r.LastValue, r.MinValue, r.MaxValue, r.IncrementBy, r.Cycle, r.Readable, r.ColumnType,
                r.FirstValue, r.FirstAt, r.CapturedAt)))
            .Where(g => g.Result.Status == "ok" && PgSequenceHeadroom.Rank(g.Result.Band) >= 1)
            .ToList();
        if (graded.Count == 0)
            return null;

        var worst = graded
            .OrderByDescending(g => PgSequenceHeadroom.Rank(g.Result.Band))
            .ThenByDescending(g => g.Result.PercentUsed)
            .ThenBy(g => g.Row.DatabaseName, StringComparer.Ordinal)
            .ThenBy(g => g.Row.SchemaName, StringComparer.Ordinal)
            .ThenBy(g => g.Row.SequenceName, StringComparer.Ordinal)
            .First();
        return new Decision(PgSequenceHeadroom.Rank(worst.Result.Band), worst.Row, worst.Result, graded.Count);
    }

    /// <summary>The fact for <paramref name="decision"/>: Value is the band rank, the figures ride in the metadata.</summary>
    public static Fact ToFact(Decision decision, int serverId)
    {
        ArgumentNullException.ThrowIfNull(decision);

        var row = decision.Worst;
        var owner = row.OwnerTable is null ? string.Empty : $" ({row.OwnerSchema}.{row.OwnerTable}.{row.OwnerColumn})";
        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.SequenceHeadroom,
            Value = decision.Rank,
            ServerId = serverId,
            DatabaseName = row.DatabaseName,
            ObjectName = $"{row.SchemaName}.{row.SequenceName}{owner}",
        };
        if (decision.Result.PercentUsed is { } percent)
            fact.Metadata[PgTargetAdvice.SequencePercentUsedKey] = Math.Round(percent, 2);
        if (decision.Result.DaysToExhaustion is { } days)
            fact.Metadata[PgTargetAdvice.SequenceDaysToExhaustionKey] = Math.Round(days, 1);
        fact.Metadata[PgTargetAdvice.SequencesAtRiskKey] = decision.AtRisk;
        fact.Metadata[PgTargetAdvice.SequenceLimitedByColumnKey] = decision.Result.LimitedBy switch { "column" => 1, "both" => 2, _ => 0 };
        return fact;
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12052: <c>PG_SEQUENCE_HEADROOM</c>. Reads the stored sequence captures of the last <see cref="PgSequenceHeadroomFinding.WindowHours"/>
    /// hours ending at the analysis window's end through <see cref="DarlingPgSequenceCapacityReader"/> (bounded below on
    /// <c>collection_time</c>, the newest row per sequence) and emits one fact for the worst band. No capture, or none at the
    /// warning band, emits nothing.
    /// </summary>
    private async Task ReadSequenceHeadroomFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var end = context.TimeRangeEnd;
            var rows = await DarlingPgSequenceCapacityReader.ReadAsync(
                _postgres, context.ServerId, end.AddHours(-PgSequenceHeadroomFinding.WindowHours), end, null, context.CancellationToken);

            if (PgSequenceHeadroomFinding.Decide(rows) is { } decision)
                facts.Add(PgSequenceHeadroomFinding.ToFact(decision, context.ServerId));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
