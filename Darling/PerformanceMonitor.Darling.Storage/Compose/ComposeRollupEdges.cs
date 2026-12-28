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
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One arm of a rollup panel's FROM item. <paramref name="FromClause"/> is a rollup relation under the fact alias, read over
/// <c>[FromUtc, ToUtc)</c>, or null for the raw rows. The raw arm that reaches the window's end includes it.</summary>
internal sealed record ComposeRollupLeg(string? FromClause, DateTime FromUtc, DateTime ToUtc, TimeSpan Grain, bool IncludesEnd = false);

/// <summary>
/// How a panel on the hourly or daily rollup covers its window (#13400): the rollup's whole buckets, then a finer rollup and the raw rows
/// for the partial edges and for what the rollup does not hold yet. A panel with no bucket finer than a day reads the hourly's whole days from
/// the io daily (#13613). The legs never overlap, so each hour has one source.
/// </summary>
/// <param name="Legs">The arms to read, or null when the route's own relation is read as it is.</param>
/// <param name="KeepsUnmeasuredRows">The rollup keeps rows with an interval of 0 (the superseded hourly), so its raw rows do too.</param>
/// <param name="Notice">What of the window is not counted, or null when it is covered whole.</param>
internal sealed record ComposeRollupEdges(IReadOnlyList<ComposeRollupLeg>? Legs, bool KeepsUnmeasuredRows, string? Notice)
{
    /// <summary>The end of the last bucket when the rollup counts it whole, past the window's end. Null when the count stops at the window's end.</summary>
    public DateTime? CountedToUtc { get; init; }

    private static readonly Regex s_collectRelation = new(@"\bcollect\.([a-z0-9_]+)", RegexOptions.CultureInvariant);

    /// <summary>The fewest whole days an hourly route reads from the io daily (#13613). For one day the hours are few enough to read.</summary>
    internal const int MinWholeDays = 2;

    /// <summary>The edges of a rollup route over the window, or null for a route that is not a rollup. <paramref name="dayGrain"/> is true for a
    /// panel that draws nothing finer than a UTC day.</summary>
    public static ComposeRollupEdges? For(
        string sourceTable, ComposeRoute route, DateTime startUtc, DateTime endUtc, DateTime nowUtc, RollupAvailability rollups, RollupCoverage coverage,
        bool dayGrain)
    {
        if (!route.IsCagg || route.CaggFromClause is null || ComposeCaggCatalog.For(sourceTable) is not { } cagg)
        {
            return null;
        }

        var daily = route.Tier == ComposeSourceTier.Daily;
        var grain = daily ? TimeSpan.FromDays(1) : TimeSpan.FromHours(1);
        var tier = daily ? "daily" : "hourly";
        var unit = daily ? "day" : "hour";

        /* The last relation the clause names is the one that serves the newest buckets. */
        if (CeilingOf(route.CaggFromClause, coverage) is not DateTime ceiling)
        {
            return new ComposeRollupEdges(null, false, $"This panel reads the {tier} summary, and its newest {unit}s can be missing.")
            {
                CountedToUtc = PastEnd(endUtc, grain),
            };
        }

        /* Query Store raw rows are running totals that need the interval dedup, so its rollup stands alone. */
        var splices = ComposeHybridColumns.GroupColumns.ContainsKey(sourceTable);
        var raw = splices && coverage.RawOldestOf(sourceTable) is DateTime oldest ? Later(oldest, nowUtc - TimescaleSupport.RawRetentionSpan) : DateTime.MaxValue;
        var finer = new List<ComposeRollupLeg>();
        var hourly = splices && daily ? HourlySource.For(cagg, rollups, coverage, nowUtc) : null;

        void Fill(DateTime from, DateTime to)
        {
            /* #13617: an age-based HeldFrom is not on the hour, and only whole hours are held. */
            var start = hourly is null ? to : from >= hourly.HeldFrom ? from : Ceiling(hourly.HeldFrom, TimeSpan.FromHours(1));
            if (hourly is null || start >= to)
            {
                FillRaw(from, to);
                return;
            }

            if (from < start)
            {
                FillRaw(from, start);
            }

            Split(hourly.ClauseFrom(start), hourly.Ceiling, TimeSpan.FromHours(1), start, to, t => t >= raw, FillRaw, finer);
        }

        void FillRaw(DateTime from, DateTime to)
        {
            from = Later(from, raw);
            if (from < to)
            {
                finer.Add(new ComposeRollupLeg(null, from, to, TimeSpan.Zero, to == endUtc));
            }
        }

        Split(route.CaggFromClause, ceiling, grain, startUtc, endUtc, t => t >= raw || (hourly is not null && t >= hourly.HeldFrom), Fill, finer);
        if (dayGrain && splices && !daily)
        {
            ReadWholeDaysFromDaily(cagg, route, coverage, startUtc, finer);
        }

        var legs = finer.OrderBy(l => l.FromUtc).ToList();
        var whole = legs is [{ } only] && only.FromClause == route.CaggFromClause;
        var newest = NewestRelation(hourly?.ClauseFrom(nowUtc) ?? route.CaggFromClause);
        var countedTo = legs.Count > 0 && legs[^1] is { FromClause: not null } last && last.ToUtc == endUtc ? PastEnd(endUtc, last.Grain) : null;
        return new ComposeRollupEdges(
            legs.Count == 0 || whole ? null : legs,
            string.Equals(newest, cagg.HourlyView, StringComparison.Ordinal) || string.Equals(newest, cagg.DailyView, StringComparison.Ordinal),
            NoticeFor(legs, tier, unit, startUtc, endUtc, countedTo))
        {
            CountedToUtc = countedTo,
        };
    }

    /// <summary>#13613: cuts the hourly leg into hours, the whole days <see cref="RollupCoverage.IoWholeDays"/> gives, and hours. Only days on which the
    /// route's relation reads the io hourly, the io daily's own source, so both give the same numbers.</summary>
    private static void ReadWholeDaysFromDaily(
        ComposeCaggInfo cagg, ComposeRoute route, RollupCoverage coverage, DateTime startUtc, List<ComposeRollupLeg> legs)
    {
        var at = legs.FindIndex(l => l.FromClause == route.CaggFromClause);
        if (at < 0
            || TimescaleSupport.SuccessorOf(cagg.HourlyView) is not string intervalHourly
            || TimescaleSupport.SuccessorDailyOf(intervalHourly) is not string intervalDaily
            || !string.Equals(NewestRelation(route.CaggFromClause!), TimescaleSupport.IoSuccessorOf(intervalHourly), StringComparison.Ordinal))
        {
            return;
        }

        /* A stitched relation reads the io hourly only from its last boundary up. */
        var hours = legs[at];
        var ioFrom = Later(hours.FromUtc, route.StitchBoundaryUtc ?? hours.FromUtc);
        if (coverage.HourlyStitchIoLegOf(cagg.HourlyView, startUtc) is { } ioLeg)
        {
            ioFrom = Later(ioFrom, ioLeg.Boundary);
        }

        if (coverage.IoWholeDays(intervalDaily, ioFrom, hours.ToUtc) is not { } days || days.To - days.From < TimeSpan.FromDays(MinWholeDays))
        {
            return;
        }

        legs.RemoveAt(at);
        if (hours.FromUtc < days.From)
        {
            legs.Add(hours with { ToUtc = days.From });
        }

        legs.Add(new ComposeRollupLeg(
            $"{PgSchemaGenerator.CollectSchema}.{TimescaleSupport.IoDailyOf(intervalDaily)} AS {ComposeRoute.FactAlias}", days.From, days.To, TimeSpan.FromDays(1)));
        if (days.To < hours.ToUtc)
        {
            legs.Add(hours with { FromUtc = days.To });
        }
    }

    /// <summary>The whole buckets of one rollup inside <c>[from, to)</c> as a leg, with <paramref name="fill"/> asked for what is left at each side.
    /// The last bucket is taken whole, past <paramref name="to"/>, only when nothing finer holds its start.</summary>
    private static void Split(
        string clause, DateTime ceiling, TimeSpan grain, DateTime from, DateTime to, Func<DateTime, bool> finerHolds, Action<DateTime, DateTime> fill,
        List<ComposeRollupLeg> legs)
    {
        var first = Floor(from, grain) is var floor && floor == from ? from : floor + grain;
        var top = Earlier(Floor(ceiling, grain), to);
        var lastBucket = Floor(to, grain);
        if (lastBucket < top && finerHolds(Later(lastBucket, from)))
        {
            top = lastBucket;
        }

        if (first >= top)
        {
            fill(from, to);
            return;
        }

        if (from < first)
        {
            fill(from, first);
        }

        legs.Add(new ComposeRollupLeg(clause, first, top, grain));
        if (top < to)
        {
            fill(top, to);
        }
    }

    private static string? NoticeFor(
        List<ComposeRollupLeg> legs, string tier, string unit, DateTime startUtc, DateTime endUtc, DateTime? countedTo)
    {
        if (legs.Count == 0)
        {
            return $"No whole {unit} of the {tier} summary is in this range. It holds whole {unit}s only, so choose a range that covers at least one.";
        }

        var parts = new List<string>();
        var covered = startUtc;
        foreach (var leg in legs)
        {
            if (leg.FromUtc > covered)
            {
                parts.Add($"Not counted: {Utc(covered)} to {Utc(leg.FromUtc)} UTC.");
            }

            covered = leg.ToUtc;
        }

        if (covered < endUtc)
        {
            parts.Add($"Not counted: {Utc(covered)} to {Utc(endUtc)} UTC.");
        }

        if (countedTo is DateTime to)
        {
            parts.Add($"The last {(legs[^1].Grain == TimeSpan.FromHours(1) ? "hour" : "day")} is counted whole, to {Utc(to)} UTC.");
        }

        return parts.Count == 0 ? null : string.Join(' ', parts);
    }

    private static string Utc(DateTime instant) => instant.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);

    private static string NewestRelation(string fromClause) => s_collectRelation.Matches(fromClause)[^1].Groups[1].Value;

    private static DateTime? CeilingOf(string fromClause, RollupCoverage coverage) => coverage.WholeThrough(NewestRelation(fromClause));

    private static DateTime Floor(DateTime instant, TimeSpan grain) => instant.AddTicks(-(instant.Ticks % grain.Ticks));

    private static DateTime Ceiling(DateTime instant, TimeSpan grain) => Floor(instant, grain) is var floor && floor == instant ? instant : floor + grain;

    /// <summary>The end of the bucket that holds <paramref name="endUtc"/>, or null when the window ends on a bucket's edge.</summary>
    private static DateTime? PastEnd(DateTime endUtc, TimeSpan grain) => Ceiling(endUtc, grain) is var past && past == endUtc ? null : past;

    private static DateTime Later(DateTime a, DateTime b) => a > b ? a : b;

    private static DateTime Earlier(DateTime a, DateTime b) => a < b ? a : b;

    /// <summary>The hourly rollup that fills what the daily does not hold.</summary>
    private sealed record HourlySource(DateTime HeldFrom, DateTime Ceiling, Func<DateTime, string> ClauseFrom)
    {
        public static HourlySource? For(ComposeCaggInfo cagg, RollupAvailability rollups, RollupCoverage coverage, DateTime nowUtc)
        {
            if (!rollups.Has(cagg.HourlyView) || coverage.For(cagg.HourlyView, cagg.DailyView).HourlyFloorUtc is not DateTime floor)
            {
                return null;
            }

            string Clause(DateTime from) => coverage.StitchedRelationSql(
                coverage.IoServedHourlyFor(cagg.HourlyView, from), ComposeRoute.FactAlias, from, RollupCoverage.StitchTier.Hourly);

            var heldFrom = Later(floor, nowUtc - ComposeSourceRouter.HourlyRouteMaxAge);
            return CeilingOf(Clause(nowUtc), coverage) is DateTime ceiling ? new HourlySource(heldFrom, ceiling, Clause) : null;
        }
    }
}
