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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>One projected hour the ceilings are judged on (#10533): its CPU percent, SQL Server and other processes together, in the
/// unit of the limit.</summary>
public sealed record CeilingHour(DateTime HourUtc, double CpuPercent);

/// <summary>One lookback hour's CPU split (#10533): SQL Server's and the other processes' CPU percent, and the SQL Server CPU time in
/// milliseconds that the consumers' CPU is a share of. An hour with no SQL Server CPU time gives its consumers no share.</summary>
public sealed record CeilingSplitHour(DateTime HourUtc, double SqlServerPercent, double OtherProcessPercent, double SqlServerCpuMs);

/// <summary>One consumer's CPU in one lookback hour (#10533). <paramref name="Kind"/> is "query" or "procedure", <paramref name="Key"/>
/// identifies it (a query hash or an object), <paramref name="Label"/> is what a reader is shown.</summary>
public sealed record ConsumerHourSample(DateTime HourUtc, string Kind, string Key, string Label, double CpuMs);

/// <summary>What the ceilings are asked for (#10533). <paramref name="Hours"/> are the projected hours over the lookahead at the
/// queries multiplier applied. <paramref name="Split"/> and <paramref name="Consumers"/> are the lookback's hours. <paramref name="HourOfWeek"/>
/// keys an hour on the clock the projection keyed its hours on, UTC when null.</summary>
public sealed record CeilingsRequest(
    IReadOnlyList<CeilingHour> Hours,
    double LimitPercent,
    IReadOnlyList<CeilingSplitHour> Split,
    IReadOnlyList<ConsumerHourSample> Consumers,
    double QueriesMultiplier,
    int LookaheadDays,
    Func<DateTime, int>? HourOfWeek = null,
    int ConsumersShown = CeilingsEngine.DefaultConsumersShown);

/// <summary>
/// The SQL Server and other-process split over the crossing hours (#10533), null when they hold no split with CPU in it. The two shares add
/// to 100. <paramref name="FloorCrossingUtc"/> is the first projected hour the other processes alone reach the limit in, with every SQL Server
/// CPU removed, judged only on the hours of the week with a split sampled, or null when the floor stays under it there.
/// </summary>
public sealed record CeilingSplit(
    double SqlServerSharePercent,
    double OtherProcessSharePercent,
    int SplitHours,
    DateTime? FloorCrossingUtc,
    string Sentence);

/// <summary>
/// One consumer's ceiling (#10533): where the crossing moves if it cost nothing. <paramref name="CrossingUtc"/> is the first projected hour
/// still at or over the limit without it, null when the limit is not reached in the lookahead (<paramref name="Clears"/>). It is never
/// earlier than the crossing, because removing work only lowers each hour.
/// </summary>
public sealed record ConsumerCeiling(
    string Kind,
    string Key,
    string Label,
    double CpuMs,
    double ShareOfSqlServerCpuPercent,
    DateTime? CrossingUtc,
    bool Clears,
    string Sentence);

/// <summary>
/// The ceilings answer (#10533). With no projected hour at or over the limit, <paramref name="NothingToRecommend"/> is true, the sentence
/// says no change is needed and the rest is empty. Otherwise <paramref name="CrossingUtc"/> is the first hour at or over the limit,
/// <paramref name="CrossingHours"/> counts the projected hours at or over it, and their hours of the week are the only lookback hours
/// the split and the consumers are counted in.
/// </summary>
public sealed record CeilingsResult(
    bool NothingToRecommend,
    DateTime? CrossingUtc,
    int CrossingHours,
    string Sentence,
    CeilingSplit? Split,
    IReadOnlyList<ConsumerCeiling> Consumers);

/// <summary>
/// PerfCast v2 ceilings (#10533): for a projected crossing, the top consumers in the crossing hours of the week and the most that removing
/// each could buy. A ceiling is where the crossing moves if that consumer cost nothing. No fix does better than removing the work, so a
/// ceiling cannot overstate, and it ranks the candidates without estimating any fix's effect. Pure: the caller reads the store.
/// <para>Each projected hour's CPU is split by its hour of the week: SQL Server's share of the CPU in the lookback hours at that hour of the
/// week, and each consumer's share of that SQL Server CPU time, at most all of it. Removing a consumer lowers the hour by its share of SQL
/// Server's share, so what is left is never under the other-process floor. An hour of the week with no split sampled is not lowered.</para>
/// </summary>
public static class CeilingsEngine
{
    /// <summary>Consumers listed by default, ranked by ceiling.</summary>
    public const int DefaultConsumersShown = 10;

    /// <summary>The other-process share of the crossing hours' CPU at which the answer leads with the split: tuning SQL Server cannot move
    /// the crossing far.</summary>
    public const double OtherProcessLargeShare = 0.5;

    /// <summary>The ceilings for one projection. Hours with no value at or over the limit, an empty list included, are the nothing to recommend
    /// answer, so a caller with no projection to judge (no history) gives no ceilings rather than calling this.</summary>
    public static CeilingsResult Compute(CeilingsRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var hourOfWeek = request.HourOfWeek ?? (Func<DateTime, int>)CpuHeadroomEngine.HourOfWeek;
        var hours = request.Hours
            .Where(h => double.IsFinite(h.CpuPercent))
            .OrderBy(h => h.HourUtc)
            .ToList();
        double limit = request.LimitPercent;
        var crossingHours = hours.Where(h => h.CpuPercent >= limit).ToList();
        if (crossingHours.Count == 0)
        {
            return new CeilingsResult(true, null, 0, NothingSentence(request.QueriesMultiplier, request.LookaheadDays), null, []);
        }

        var crossing = crossingHours[0].HourUtc;
        var weekHours = crossingHours.Select(h => hourOfWeek(h.HourUtc)).ToHashSet();

        /* Only the lookback hours at the crossing hours' hours of the week count, for the split and for the consumers. */
        var split = request.Split
            .Where(s => weekHours.Contains(hourOfWeek(s.HourUtc))
                && double.IsFinite(s.SqlServerPercent) && double.IsFinite(s.OtherProcessPercent) && double.IsFinite(s.SqlServerCpuMs))
            .ToList();
        var consumers = request.Consumers
            .Where(c => weekHours.Contains(hourOfWeek(c.HourUtc)) && double.IsFinite(c.CpuMs) && c.CpuMs > 0)
            .ToList();

        // SQL Server's share of the CPU by hour of the week, and the SQL Server CPU time the consumers are a share of.
        var sqlShare = new Dictionary<int, double>();
        var sqlMs = new Dictionary<int, double>();
        foreach (var g in split.GroupBy(s => hourOfWeek(s.HourUtc)))
        {
            double sql = g.Sum(s => Math.Max(s.SqlServerPercent, 0));
            double other = g.Sum(s => Math.Max(s.OtherProcessPercent, 0));
            if (sql + other > 0)
            {
                sqlShare[g.Key] = sql / (sql + other);
            }

            sqlMs[g.Key] = g.Sum(s => Math.Max(s.SqlServerCpuMs, 0));
        }

        double ShareOf(int week) => sqlShare.TryGetValue(week, out var s) ? s : 0.0;

        // The first projected hour still at or over the limit with each hour lowered by removed(hour of the week), a fraction of its CPU.
        DateTime? CrossingWithout(Func<int, double> removed) =>
            hours.FirstOrDefault(h => h.CpuPercent * (1.0 - Math.Clamp(removed(hourOfWeek(h.HourUtc)), 0.0, 1.0)) >= limit)?.HourUtc;

        /* The floor is judged only on the hours of the week with a split sampled: an hour with none is not lowered for any consumer, but is
           never said to be reached by the other processes alone. */
        var floorCrossing = hours.FirstOrDefault(h => sqlShare.ContainsKey(hourOfWeek(h.HourUtc))
            && h.CpuPercent * (1.0 - ShareOf(hourOfWeek(h.HourUtc))) >= limit)?.HourUtc;
        double sqlTotal = split.Sum(s => Math.Max(s.SqlServerPercent, 0));
        double otherTotal = split.Sum(s => Math.Max(s.OtherProcessPercent, 0));
        double otherShare = sqlTotal + otherTotal > 0 ? otherTotal / (sqlTotal + otherTotal) : 0.0;
        int unsampled = weekHours.Count(w => !sqlShare.ContainsKey(w));
        // The two shares shown add to 100: SQL Server's is the rest of the other processes' rounded share.
        double otherPercent = Math.Round(100.0 * otherShare, 1);
        double sqlPercent = Math.Round(100.0 - otherPercent, 1);
        var splitNode = sqlTotal + otherTotal <= 0
            ? null
            : new CeilingSplit(
                sqlPercent,
                otherPercent,
                split.Count,
                floorCrossing,
                SplitSentence(sqlPercent, otherPercent, otherShare, floorCrossing, crossing, unsampled, weekHours.Count, request.LookaheadDays));

        var ceilings = consumers
            .GroupBy(c => (c.Kind, c.Key))
            .Select(g =>
            {
                // The consumer's share of the SQL Server CPU time by hour of the week, at most all of it.
                var byWeek = g.GroupBy(c => hourOfWeek(c.HourUtc))
                    .ToDictionary(w => w.Key, w => sqlMs.TryGetValue(w.Key, out var ms) && ms > 0 ? Math.Min(w.Sum(c => c.CpuMs) / ms, 1.0) : 0.0);
                var moved = CrossingWithout(week => ShareOf(week) * (byWeek.TryGetValue(week, out var f) ? f : 0.0));
                double cpuMs = g.Sum(c => c.CpuMs);
                double totalSqlMs = sqlMs.Values.Sum();
                double sharePercent = totalSqlMs > 0 ? Math.Round(100.0 * Math.Min(cpuMs / totalSqlMs, 1.0), 1) : 0.0;
                var label = g.OrderByDescending(c => c.HourUtc).First().Label;
                return new ConsumerCeiling(g.Key.Kind, g.Key.Key, label, Math.Round(cpuMs, 1), sharePercent, moved, moved is null,
                    CeilingSentence(g.Key.Kind, crossing, moved, request.LookaheadDays));
            })
            // Ranked by ceiling: a consumer whose removal clears the lookahead first, then the latest crossing, then the most CPU.
            .OrderBy(c => c.Clears ? 0 : 1)
            .ThenByDescending(c => c.CrossingUtc ?? DateTime.MaxValue)
            .ThenByDescending(c => c.CpuMs)
            .ThenBy(c => c.Kind, StringComparer.Ordinal)
            .ThenBy(c => c.Key, StringComparer.Ordinal)
            .Take(Math.Max(request.ConsumersShown, 0))
            .ToList();

        string sentence = splitNode is not null && (floorCrossing is not null || otherShare >= OtherProcessLargeShare)
            ? splitNode.Sentence
            : ceilings.Count == 0
                ? string.Create(CultureInfo.InvariantCulture, $"The limit is first reached at {crossing:MM-dd HH:mm} UTC. No query or procedure CPU was collected in the crossing hours of the week, so no ceiling is given.")
                : string.Create(CultureInfo.InvariantCulture, $"The limit is first reached at {crossing:MM-dd HH:mm} UTC. {ceilings[0].Sentence}");
        return new CeilingsResult(false, crossing, crossingHours.Count, sentence, splitNode, ceilings);
    }

    /// <summary>The lookahead in words: whole weeks as weeks, else days.</summary>
    internal static string LookaheadWords(int days) => days % 7 == 0
        ? string.Create(CultureInfo.InvariantCulture, $"{days / 7} week{(days == 7 ? "" : "s")}")
        : string.Create(CultureInfo.InvariantCulture, $"{days} day{(days == 1 ? "" : "s")}");

    private static string NothingSentence(double multiplier, int lookaheadDays) =>
        string.Create(CultureInfo.InvariantCulture, $"No change needed for {multiplier:0.0#}x queries within {LookaheadWords(lookaheadDays)}: the limit is not reached.");

    private static string SplitSentence(
        double sqlPercent, double otherPercent, double otherShare, DateTime? floorCrossing, DateTime crossing, int unsampled, int weekHours, int lookaheadDays)
    {
        string split = string.Create(CultureInfo.InvariantCulture, $"In the crossing hours SQL Server uses {sqlPercent:0.0}% of the CPU and other processes {otherPercent:0.0}%.");
        if (unsampled > 0)
        {
            split += string.Create(CultureInfo.InvariantCulture, $" {unsampled} of the {weekHours} crossing hours of the week have no split sampled, so no ceiling lowers them.");
        }

        if (floorCrossing is { } f)
        {
            return string.Create(CultureInfo.InvariantCulture, $"Other processes alone reach the limit at {f:MM-dd HH:mm} UTC, so no SQL Server tuning clears it. {split}");
        }

        if (otherShare >= OtherProcessLargeShare)
        {
            return string.Create(CultureInfo.InvariantCulture, $"Tuning SQL Server cannot move the crossing far: other processes use most of the CPU in the crossing hours. {split}");
        }

        // With every crossing hour of the week split, removing all SQL Server CPU leaves only the floor, which stays under the limit.
        return unsampled == 0
            ? string.Create(CultureInfo.InvariantCulture, $"Removing all SQL Server CPU clears the limit within {LookaheadWords(lookaheadDays)}, from {crossing:MM-dd HH:mm} UTC. {split}")
            : split;
    }

    private static string CeilingSentence(string kind, DateTime crossing, DateTime? moved, int lookaheadDays) => moved switch
    {
        null => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing, the limit is not reached within {LookaheadWords(lookaheadDays)}, from {crossing:MM-dd HH:mm} UTC."),
        { } m when m == crossing => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing, the crossing stays at {crossing:MM-dd HH:mm} UTC."),
        { } m => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing, the crossing moves from {crossing:MM-dd HH:mm} to {m:MM-dd HH:mm} UTC."),
    };
}
