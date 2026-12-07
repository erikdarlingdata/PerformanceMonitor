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

/// <summary>One projected hour the ceilings are judged on (#10533): the projected SQL Server CPU percent of the box at the queries
/// multiplier, the hours <see cref="CpuHeadroomEngine"/> projects (each hour's p95 of SQL Server CPU). Other-process CPU is not in it
/// and is never added to or subtracted from it.</summary>
public sealed record CeilingHour(DateTime HourUtc, double CpuPercent);

/// <summary>One lookback hour's CPU (#10533): SQL Server's and the other processes' mean CPU percent of the box in that UTC hour. An
/// hour with both finite is a SQL Server CPU sample. It never changes a ceiling: it decides which consumer hours are matched and gives
/// the split shown as context.</summary>
public sealed record CeilingSplitHour(DateTime HourUtc, double SqlServerPercent, double OtherProcessPercent);

/// <summary>One consumer's CPU time in milliseconds in one lookback UTC hour (#10533). <paramref name="Kind"/> is "query" or
/// "procedure", <paramref name="Key"/> identifies it (a query hash or an object), <paramref name="Label"/> is what a reader is shown.
/// A sample of 0 is a measured zero, not a missing sample.</summary>
public sealed record ConsumerHourSample(DateTime HourUtc, string Kind, string Key, string Label, double CpuMs);

/// <summary>What the ceilings are asked for (#10533). <paramref name="Hours"/> are the projected SQL Server CPU hours over the lookahead
/// at the queries multiplier applied. <paramref name="Split"/> and <paramref name="Consumers"/> are the lookback's UTC hours.
/// <paramref name="HourOfWeek"/> keys an hour on the clock the projection keyed its hours on, UTC when null.</summary>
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
/// SQL Server's and the other processes' mean CPU percent of the box over the matched crossing hours (#10533), as context. They are
/// shares of the box, so they need not add to 100. <paramref name="MatchedHours"/> counts the matched UTC hours they average.
/// <paramref name="BoxBusier"/> is true when the other processes hold <see cref="CeilingsEngine.OtherProcessContextPercent"/> of the
/// box or more, and the sentence then says the box is busier than the SQL Server projection shows. It never changes a ceiling.
/// </summary>
public sealed record CeilingSplit(
    double SqlServerSharePercent,
    double OtherProcessSharePercent,
    int MatchedHours,
    bool BoxBusier,
    string Sentence);

/// <summary>
/// One consumer's ceiling (#10533), a proportional scenario, not a bound: if this consumer cost nothing and the rest of the hour kept its
/// shape, the crossing moves to <paramref name="CrossingUtc"/>, the first projected hour still at or over the limit, or null when the limit
/// is not reached in the lookahead (<paramref name="Clears"/>). Each projected hour is a p95 and the shares are of CPU time, so the p95 the
/// hour would have without the consumer can sit above or below this scenario's value. It is never earlier than the crossing, because
/// removing work only lowers each hour.
/// <paramref name="CpuMs"/> and <paramref name="ShareOfConsumerCpuPercent"/> count the matched crossing hours only, the share of every
/// consumer's CPU there.
/// </summary>
public sealed record ConsumerCeiling(
    string Kind,
    string Key,
    string Label,
    double CpuMs,
    double ShareOfConsumerCpuPercent,
    DateTime? CrossingUtc,
    bool Clears,
    string Sentence);

/// <summary>
/// The ceilings answer (#10533). <paramref name="State"/> is one of the <c>State*</c> constants on <see cref="CeilingsEngine"/>.
/// With no projected hour at or over the limit, <paramref name="NothingToRecommend"/> is true, the sentence says no change is needed and
/// the rest is empty. Otherwise <paramref name="CrossingUtc"/> is the first hour at or over the limit and <paramref name="CrossingHours"/>
/// counts the projected hours at or over it. <paramref name="AttributionUnknownHoursOfWeek"/> counts the crossing hours of the week with
/// no matched UTC hour, which no ceiling lowers. <paramref name="ConsumersLeftOff"/> counts the ranked consumers the display cap left off.
/// </summary>
public sealed record CeilingsResult(
    string State,
    bool NothingToRecommend,
    DateTime? CrossingUtc,
    int CrossingHours,
    int AttributionUnknownHoursOfWeek,
    string Sentence,
    CeilingSplit? Split,
    IReadOnlyList<ConsumerCeiling> Consumers,
    int ConsumersLeftOff);

/// <summary>
/// PerfCast v2 ceilings (#10533): for a projected SQL Server CPU crossing, the top consumers in the crossing hours of the week and where
/// the crossing moves if each cost nothing. A ceiling is a proportional scenario that ranks the candidates without estimating any fix's
/// effect. Pure: the caller reads the store.
/// <para>A lookback UTC hour is matched when it has a consumer sample and a SQL Server CPU sample. Only matched hours at the crossing
/// hours' hours of the week count, before folding by hour of the week, so one week's consumers never meet another week's CPU. A
/// consumer's share at an hour of the week is its CPU time over every consumer's CPU time in those matched hours, and removing it
/// lowers each projected hour at that hour of the week by that share. An hour of the week with no matched hour lowers nothing and is
/// counted as attribution unknown.</para>
/// </summary>
public static class CeilingsEngine
{
    /// <summary>Consumers listed by default, ranked by ceiling.</summary>
    public const int DefaultConsumersShown = 10;

    /// <summary>The other processes' mean percent of the box over the matched crossing hours at which the answer says the box is busier
    /// than the SQL Server projection shows.</summary>
    public const double OtherProcessContextPercent = 25.0;

    /// <summary>No projected hour, a non-finite hour or a non-finite limit: nothing is judged.</summary>
    public const string StateProjectionUnavailable = "projection_unavailable";

    /// <summary>No projected hour at or over the limit.</summary>
    public const string StateNothingToRecommend = "nothing_to_recommend";

    /// <summary>A crossing, but no consumer sample in a matched crossing hour.</summary>
    public const string StateConsumersNotCollected = "consumers_not_collected";

    /// <summary>A crossing and consumer samples in the matched crossing hours, every one at zero CPU.</summary>
    public const string StateConsumersMeasuredZero = "consumers_measured_zero";

    /// <summary>A crossing with consumer CPU to rank.</summary>
    public const string StateCeilings = "ceilings";

    /// <summary>The ceilings for one projection.</summary>
    public static CeilingsResult Compute(CeilingsRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var hourOfWeek = request.HourOfWeek ?? (Func<DateTime, int>)CpuHeadroomEngine.HourOfWeek;
        double limit = request.LimitPercent;
        if (request.Hours.Count == 0 || !double.IsFinite(limit) || request.Hours.Any(h => !double.IsFinite(h.CpuPercent)))
        {
            return new CeilingsResult(StateProjectionUnavailable, false, null, 0, 0,
                "The CPU projection is unavailable, so no ceilings are given.", null, [], 0);
        }

        var hours = request.Hours.OrderBy(h => h.HourUtc).ToList();
        var crossingHours = hours.Where(h => h.CpuPercent >= limit).ToList();
        if (crossingHours.Count == 0)
        {
            return new CeilingsResult(StateNothingToRecommend, true, null, 0, 0,
                NothingSentence(request.QueriesMultiplier, request.LookaheadDays), null, [], 0);
        }

        var crossing = crossingHours[0].HourUtc;
        var weekHours = crossingHours.Select(h => hourOfWeek(h.HourUtc)).ToHashSet();
        string lead = string.Create(CultureInfo.InvariantCulture, $"The limit is first reached at {crossing:MM-dd HH:mm} UTC.");

        // SQL Server CPU samples at the crossing hours of the week, one per UTC hour.
        var cpuByHour = request.Split
            .Where(s => weekHours.Contains(hourOfWeek(s.HourUtc)) && double.IsFinite(s.SqlServerPercent) && double.IsFinite(s.OtherProcessPercent))
            .GroupBy(s => s.HourUtc)
            .ToDictionary(g => g.Key, g => (Sql: g.Average(s => Math.Max(s.SqlServerPercent, 0)), Other: g.Average(s => Math.Max(s.OtherProcessPercent, 0))));
        var samples = request.Consumers.Where(c => double.IsFinite(c.CpuMs) && c.CpuMs >= 0).ToList();
        // Matched UTC hours: a consumer sample and a SQL Server CPU sample in the same hour, matched before folding by hour of the week.
        var matchedHours = samples.Select(c => c.HourUtc).Where(cpuByHour.ContainsKey).ToHashSet();
        var matched = samples.Where(c => matchedHours.Contains(c.HourUtc)).ToList();

        // Every consumer's CPU time by hour of the week in the matched hours: the total each consumer's share is of.
        var totalByWeek = matched
            .GroupBy(c => hourOfWeek(c.HourUtc))
            .Select(g => (Week: g.Key, Ms: g.Sum(c => c.CpuMs)))
            .Where(w => double.IsFinite(w.Ms))
            .ToDictionary(w => w.Week, w => w.Ms);
        double totalMs = totalByWeek.Values.Sum();
        int unknown = weekHours.Count(w => !totalByWeek.ContainsKey(w));
        string unknownSentence = unknown == 0
            ? ""
            : string.Create(CultureInfo.InvariantCulture, $" {unknown} of the {weekHours.Count} crossing hours of the week have no hour with both consumer CPU and a SQL Server CPU sample, so their attribution is unknown and no ceiling lowers them.");

        var splitNode = SplitOf(cpuByHour.Where(kv => matchedHours.Contains(kv.Key)).Select(kv => kv.Value).ToList());
        string busier = splitNode is { BoxBusier: true }
            ? string.Create(CultureInfo.InvariantCulture, $" {BusierSentence(splitNode.OtherProcessSharePercent)}")
            : "";

        if (matched.Count == 0)
        {
            return new CeilingsResult(StateConsumersNotCollected, false, crossing, crossingHours.Count, unknown,
                lead + " No query or procedure CPU was collected in an hour with a SQL Server CPU sample at the crossing hours of the week, so no ceiling is given." + unknownSentence + busier,
                splitNode, [], 0);
        }

        if (!matched.Any(c => c.CpuMs > 0))
        {
            return new CeilingsResult(StateConsumersMeasuredZero, false, crossing, crossingHours.Count, unknown,
                lead + " Query and procedure CPU was collected in the matched crossing hours and measured zero, so no ceiling is given." + unknownSentence + busier,
                splitNode, [], 0);
        }

        // The projected hour without a consumer: its CPU times the rest of the consumers' time over all of it at that hour of the week,
        // multiplied before dividing so a whole residual stays exact. An hour of the week with no matched hour is not lowered.
        double Residual(CeilingHour h, Dictionary<int, double> consumerByWeek)
        {
            int week = hourOfWeek(h.HourUtc);
            if (!totalByWeek.TryGetValue(week, out double t) || !(t > 0))
            {
                return h.CpuPercent;
            }

            double c = consumerByWeek.TryGetValue(week, out double ms) ? ms : 0.0;
            return h.CpuPercent * Math.Clamp(t - c, 0.0, t) / t;
        }

        var ranked = matched
            .Where(c => c.CpuMs > 0 && totalByWeek.ContainsKey(hourOfWeek(c.HourUtc)))
            .GroupBy(c => (c.Kind, c.Key))
            .Select(g =>
            {
                var byWeek = g.GroupBy(c => hourOfWeek(c.HourUtc)).ToDictionary(w => w.Key, w => w.Sum(c => c.CpuMs));
                var moved = hours.FirstOrDefault(h => Residual(h, byWeek) >= limit)?.HourUtc;
                double cpuMs = g.Sum(c => c.CpuMs);
                double sharePercent = Math.Round(100.0 * Math.Min(cpuMs / totalMs, 1.0), 1, MidpointRounding.AwayFromZero);
                var label = g.OrderByDescending(c => c.HourUtc).First().Label;
                return new ConsumerCeiling(g.Key.Kind, g.Key.Key, label, Math.Round(cpuMs, 1, MidpointRounding.AwayFromZero), sharePercent, moved,
                    moved is null, CeilingSentence(g.Key.Kind, crossing, moved, request.LookaheadDays));
            })
            // Ranked by ceiling: a consumer whose removal clears the lookahead first, then the latest crossing, then the most CPU.
            .OrderBy(c => c.Clears ? 0 : 1)
            .ThenByDescending(c => c.CrossingUtc ?? DateTime.MaxValue)
            .ThenByDescending(c => c.CpuMs)
            .ThenBy(c => c.Kind, StringComparer.Ordinal)
            .ThenBy(c => c.Key, StringComparer.Ordinal)
            .ToList();
        var shown = ranked.Take(Math.Max(request.ConsumersShown, 0)).ToList();
        int leftOff = ranked.Count - shown.Count;

        // A week whose total is not finite is attribution unknown, so ranked can be empty with consumer CPU collected.
        string body = shown.Count > 0
            ? " " + shown[0].Sentence + (leftOff > 0 ? string.Create(CultureInfo.InvariantCulture, $" {leftOff} more were left off the list.") : "")
            : leftOff > 0
                ? string.Create(CultureInfo.InvariantCulture, $" {leftOff} of the {ranked.Count} queries and procedures with a ceiling were left off the list, which shows {Math.Max(request.ConsumersShown, 0)}.")
                : "";
        return new CeilingsResult(StateCeilings, false, crossing, crossingHours.Count, unknown, lead + body + unknownSentence + busier, splitNode, shown, leftOff);
    }

    /// <summary>The lookahead in words: whole weeks as weeks, else days.</summary>
    internal static string LookaheadWords(int days) => days % 7 == 0
        ? string.Create(CultureInfo.InvariantCulture, $"{days / 7} week{(days == 7 ? "" : "s")}")
        : string.Create(CultureInfo.InvariantCulture, $"{days} day{(days == 1 ? "" : "s")}");

    private static string NothingSentence(double multiplier, int lookaheadDays) =>
        string.Create(CultureInfo.InvariantCulture, $"No change needed for {multiplier:0.0#}x queries within {LookaheadWords(lookaheadDays)}: the limit is not reached.");

    /// <summary>The mean split over the matched crossing hours, null with none. Each share is rounded once, and the busier test reads the
    /// rounded value, so the number shown and the sentence agree.</summary>
    private static CeilingSplit? SplitOf(List<(double Sql, double Other)> matched)
    {
        if (matched.Count == 0)
        {
            return null;
        }

        double sql = Math.Round(matched.Average(m => m.Sql), 1, MidpointRounding.AwayFromZero);
        double other = Math.Round(matched.Average(m => m.Other), 1, MidpointRounding.AwayFromZero);
        bool busier = other >= OtherProcessContextPercent;
        string sentence = string.Create(CultureInfo.InvariantCulture, $"In the matched crossing hours SQL Server uses {sql:0.0}% of the box and other processes {other:0.0}%.");
        return new CeilingSplit(sql, other, matched.Count, busier, busier ? sentence + " " + BusierSentence(other) : sentence);
    }

    private static string BusierSentence(double otherPercent) =>
        string.Create(CultureInfo.InvariantCulture, $"The box is busier than this SQL Server projection shows: other processes use {otherPercent:0.0}% of it in the matched crossing hours.");

    private static string CeilingSentence(string kind, DateTime crossing, DateTime? moved, int lookaheadDays) => moved switch
    {
        null => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing and the rest of the hour kept its shape, the limit is not reached within {LookaheadWords(lookaheadDays)}, from {crossing:MM-dd HH:mm} UTC."),
        { } m when m == crossing => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing and the rest of the hour kept its shape, the crossing stays at {crossing:MM-dd HH:mm} UTC."),
        { } m => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing and the rest of the hour kept its shape, the crossing moves from {crossing:MM-dd HH:mm} to {m:MM-dd HH:mm} UTC."),
    };
}
