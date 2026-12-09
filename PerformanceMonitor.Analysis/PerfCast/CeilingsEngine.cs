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
/// hour with a finite SQL Server percent is a SQL Server CPU sample, and a non-finite other-process percent (NULL on SQL Server on Linux
/// when SystemIdle is 0, #1048) only leaves it out of the other-process share. It never changes a ceiling: it decides which consumer
/// hours are matched and gives the split shown as context.</summary>
public sealed record CeilingSplitHour(DateTime HourUtc, double SqlServerPercent, double OtherProcessPercent);

/// <summary>One consumer's CPU time in milliseconds in one lookback UTC hour (#10533). <paramref name="Kind"/> is "query" or
/// "procedure", <paramref name="Key"/> identifies it (a query hash or an object), <paramref name="Label"/> is what a reader is shown.
/// A sample of 0 is a measured zero, not a missing sample. <paramref name="Rest"/> marks the CPU of every consumer of that kind a
/// bounded read did not list in that hour: it counts in its kind's total and is never ranked or listed.</summary>
public sealed record ConsumerHourSample(DateTime HourUtc, string Kind, string Key, string Label, double CpuMs, bool Rest = false);

/// <summary>What the ceilings are asked for (#10533). <paramref name="Hours"/> are the projected SQL Server CPU hours over the lookahead
/// at the queries multiplier applied. <paramref name="Split"/> and <paramref name="Consumers"/> are the lookback's UTC hours.
/// <paramref name="HourOfWeek"/> keys an hour on the clock the projection keyed its hours on, UTC when null. <paramref name="CpuCount"/> is
/// the server's CPU count, which turns the split's SQL Server percent into CPU time, so a removal never takes more of SQL Server's CPU
/// than the captured consumers explain (#10686), null when unknown. <paramref name="DatabaseQuota"/> marks an Azure SQL Database, whose
/// SQL Server percent is of the database's CPU quota and whose other-process CPU is not collected. <paramref name="CpuCountOfHour"/> is
/// each lookback UTC hour's own CPU count, the one the CPU projection converts that hour at (<see cref="CpuHeadroomEngine.CpuCountOfHour"/>),
/// so a server that scaled inside the lookback has each hour's SQL Server CPU time at the count it had then (#10677). An hour it gives no
/// count is at <paramref name="CpuCount"/>, and a week with an hour at neither has no SQL Server CPU time bound, as with no count at all.
/// <paramref name="WindowStartUtc"/> and <paramref name="WindowEndUtc"/> are the lookback window the split and the consumers were read
/// over, so an hour's SQL Server CPU time covers only the part of that hour inside the window: a lookback that starts or ends inside an
/// hour (an as_of not on the hour) has a partial first and last hour, whose consumers ran for that part only (#10885). A null edge leaves
/// that side of every hour whole, so with both null every hour is a full hour.</summary>
public sealed record CeilingsRequest(
    IReadOnlyList<CeilingHour> Hours,
    double LimitPercent,
    IReadOnlyList<CeilingSplitHour> Split,
    IReadOnlyList<ConsumerHourSample> Consumers,
    double QueriesMultiplier,
    int LookaheadDays,
    Func<DateTime, int>? HourOfWeek = null,
    int ConsumersShown = CeilingsEngine.DefaultConsumersShown,
    int? CpuCount = null,
    bool DatabaseQuota = false,
    Func<DateTime, int?>? CpuCountOfHour = null,
    DateTime? WindowStartUtc = null,
    DateTime? WindowEndUtc = null);

/// <summary>
/// SQL Server's and the other processes' mean CPU percent of the box over the matched crossing hours (#10533), as context, or over the
/// crossing hours' SQL Server CPU samples when no hour is matched (<see cref="CeilingsEngine.StateConsumersNotCollected"/>). They are
/// shares of the box, so they need not add to 100. <paramref name="MatchedHours"/> counts the UTC hours they average.
/// <paramref name="OtherProcessSharePercent"/> averages the hours with a finite other-process percent, null with none.
/// <paramref name="BoxBusier"/> is true when the other processes hold <see cref="CeilingsEngine.OtherProcessContextPercent"/> of the
/// box or more, and the sentence then says the box is busier than the SQL Server projection shows. It never changes a ceiling.
/// <paramref name="DatabaseQuota"/> is true on an Azure SQL Database, where the SQL Server share is of the database's CPU quota.
/// </summary>
public sealed record CeilingSplit(
    double SqlServerSharePercent,
    double? OtherProcessSharePercent,
    int MatchedHours,
    bool BoxBusier,
    string Sentence,
    bool DatabaseQuota = false);

/// <summary>
/// One consumer's ceiling (#10533), a proportional scenario, not a bound: if this consumer cost nothing and the rest of the hour kept its
/// shape, the crossing moves to <paramref name="CrossingUtc"/>, the first projected hour still at or over the limit, or null when the limit
/// is not reached in the lookahead (<paramref name="Clears"/>). Each projected hour is a p95 and the shares are of CPU time, so the p95 the
/// hour would have without the consumer can sit above or below this scenario's value. It is never earlier than the crossing, because
/// removing work only lowers each hour.
/// <paramref name="CpuMs"/> and <paramref name="ShareOfConsumerCpuPercent"/> count the matched crossing hours only, the share of its own
/// kind's CPU there: query CPU already holds the statements inside procedures, so queries and procedures are never summed.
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

    private const string MatchedPhrase = "the matched crossing hours";

    private const string UnmatchedPhrase = "the crossing hours of the week";

    /// <summary>The ceilings for one projection.</summary>
    public static CeilingsResult Compute(CeilingsRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var hourOfWeek = request.HourOfWeek ?? (Func<DateTime, int>)CpuHeadroomEngine.HourOfWeek;
        double limit = request.LimitPercent;
        // A limit at or under 0 is never cleared and a lookahead of no day has no sentence, so neither is judged.
        if (request.Hours.Count == 0 || !double.IsFinite(limit) || limit <= 0 || request.LookaheadDays <= 0
            || !double.IsFinite(request.QueriesMultiplier) || request.QueriesMultiplier <= 0
            || request.Hours.Any(h => !double.IsFinite(h.CpuPercent)))
        {
            return new CeilingsResult(StateProjectionUnavailable, false, null, 0, 0,
                "The CPU projection is unavailable, so no ceilings are given.", null, [], 0);
        }

        var hours = request.Hours.Select(h => h with { HourUtc = CpuHeadroomEngine.HourOf(h.HourUtc) }).OrderBy(h => h.HourUtc).ToList();
        var crossingHours = hours.Where(h => h.CpuPercent >= limit).ToList();
        if (crossingHours.Count == 0)
        {
            return new CeilingsResult(StateNothingToRecommend, true, null, 0, 0,
                NothingSentence(request.QueriesMultiplier, request.LookaheadDays), null, [], 0);
        }

        var crossing = crossingHours[0].HourUtc;
        var weekHours = crossingHours.Select(h => hourOfWeek(h.HourUtc)).ToHashSet();
        string lead = string.Create(CultureInfo.InvariantCulture, $"The limit is first reached at {crossing:MM-dd HH:mm} UTC.");

        // SQL Server CPU samples at the crossing hours of the week, one per UTC hour. A finite SQL Server percent alone makes a sample:
        // other-process CPU is context, NULL on SQL Server on Linux when SystemIdle is 0 (#1048), and averaged only where finite.
        var cpuByHour = request.Split
            .Where(s => double.IsFinite(s.SqlServerPercent))
            .Select(s => s with { HourUtc = CpuHeadroomEngine.HourOf(s.HourUtc) })
            .Where(s => weekHours.Contains(hourOfWeek(s.HourUtc)))
            .GroupBy(s => s.HourUtc)
            .ToDictionary(g => g.Key, g =>
            {
                // An Azure SQL Database's collector writes a placeholder 0 for other-process CPU, which is not a measurement.
                var others = request.DatabaseQuota ? new List<double>()
                    : g.Where(s => double.IsFinite(s.OtherProcessPercent)).Select(s => Math.Max(s.OtherProcessPercent, 0)).ToList();
                return (Sql: g.Average(s => Math.Max(s.SqlServerPercent, 0)), Other: others.Count == 0 ? (double?)null : others.Average());
            });
        var samples = request.Consumers
            .Where(c => double.IsFinite(c.CpuMs) && c.CpuMs >= 0)
            .Select(c => c with { HourUtc = CpuHeadroomEngine.HourOf(c.HourUtc) })
            .ToList();
        // Matched UTC hours: a consumer sample and a SQL Server CPU sample in the same hour, matched before folding by hour of the week.
        var matchedHours = samples.Select(c => c.HourUtc).Where(cpuByHour.ContainsKey).ToHashSet();
        var matched = samples.Where(c => matchedHours.Contains(c.HourUtc)).ToList();

        // SQL Server's CPU time in ms at each hour of the week over the matched hours, where the CPU count is known (#10686). A kind's
        // captured CPU can be a small part of it on sparse collection, so a removal is of the larger of the two and never takes more of
        // the projected SQL Server CPU than the captured consumers explain. Each hour's percent is of the box it ran on, so it is turned into
        // CPU time at that hour's own count (#10677), else today's. A week with an hour at neither is not bounded, as with no count at all.
        int? CountOf(DateTime hour) =>
            request.CpuCountOfHour?.Invoke(hour) is int own && own > 0 ? own
            : request.CpuCount is int today && today > 0 ? today
            : null;
        // The milliseconds of an hour inside the lookback window (#10885): the split and the consumers of a partial first or last hour
        // cover only that part, so its SQL Server CPU time does too. A whole hour is 3,600,000 ms.
        double CoveredMs(DateTime hour)
        {
            var next = hour.AddHours(1);
            var from = request.WindowStartUtc is DateTime s && s > hour ? s : hour;
            var to = request.WindowEndUtc is DateTime e && e < next ? e : next;
            return Math.Max((to - from).TotalMilliseconds, 0.0);
        }

        var sqlMsByWeek = request.DatabaseQuota
            ? new Dictionary<int, double>()
            : matchedHours.GroupBy(h => hourOfWeek(h))
                .Where(g => g.All(h => CountOf(h) is not null))
                .ToDictionary(g => g.Key, g => g.Sum(h => cpuByHour[h].Sql / 100.0 * CountOf(h)!.Value * CoveredMs(h)));

        // Each kind's CPU time by hour of the week in the matched hours: the total each consumer's share is of. Query CPU already holds
        // the statements inside procedures, so a procedure's share is of procedure CPU and a query's of query CPU, never of their sum.
        var totalByKindWeek = matched
            .GroupBy(c => (c.Kind, Week: hourOfWeek(c.HourUtc)))
            .Select(g => (g.Key, Ms: g.Sum(c => c.CpuMs)))
            .Where(w => double.IsFinite(w.Ms))
            .ToDictionary(w => w.Key, w => w.Ms);
        var totalByKind = totalByKindWeek.GroupBy(kv => kv.Key.Kind, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.Sum(kv => kv.Value), StringComparer.Ordinal);
        // An hour of the week is attributed when some kind measured CPU above zero there: a measured zero explains none of the hour's CPU,
        // and nothing lowers it, so it is counted with the hours that have no matched hour.
        var attributedWeeks = totalByKindWeek.Where(kv => kv.Value > 0).Select(kv => kv.Key.Week).ToHashSet();
        int unknown = weekHours.Count(w => !attributedWeeks.Contains(w));
        string unknownSentence = unknown == 0
            ? ""
            : string.Create(CultureInfo.InvariantCulture, $" {unknown} of the {weekHours.Count} crossing hours of the week {(unknown == 1 ? "has" : "have")} no hour with both a SQL Server CPU sample and consumer CPU above zero, so attribution there is unknown and no ceiling lowers {(unknown == 1 ? "it" : "them")}.");

        if (matched.Count == 0)
        {
            // No hour is matched, so the split is the crossing hours' own SQL Server CPU samples, and the lead already says no hour is
            // attributed.
            var unmatchedSplit = SplitOf(cpuByHour.Values.ToList(), "In the crossing hours of the week", UnmatchedPhrase, request.DatabaseQuota);
            return new CeilingsResult(StateConsumersNotCollected, false, crossing, crossingHours.Count, unknown,
                lead + " No query or procedure CPU was collected in an hour with a SQL Server CPU sample at the crossing hours of the week, so no ceiling is given." + Busier(unmatchedSplit, UnmatchedPhrase),
                unmatchedSplit, [], 0);
        }

        var splitNode = SplitOf(cpuByHour.Where(kv => matchedHours.Contains(kv.Key)).Select(kv => kv.Value).ToList(), "In the matched crossing hours", MatchedPhrase, request.DatabaseQuota);
        string busier = Busier(splitNode, MatchedPhrase);
        if (!matched.Any(c => c.CpuMs > 0))
        {
            return new CeilingsResult(StateConsumersMeasuredZero, false, crossing, crossingHours.Count, unknown,
                lead + " Query and procedure CPU was collected in the matched crossing hours and measured zero, so no ceiling is given." + busier,
                splitNode, [], 0);
        }

        // The projected hour without a consumer: its CPU times the rest of its kind's time over all of that kind's time at that hour of
        // the week, or over SQL Server's CPU time there when that is larger, multiplied before dividing so a whole residual stays exact.
        // An hour of the week with no CPU of the kind is not lowered.
        double Residual(CeilingHour h, string kind, Dictionary<int, double> consumerByWeek)
        {
            int week = hourOfWeek(h.HourUtc);
            if (!totalByKindWeek.TryGetValue((kind, week), out double t) || !(t > 0))
            {
                return h.CpuPercent;
            }

            double d = sqlMsByWeek.TryGetValue(week, out double sqlMs) && sqlMs > t ? sqlMs : t;
            double c = consumerByWeek.TryGetValue(week, out double ms) ? ms : 0.0;
            return h.CpuPercent * Math.Clamp(d - c, 0.0, d) / d;
        }

        var ranked = matched
            .Where(c => !c.Rest && c.CpuMs > 0 && totalByKindWeek.ContainsKey((c.Kind, hourOfWeek(c.HourUtc))))
            .GroupBy(c => (c.Kind, c.Key))
            .Select(g =>
            {
                var byWeek = g.GroupBy(c => hourOfWeek(c.HourUtc)).ToDictionary(w => w.Key, w => w.Sum(c => c.CpuMs));
                var moved = hours.FirstOrDefault(h => Residual(h, g.Key.Kind, byWeek) >= limit)?.HourUtc;
                double cpuMs = g.Sum(c => c.CpuMs);
                double kindMs = totalByKind.TryGetValue(g.Key.Kind, out double k) ? k : cpuMs;
                double sharePercent = Math.Round(100.0 * Math.Min(cpuMs / kindMs, 1.0), 1, MidpointRounding.AwayFromZero);
                // The newest sample's label, ties broken by the label itself so the answer does not depend on input order.
                var label = g.OrderByDescending(c => c.HourUtc).ThenBy(c => c.Label, StringComparer.Ordinal).First().Label;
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
            ? " " + LeadConsumerSentence(shown[0], crossing, request.LookaheadDays) + (leftOff > 0 ? LeftOffClause(leftOff) : "")
            : leftOff > 0
                ? string.Create(CultureInfo.InvariantCulture, $" {leftOff} of the {ranked.Count} queries and procedures with a ceiling were left off the list, which shows {Math.Max(request.ConsumersShown, 0)}.")
                : "";
        return new CeilingsResult(StateCeilings, false, crossing, crossingHours.Count, unknown, lead + body + unknownSentence + busier, splitNode, shown, leftOff);
    }

    /// <summary>The sentence's count of the ranked consumers the display cap left off, after the lead consumer's sentence. A reply that
    /// lists fewer consumers than the answer takes this clause out, so its own count is the only one (#10677).</summary>
    public static string LeftOffClause(int leftOff) => string.Create(CultureInfo.InvariantCulture, $" {leftOff} more were left off the list.");

    /// <summary>
    /// #10536: <paramref name="consumers"/> stably split, the ones <paramref name="rankedLower"/> leaves in first and the ones it ranks
    /// lower last, each group in its given order. No consumer's ceiling, crossing, clears, CPU or share changes, and none is added or
    /// left out.
    /// </summary>
    public static IReadOnlyList<ConsumerCeiling> RankLowerLast(IReadOnlyList<ConsumerCeiling> consumers, Func<ConsumerCeiling, bool> rankedLower)
    {
        ArgumentNullException.ThrowIfNull(consumers);
        ArgumentNullException.ThrowIfNull(rankedLower);
        var first = new List<ConsumerCeiling>(consumers.Count);
        var last = new List<ConsumerCeiling>();
        foreach (var consumer in consumers)
        {
            (rankedLower(consumer) ? last : first).Add(consumer);
        }

        first.AddRange(last);
        return first;
    }

    /// <summary>The lookahead in words: whole weeks as weeks, else days.</summary>
    internal static string LookaheadWords(int days) => days % 7 == 0
        ? string.Create(CultureInfo.InvariantCulture, $"{days / 7} week{(days == 7 ? "" : "s")}")
        : string.Create(CultureInfo.InvariantCulture, $"{days} day{(days == 1 ? "" : "s")}");

    private static string NothingSentence(double multiplier, int lookaheadDays) =>
        string.Create(CultureInfo.InvariantCulture, $"No change needed for {CpuHeadroomEngine.ShownMultiplierText(multiplier, 1)}x queries within {LookaheadWords(lookaheadDays)}: the limit is not reached.");

    private static string Busier(CeilingSplit? split, string hoursPhrase) => split is { BoxBusier: true, OtherProcessSharePercent: double other }
        ? " " + BusierSentence(other, hoursPhrase)
        : "";

    /// <summary>The mean split over the hours given, null with none. Each share is rounded once, and the busier test reads the rounded
    /// value, so the number shown and the sentence agree. The other-process share averages the hours where it is finite.</summary>
    private static CeilingSplit? SplitOf(List<(double Sql, double? Other)> hoursOf, string where, string hoursPhrase, bool databaseQuota)
    {
        if (hoursOf.Count == 0)
        {
            return null;
        }

        double sql = Math.Round(hoursOf.Average(m => m.Sql), 1, MidpointRounding.AwayFromZero);
        var others = hoursOf.Where(m => m.Other is not null).Select(m => m.Other!.Value).ToList();
        double? other = others.Count == 0 ? null : Math.Round(others.Average(), 1, MidpointRounding.AwayFromZero);
        bool busier = other >= OtherProcessContextPercent;
        string sentence = databaseQuota
            ? string.Create(CultureInfo.InvariantCulture, $"{where} the database uses {sql:0.0}% of its CPU quota. An Azure SQL Database reports no box or other-process CPU.")
            : other is double o
            ? string.Create(CultureInfo.InvariantCulture, $"{where} SQL Server uses {sql:0.0}% of the box and other processes {o:0.0}%.")
            : string.Create(CultureInfo.InvariantCulture, $"{where} SQL Server uses {sql:0.0}% of the box, and other-process CPU was not measured.");
        return new CeilingSplit(sql, other, hoursOf.Count, busier, busier ? sentence + " " + BusierSentence(other!.Value, hoursPhrase) : sentence, databaseQuota);
    }

    private static string BusierSentence(double otherPercent, string hoursPhrase) =>
        string.Create(CultureInfo.InvariantCulture, $"The box is busier than this SQL Server projection shows: other processes use {otherPercent:0.0}% of it in {hoursPhrase}.");

    /// <summary>The answer's sentence for the top-ranked consumer: it names the consumer, and the crossing time the lead already gave is
    /// not repeated.</summary>
    private static string LeadConsumerSentence(ConsumerCeiling top, DateTime crossing, int lookaheadDays)
    {
        string scenario = string.Create(CultureInfo.InvariantCulture, $"If {top.Kind} {top.Label} cost nothing and the rest of the hour kept its shape, ");
        return top.CrossingUtc switch
        {
            null => scenario + string.Create(CultureInfo.InvariantCulture, $"the limit is not reached within {LookaheadWords(lookaheadDays)}."),
            { } m when m == crossing => scenario + "the crossing stays where it is.",
            { } m => scenario + string.Create(CultureInfo.InvariantCulture, $"the crossing moves to {m:MM-dd HH:mm} UTC."),
        };
    }

    private static string CeilingSentence(string kind, DateTime crossing, DateTime? moved, int lookaheadDays) => moved switch
    {
        null => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing and the rest of the hour kept its shape, the limit is not reached within {LookaheadWords(lookaheadDays)}, from {crossing:MM-dd HH:mm} UTC."),
        { } m when m == crossing => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing and the rest of the hour kept its shape, the crossing stays at {crossing:MM-dd HH:mm} UTC."),
        { } m => string.Create(CultureInfo.InvariantCulture, $"If this {kind} cost nothing and the rest of the hour kept its shape, the crossing moves from {crossing:MM-dd HH:mm} to {m:MM-dd HH:mm} UTC."),
    };
}
