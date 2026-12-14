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
using System.Text.Json;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// The decision a saved PerfCast projection made (#10531), read from its detail's <c>decision</c> object: whether <see cref="Metric"/> crosses
/// <see cref="Limit"/> by <see cref="ByUtc"/>. A projection with no decision (a what-if, or one saved by an older build) is never checked or scored.
/// </summary>
public sealed record PerfCastDecision(string Metric, double Limit, bool Crosses, DateTime ByUtc, string? Weekday, string? Sentence)
{
    /// <summary>The decision in a saved projection's detail JSON, or null when it has none: no <c>decision</c> key, a null one, <c>what_if</c>
    /// true, or a decision missing its metric, limit, crosses or by_utc. Null means the projection is a what-if.</summary>
    public static PerfCastDecision? FromDetail(string? detailJson)
    {
        if (string.IsNullOrWhiteSpace(detailJson))
        {
            return null;
        }

        try
        {
            using var document = JsonDocument.Parse(detailJson);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            if (root.TryGetProperty("what_if", out var whatIf) && whatIf.ValueKind == JsonValueKind.True)
            {
                return null;
            }

            if (!root.TryGetProperty("decision", out var d) || d.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            if (!d.TryGetProperty("metric", out var metric) || metric.ValueKind != JsonValueKind.String ||
                !d.TryGetProperty("limit", out var limit) || limit.ValueKind != JsonValueKind.Number || !limit.TryGetDouble(out var limitValue) || !double.IsFinite(limitValue) ||
                !d.TryGetProperty("crosses", out var crosses) || crosses.ValueKind is not (JsonValueKind.True or JsonValueKind.False) ||
                !d.TryGetProperty("by_utc", out var by) || by.ValueKind != JsonValueKind.String ||
                !DateTime.TryParse(by.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var byUtc))
            {
                return null;
            }

            return new PerfCastDecision(
                metric.GetString()!, limitValue, crosses.GetBoolean(), DateTime.SpecifyKind(byUtc, DateTimeKind.Utc),
                d.TryGetProperty("weekday", out var weekday) && weekday.ValueKind == JsonValueKind.String ? weekday.GetString() : null,
                d.TryGetProperty("sentence", out var sentence) && sentence.ValueKind == JsonValueKind.String ? sentence.GetString() : null);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}

/// <summary>What the outcome rule decided for one decision: right, wrong, or not scored (null) with the hours it measured of the window's.</summary>
public sealed record PerfCastOutcome(bool? CalledRight, int MeasuredHours, int WindowHours);

/// <summary>
/// The rules that check a saved PerfCast projection against what happened (#10531). Pure, so the check pass and the tests run the same code.
/// </summary>
public static class PerfCastProjectionCheckRules
{
    /// <summary>The default tolerance in CPU points: how far outside the 80% band an actual hour lands before it is a miss. It is the best of the
    /// tolerances 0, 1, 2, 3 and 5 in the out-of-sample check of #11551, the top of that range, so it is not a found optimum and nothing in that
    /// check bounds it from above.</summary>
    public const double DefaultToleranceCpuPoints = 5.0;

    /// <summary>The lowest tolerance a config may set.</summary>
    public const double MinToleranceCpuPoints = 0.0;

    /// <summary>The highest tolerance a config may set.</summary>
    public const double MaxToleranceCpuPoints = 100.0;

    /// <summary>How long after a CPU hour ends it is checked. CPU hours are placed by sample time, so a ring-buffer catch-up adds rows to an
    /// hour after it ends, and a check row is never rewritten.</summary>
    public static readonly TimeSpan CpuSettleLag = TimeSpan.FromHours(2);

    /// <summary>A period still unmeasured this long after it ended is never checked.</summary>
    public static readonly TimeSpan GiveUpAfter = TimeSpan.FromDays(3);

    /// <summary>The share of the decision window's hours that must be measured for the outcome to be scored.</summary>
    public const double ScoredShare = 0.9;

    /// <summary>An hour's CPU percent in the saved box: the percent of that hour's CPU count, times that count, over the saved count. With no
    /// saved count or no count for the hour the percent is as measured.</summary>
    public static double ToSavedBox(double percent, int? hourCpuCount, int? savedCpuCount) =>
        hourCpuCount is > 0 && savedCpuCount is > 0 ? percent * hourCpuCount.Value / savedCpuCount.Value : percent;

    /// <summary>True when <paramref name="actual"/> is outside [<paramref name="innerLow"/> - tolerance, <paramref name="innerHigh"/> + tolerance],
    /// the 80% band widened by the tolerance. A storage check passes a tolerance of 0.</summary>
    public static bool IsMiss(double actual, double innerLow, double innerHigh, double tolerance) =>
        actual < innerLow - tolerance || actual > innerHigh + tolerance;

    /// <summary>True when a saved period has a band: some band column differs from its point. <c>cpu_mean</c> is saved with every band column
    /// equal to its point, and so is <c>cpu_p95</c> when the band was not measured. Such a period is checked, and its actual kept, but it is
    /// never a miss, since it has no band to land outside.</summary>
    public static bool HasBand(double point, double innerLow, double innerHigh, double outerLow, double outerHigh) =>
        innerLow != point || innerHigh != point || outerLow != point || outerHigh != point;

    /// <summary>False only when a saved projection's detail carries <c>band_measured</c> false. A detail with no such key (or none to read)
    /// counts as measured.</summary>
    public static bool BandMeasured(string? detailJson)
    {
        if (string.IsNullOrWhiteSpace(detailJson))
        {
            return true;
        }

        try
        {
            using var document = JsonDocument.Parse(detailJson);
            return !(document.RootElement.ValueKind == JsonValueKind.Object &&
                     document.RootElement.TryGetProperty("band_measured", out var measured) && measured.ValueKind == JsonValueKind.False);
        }
        catch (JsonException)
        {
            return true;
        }
    }

    /// <summary>
    /// True when a checked period can miss its band (#10531). <c>cpu_p95</c> has a band exactly when its projection's band was measured
    /// (<see cref="BandMeasured"/>), so a measured band of zero width (a steady server, inner and outer equal to the point) can miss by more
    /// than the tolerance. <c>cpu_mean</c> is saved with every band column equal to its point by design, so it never misses. Any other metric
    /// (a storage day) has a band when some band column differs from its point (<see cref="HasBand"/>).
    /// </summary>
    public static bool CanMiss(string metric, bool bandMeasured, bool hasBand) => metric switch
    {
        "cpu_p95" => bandMeasured,
        "cpu_mean" => false,
        _ => hasBand,
    };

    /// <summary>True when <paramref name="actual"/> is inside the 80% band with no tolerance, ends included.</summary>
    public static bool InInnerBand(double actual, double innerLow, double innerHigh) => actual >= innerLow && actual <= innerHigh;

    /// <summary>The exclusive end of <paramref name="decision"/>'s window. A "crosses" decision's by_utc is the start of the first projected hour
    /// at or over the limit, so its window runs through the end of that hour. A "does not cross" decision's by_utc is the lookahead's end, so
    /// its window ends there.</summary>
    public static DateTime WindowEnd(PerfCastDecision decision)
    {
        ArgumentNullException.ThrowIfNull(decision);
        return decision.Crosses ? decision.ByUtc.AddHours(1) : decision.ByUtc;
    }

    /// <summary>
    /// The outcome of <paramref name="decision"/>. <paramref name="windowHours"/> is how many projected hours of the decision's metric start in
    /// [saved_at, <see cref="WindowEnd"/>), and <paramref name="measuredActuals"/> the checked actuals (in the saved box) of those hours. A
    /// measured hour at or over the limit is a crossing, and scores the window once at least <see cref="ScoredShare"/> of its hours are measured.
    /// With no measured crossing, the window is scored only when every hour of it was measured, since a missing hour may have held the peak.
    /// Otherwise, or with a window of no hours, it is not scored. A scored "crosses" decision is right when CPU crossed, and a "does not cross"
    /// decision is right when it did not.
    /// </summary>
    public static PerfCastOutcome Outcome(PerfCastDecision decision, int windowHours, IReadOnlyList<double> measuredActuals)
    {
        ArgumentNullException.ThrowIfNull(decision);
        ArgumentNullException.ThrowIfNull(measuredActuals);
        var measured = measuredActuals.Count;
        var crossed = measuredActuals.Any(a => a >= decision.Limit);
        var scored = windowHours > 0 && (crossed ? measured >= ScoredShare * windowHours : measured >= windowHours);
        return scored
            ? new PerfCastOutcome(crossed == decision.Crosses, measured, windowHours)
            : new PerfCastOutcome(null, measured, windowHours);
    }

    /// <summary>The sentence an outcome carries.</summary>
    public static string OutcomeSentence(bool? calledRight, bool crosses) => calledRight switch
    {
        true => crosses ? "Called right: CPU reached the limit by the date given." : "Called right: CPU stayed under the limit through the date given.",
        false => crosses ? "Called wrong: CPU did not reach the limit by the date given." : "Called wrong: CPU reached the limit before the date given.",
        null => "Not scored: some hours up to the date given were never measured. A crossing is scored with 90% of the hours measured, and staying under only with every hour measured.",
    };

    /// <summary>The success sentence over a server's saved projections, as "Of 14 saved projections, 12 called the crossing right."</summary>
    public static string SuccessSentence(int scored, int calledRight, int notScored, int whatIfs)
    {
        var first = scored == 0
            ? "No saved projection has been scored yet."
            : string.Create(CultureInfo.InvariantCulture, $"Of {scored} saved projection{(scored == 1 ? "" : "s")}, {calledRight} called the crossing right.");
        var parts = new List<string> { first };
        if (notScored > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture,
                $"{notScored} {(notScored == 1 ? "was" : "were")} not scored, with hours left unmeasured."));
        }

        if (whatIfs > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"{whatIfs} {(whatIfs == 1 ? "is a what-if" : "are what-ifs")}, never scored."));
        }

        return string.Join(" ", parts);
    }
}

/// <summary>What the guardrail read: whether it tripped, how many of the last checks missed, how many checks there are, and the tolerance.</summary>
public sealed record PerfCastGuardrailResult(bool Tripped, int MissedOfLast5, int Checks, double ToleranceCpuPoints, string Sentence);

/// <summary>
/// The PerfCast guardrail (#10531): when 3 or more of a server's last 5 checked CPU hours (cpu_p95, across its saved projections that have a
/// decision) missed the 80% band by more than the tolerance, get_headroom_projection is low confidence and shows the 95% band (none when the
/// projection's band was not measured, <see cref="SentenceFor"/>). It never hides
/// or drops the projection. With under 5 checks it is not tripped and says how many checks exist.
/// </summary>
public static class PerfCastGuardrail
{
    /// <summary>How many of the newest checks the guardrail reads.</summary>
    public const int Window = 5;

    /// <summary>How many misses among them trip it.</summary>
    public const int TripAt = 3;

    /// <summary>Judges the newest checks, <paramref name="newestMissed"/> newest first (at most <see cref="Window"/> are read).</summary>
    public static PerfCastGuardrailResult Evaluate(IReadOnlyList<bool> newestMissed, double toleranceCpuPoints)
    {
        ArgumentNullException.ThrowIfNull(newestMissed);
        var last = newestMissed.Take(Window).ToList();
        var missed = last.Count(m => m);
        var tolerance = toleranceCpuPoints.ToString("0.##", CultureInfo.InvariantCulture);
        if (last.Count < Window)
        {
            return new PerfCastGuardrailResult(false, missed, last.Count, toleranceCpuPoints, string.Create(CultureInfo.InvariantCulture,
                $"{last.Count} CPU hour{(last.Count == 1 ? " has" : "s have")} been checked against this server's saved projections, under the {Window} the guardrail reads, so it is not tripped."));
        }

        var tripped = missed >= TripAt;
        return new PerfCastGuardrailResult(tripped, missed, last.Count, toleranceCpuPoints, tripped
            ? string.Create(CultureInfo.InvariantCulture,
                $"{missed} of the last {Window} checked CPU hours missed their saved projection's 80% band by more than {tolerance} points, so this projection is low confidence.")
            : string.Create(CultureInfo.InvariantCulture,
                $"{missed} of the last {Window} checked CPU hours missed their saved projection's 80% band by more than {tolerance} points, under the {TripAt} that trip the guardrail."));
    }

    /// <summary>The sentence a tripped guardrail adds for the band (#10653): the 95% band when the projection's band was measured, else
    /// that no band is drawn, since thin history measures none.</summary>
    public static string BandSentence(bool bandMeasured) => bandMeasured
        ? "Its CPU band is the 95% band."
        : "It has no CPU band to show: the history is too thin to measure one.";

    /// <summary>The guardrail's sentence for a projection (#10653): the trip reason, then <see cref="BandSentence"/> when it tripped, so a
    /// projection with no measured band is never said to have a 95% band. A guardrail that did not trip keeps its own sentence.</summary>
    public static string SentenceFor(PerfCastGuardrailResult guardrail, bool bandMeasured)
    {
        ArgumentNullException.ThrowIfNull(guardrail);
        return guardrail.Tripped ? guardrail.Sentence + " " + BandSentence(bandMeasured) : guardrail.Sentence;
    }

    /// <summary>The CPU band the hours carry, as get_headroom_projection's <c>guardrail.band_shown</c> names it (#10653): none when the band
    /// was not measured, the 95% band only when the guardrail tripped, else both.</summary>
    public static string BandShown(PerfCastGuardrailResult guardrail, bool bandMeasured)
    {
        ArgumentNullException.ThrowIfNull(guardrail);
        return !bandMeasured ? "none (band_measured is false)"
            : guardrail.Tripped ? "95% only (lower_95, upper_95)"
            : "80% and 95%";
    }
}
