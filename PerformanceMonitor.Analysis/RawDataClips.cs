using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// A raw collector table whose retained rows start after the analysis window does (#11406). Raw <c>query_stats</c> and
/// <c>procedure_stats</c> are kept for days, wait stats for weeks, so a 168 hour window reads the days the raw tables still
/// hold and the coverage witness (which reads wait stats) says nothing about it.
/// </summary>
/// <param name="Table">The raw table, <c>query_stats</c> or <c>procedure_stats</c>.</param>
/// <param name="Families">The fact families that read the table.</param>
/// <param name="FirstRow">The first row of the table inside the window.</param>
/// <param name="HoursCovered">The hours from <paramref name="FirstRow"/> to the window's end.</param>
/// <param name="WindowHours">The hours of the whole window.</param>
public sealed record RawDataClip(string Table, IReadOnlyList<string> Families, DateTime FirstRow, double HoursCovered, double WindowHours)
{
    /// <summary>The share of the window the table's rows cover.</summary>
    public double Fraction => WindowHours <= 0 ? 1.0 : Math.Min(1.0, HoursCovered / WindowHours);
}

/// <summary>
/// The raw tables the query families read and the clips the window puts on them (#11406). One type for both products: each
/// stamps <see cref="AnalysisContext.RawFirstRows"/> from its own store (one indexed minimum per table, inside the window), and
/// this class turns the stamp into the reply's wording and into the divisor QUERY_SPILLS is graded over.
/// </summary>
public static class RawDataClips
{
    public const string QueryStatsTable = "query_stats";
    public const string ProcedureStatsTable = "procedure_stats";

    /// <summary>The families that read each raw table, by the names the collection caveat uses.</summary>
    public static readonly IReadOnlyList<(string Table, string[] Families)> Tables =
    [
        (QueryStatsTable, ["query_stats", "bad_actor", "parameter_sensitivity", "plan_advisory"]),
        (ProcedureStatsTable, ["procedure_stats"])
    ];

    /// <summary>
    /// A first row this much later than the window start, and covering under <see cref="MinCoveredFraction"/> of the window, is a
    /// clip. A collection that ran late by minutes is not one.
    /// </summary>
    public static readonly TimeSpan Tolerance = TimeSpan.FromHours(1);

    public const double MinCoveredFraction = 0.95;

    /// <summary>The tables whose first row starts after the window, with the hours they cover. Empty when none does.</summary>
    public static IReadOnlyList<RawDataClip> For(AnalysisContext context)
    {
        var windowHours = context.PeriodDurationMs / 3_600_000.0;
        if (windowHours <= 0 || context.RawFirstRows.Count == 0) return [];

        var clips = new List<RawDataClip>();
        foreach (var (table, families) in Tables)
        {
            if (!context.RawFirstRows.TryGetValue(table, out var first)) continue;
            var late = first - context.TimeRangeStart;
            if (late <= Tolerance) continue;
            var covered = Math.Max(0, (context.TimeRangeEnd - first).TotalHours);
            var clip = new RawDataClip(table, families, first, covered, windowHours);
            if (clip.Fraction < MinCoveredFraction) clips.Add(clip);
        }

        return clips;
    }

    /// <summary>
    /// The share of the window the rows of <paramref name="table"/> cover, for a fact summed from it: the coverage the wait
    /// series gives, held down to what the table holds. The coverage witness reads wait stats, which outlive the raw tables
    /// (#11406), so a rate over raw rows that divided by the wait coverage read low by the ratio of the two.
    /// </summary>
    public static double CoveredFraction(AnalysisContext context, string table, double waitFraction)
    {
        var clip = For(context).FirstOrDefault(c => string.Equals(c.Table, table, StringComparison.Ordinal));
        return clip is null ? waitFraction : Math.Min(waitFraction, clip.Fraction);
    }

    /// <summary>Stamps <c>coverage_fraction</c> on a fact summed from <paramref name="table"/> (the QUERY_SPILLS rate's divisor, #11406).</summary>
    public static void AddCoverageFraction(Dictionary<string, double> metadata, AnalysisContext context, string table)
    {
        if (context.Coverage is { } coverage)
            metadata["coverage_fraction"] = CoveredFraction(context, table, coverage.Fraction);
    }

    /// <summary>The sentence for the reply's caveat, or null when no table is clipped.</summary>
    public static string? Describe(IReadOnlyList<RawDataClip> clips)
    {
        if (clips.Count == 0) return null;
        var parts = string.Join("; ", clips.Select(c => string.Create(
            CultureInfo.InvariantCulture,
            $"{string.Join(", ", c.Families)} cover {c.HoursCovered:F0} h of the {c.WindowHours:F0} h window (their raw {c.Table} rows start {c.FirstRow:yyyy-MM-dd HH:mm})")));
        return $"RAW RETENTION: {parts}. The raw query and procedure tables are kept for fewer days than the wait series, so those families read only the hours named, and their per-hour values divide by those hours.";
    }

    /// <summary>The structured form of the clips, for the reply's payload. Null when none.</summary>
    public static object? ToPayload(IReadOnlyList<RawDataClip> clips) =>
        clips.Count == 0
            ? null
            : clips.Select(c => new
            {
                families = c.Families,
                table = c.Table,
                first_row = c.FirstRow.ToString("o", CultureInfo.InvariantCulture),
                hours_covered = Math.Round(c.HoursCovered, 1),
                window_hours = Math.Round(c.WindowHours, 1)
            }).ToList();

    /// <summary>
    /// Adds <c>raw_data_coverage</c> only when a table is clipped. The tools' serializer writes nulls, so a null property would change every
    /// clean reply's bytes: with nothing to say the caller's payload comes back untouched (the <see cref="CollectionCaveats.Attach"/> rule).
    /// </summary>
    public static object Attach(object payload, IReadOnlyList<RawDataClip> clips, System.Text.Json.JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(payload);
        if (clips.Count == 0) return payload;

        var node = System.Text.Json.JsonSerializer.SerializeToNode(payload, options)?.AsObject()
            ?? throw new InvalidOperationException("the payload did not serialize to a JSON object");
        node["raw_data_coverage"] = System.Text.Json.JsonSerializer.SerializeToNode(ToPayload(clips), options);
        return node;
    }
}
