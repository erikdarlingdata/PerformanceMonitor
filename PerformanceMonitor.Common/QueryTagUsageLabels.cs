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

namespace PerformanceMonitor.Common;

/// <summary>
/// #6878: the section heading and column header words of the Resource use by query tag screens, shared by the Darling viewer
/// and Lite and matching the web Query Tag Usage page (<c>query-tag-usage.js</c>, <c>SECTIONS</c> and <c>MEASURE_LABELS</c>).
/// MCP field names (<c>plan_cache</c>, <c>cpu_ms</c>) stay the keys of the answers. A name not listed is returned as it came.
/// </summary>
public static class QueryTagUsageLabels
{
    /// <summary>
    /// #8083: the answer of <c>get_resource_use_by_tag</c> on a store that defines no query tag, in Darling and Lite. Every
    /// untagged figure would equal its total, so no section is read and no server is gated.
    /// </summary>
    public const string NoTagsMessage = "No query tags are defined, so there is nothing to roll up by tag: every row in the window would be untagged. create_query_tag adds a tag, and create_query_tag_rule puts work under it.";
    /// #8115: the Query Tag Usage window's whole answer, in Lite and the Darling Viewer, on a store that defines no query tag. Every row of
    /// every section would be untagged and every untagged figure would equal its total, so the window says that once instead of drawing one
    /// "untagged = total" table per server per section.
    /// </summary>
    public const string NoTagsWindowMessage =
        "No query tags are defined. Define a tag and a rule in Manage Query Tags to see resource use by tag.";

    private static readonly Dictionary<string, string> Sections = new()
    {
        ["plan_cache"] = "Plan cache",
        ["query_store"] = "Query Store",
        ["procedures"] = "Procedures",
        ["blocking_reports"] = "Blocking reports",
        ["blocking_snapshots"] = "Blocking snapshots",
        ["deadlocks"] = "Deadlocks",
        ["pg_active_sessions"] = "PostgreSQL",
    };

    private static readonly Dictionary<string, string> Measures = new()
    {
        ["cpu_ms"] = "CPU (ms)",
        ["duration_ms"] = "Duration (ms)",
        ["logical_reads"] = "Logical reads",
        ["logical_writes"] = "Logical writes",
        ["executions"] = "Executions",
        ["peak_memory_pages"] = "Peak memory (pages)",
        ["blocked_ms"] = "Blocked (ms)",
        ["caused_ms"] = "Caused (ms)",
        ["blocked_reports"] = "Blocked reports",
        ["caused_reports"] = "Caused reports",
        ["blocked_snapshots"] = "Blocked snapshots",
        ["caused_snapshots"] = "Caused snapshots",
        ["deadlocks"] = "Deadlocks",
        ["processes"] = "Processes",
        ["active_session_samples"] = "Sampled active sessions",
        ["waiting_session_samples"] = "Of which waiting",
    };

    /// <summary>
    /// #12363: the line every PostgreSQL by-tag table carries (the web page and the Darling viewer): the figures count stored session samples
    /// in the window, so they are never CPU or time and never added to another section.
    /// </summary>
    public const string PgSamplesNote = "Counts of session samples in the window, not CPU or time.";

    /// <summary>#12805: the web page's <c>rangeText</c>. <paramref name="hours"/> is the rolling range's length, 0 for any other range.</summary>
    public static string RangeText(double hours) =>
        hours <= 0 ? "this time range"
        : hours > 48 && hours % 24 == 0 ? $"the last {hours / 24} days"
        : hours == 1 ? "the last hour" : $"the last {hours} hours";

    /// <summary>#12805: the line of a section with no rows, as the web page words it.</summary>
    public static string NoneIn(double hours) => "None in " + RangeText(hours) + ".";

    /// <summary>
    /// #12805: a figure as the web page's <c>fmtFigure</c> draws it: a whole number with no decimals, otherwise one decimal, and two
    /// significant digits under 0.1 so a small share never reads 0.0.
    /// </summary>
    public static string Figure(double value)
    {
        if (!double.IsFinite(value)) return "--";
        if (value == Math.Floor(value)) return value.ToString("#,0", CultureInfo.InvariantCulture);
        if (Math.Abs(value) >= 0.1) return value.ToString("#,0.0", CultureInfo.InvariantCulture);
        var digits = Math.Min(15, 1 - (int)Math.Floor(Math.Log10(Math.Abs(value))));
        return Math.Round(value, digits).ToString("0.###############", CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// #12805: the one line of a section where nothing is tagged, in place of an untagged row and a total that repeats it (the web
    /// page's <c>untaggedLine</c>). <paramref name="columns"/> starts with the tag column; the cells are the figures after it. The
    /// figures are the total's, which holds the deadlocks without a readable graph that no untagged figure counts (#13505).
    /// </summary>
    public static string UntaggedLine(IReadOnlyList<string> columns, IReadOnlyList<string> untagged, IReadOnlyList<string> total) =>
        "Nothing here is tagged. " + (untagged.SequenceEqual(total) ? "The total is all untagged: " : "Total: ")
        + string.Join(", ", total.Select((cell, i) => columns[i + 1] + " " + cell)) + ".";

    /// <summary>#13505: the deadlocks a section counts in its total only, or null when there are none.</summary>
    public static string? UnreadableDeadlocks(int count) => count <= 0
        ? null
        : string.Create(CultureInfo.InvariantCulture, $"{count:N0} {(count == 1 ? "deadlock has" : "deadlocks have")} no readable graph and {(count == 1 ? "counts" : "count")} in the total only.");

    /// <summary>#13505: what a deadlock read that stopped at its ceiling says.</summary>
    public static string DeadlockScanCut(int ceiling) =>
        string.Create(CultureInfo.InvariantCulture, $"Only the newest {ceiling:N0} deadlocks in the range were read.");

    /// <summary>The sentences that are there, in one note, or null when there are none.</summary>
    public static string? JoinNotes(params string?[] notes)
    {
        var said = string.Join(" ", notes.Where(n => !string.IsNullOrWhiteSpace(n)));
        return said.Length == 0 ? null : said;
    }

    /// <summary>#13505: the sentence for a picked tag that a later read no longer finds.</summary>
    public static string PickedTagGone(string? path) => $"The tag '{path}' is no longer there, so every tag is shown.";

    /// <summary>#12805: the tooltip of a tag row, which opens that tag's subtree on a click or Enter.</summary>
    public const string ShowTagTooltip = "Show this tag and its children";

    /// <summary>The section heading for a section's field name ("plan_cache" reads "Plan cache").</summary>
    public static string SectionTitle(string name) => Sections.TryGetValue(name, out var title) ? title : name;

    /// <summary>The column header for a measure's field name ("cpu_ms" reads "CPU (ms)").</summary>
    public static string MeasureLabel(string name) => Measures.TryGetValue(name, out var label) ? label : name;
}
