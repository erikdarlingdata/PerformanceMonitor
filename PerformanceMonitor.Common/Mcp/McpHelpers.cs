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
using System.Threading;

namespace PerformanceMonitor.Common;

/// <summary>
/// Shared helpers for MCP tools.
/// </summary>
internal static class McpHelpers
{
    /// <summary>
    /// A reply figure rounded to <paramref name="digits"/> places where the reply is built (#8572), so a difference or a sum of stored floats
    /// does not reach the reader as 48.06999999999999. Null stays null. Only the written figure is rounded: nothing stored or compared goes through here.
    /// </summary>
    public static double? RoundTo(double? value, int digits) => value is { } v ? Math.Round(v, digits) : null;

    /// <summary>The <see cref="RoundTo(double?, int)"/> form for a decimal figure.</summary>
    public static decimal? RoundTo(decimal? value, int digits) => value is { } v ? Math.Round(v, digits) : null;

    /// <summary>The most decimals a figure in a reply may carry (#8572). A double that prints with more is float noise (9.531238439784213), not a measurement.</summary>
    internal const int MaxReplyDecimals = 6;

    /// <summary>
    /// A reply tree with float noise rounded away (#8572): a number with more than <see cref="MaxReplyDecimals"/> decimals is
    /// rounded by <see cref="TrendPayloads.RoundRate(double, int)"/>, so 9.531238439784213 reads 9.53 and 0.07894736842105263 reads
    /// 0.079. For replies from a drill-down, a fact's metadata or a stored document, where no single field is the one to round.
    /// Integers, strings, nulls and shorter numbers are untouched. The node is changed in place and returned.
    /// </summary>
    internal static System.Text.Json.Nodes.JsonNode? RoundFloatNoise(System.Text.Json.Nodes.JsonNode? node)
    {
        switch (node)
        {
            case System.Text.Json.Nodes.JsonObject obj:
                foreach (var key in obj.Select(p => p.Key).ToList())
                {
                    var child = obj[key];
                    if (RoundedFigure(child) is { } rounded)
                    {
                        obj[key] = rounded;
                    }
                    else
                    {
                        RoundFloatNoise(child);
                    }
                }

                break;
            case System.Text.Json.Nodes.JsonArray array:
                for (var i = 0; i < array.Count; i++)
                {
                    if (RoundedFigure(array[i]) is { } rounded)
                    {
                        array[i] = rounded;
                    }
                    else
                    {
                        RoundFloatNoise(array[i]);
                    }
                }

                break;
        }

        return node;
    }

    /// <summary><see cref="RoundFloatNoise(System.Text.Json.Nodes.JsonNode?)"/> for a reply that is already text. Text that is not a JSON document is returned as it came.</summary>
    internal static string RoundFloatNoise(string json)
    {
        System.Text.Json.Nodes.JsonNode? root;
        try
        {
            root = System.Text.Json.Nodes.JsonNode.Parse(json);
        }
        catch (JsonException)
        {
            return json;
        }

        if (root is not (System.Text.Json.Nodes.JsonObject or System.Text.Json.Nodes.JsonArray))
        {
            return json;
        }

        return RoundFloatNoise(root)!.ToJsonString();
    }

    /// <summary>The rounded replacement for a number node that carries float noise, or null when the node is not such a number.</summary>
    private static System.Text.Json.Nodes.JsonValue? RoundedFigure(System.Text.Json.Nodes.JsonNode? node)
    {
        if (node is not System.Text.Json.Nodes.JsonValue value || !value.TryGetValue<double>(out var figure) || !double.IsFinite(figure))
        {
            return null;
        }

        var text = figure.ToString("R", CultureInfo.InvariantCulture);
        var dot = text.IndexOf('.', StringComparison.Ordinal);
        if (dot < 0)
        {
            return null;
        }

        var end = text.IndexOfAny(['E', 'e'], dot);
        var decimals = (end < 0 ? text.Length : end) - dot - 1;
        if (decimals <= MaxReplyDecimals && end < 0)
        {
            return null;
        }

        var rounded = TrendPayloads.RoundRate(figure, 2);
        return rounded == figure ? null : System.Text.Json.Nodes.JsonValue.Create(rounded);
    }

    /// <summary>
    /// Maximum hours of history allowed (7 days).
    /// </summary>
    public const int MaxHoursBack = 168;

    /// <summary>
    /// Maximum days of history the daily-summary RANGE read allows (a year). Separate from <see cref="MaxHoursBack"/>, whose
    /// seven days is useless on a calendar of months. Bounded because the aggregate scans the raw per-collection series. Shared so
    /// the two SKUs accept the same span.
    /// </summary>
    public const int MaxDailySummaryDaysBack = 366;

    /// <summary>
    /// Maximum rows/items to return.
    /// </summary>
    public const int MaxTop = 1000;

    /// <summary>
    /// Shared JSON serializer options for MCP tool results: compact, not indented (#2350). A model reads the result, and
    /// indentation cost about 23% of the bytes of a record-heavy one (less in tokens).
    ///
    /// <para>Not for the config files (servers.json, profiles, schedules, alert state): people hand-edit those, and their managers
    /// keep their own indented options.</para>
    ///
    /// <para>Nothing parses the output positionally. Field names come from <c>[JsonPropertyName]</c>, not a naming policy.</para>
    /// </summary>
    public static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = false };

    /// <summary>
    /// What a <c>get_database_config</c> read says when its database filter matches nothing in a snapshot that does hold databases.
    /// <c>database_count</c> stays 0. The snapshot is a connect-time reading and the collector skips master, model and msdb.
    /// </summary>
    public const string DatabaseConfigFilterMissNote =
        "No database in the snapshot taken at captured_at matches the filter. This tool reads that snapshot, not the live server: " +
        "a database created since then appears after the next connect, and master, model and msdb are not collected.";

    /// <summary>
    /// #6254: adds <c>read_source</c> to the runs of a <c>get_collection_log</c> page that have one, in page order. A page with none
    /// is returned byte for byte. Shared by Lite and Darling.
    /// </summary>
    public static string WithRunsReadSource(string json, IEnumerable<string?> readSources)
    {
        var sources = readSources.ToList();
        if (sources.All(s => s is null))
        {
            return json;
        }

        var root = System.Text.Json.Nodes.JsonNode.Parse(json)!;
        if (root["runs"] is not System.Text.Json.Nodes.JsonArray runs)
        {
            return json;
        }

        for (var i = 0; i < runs.Count && i < sources.Count; i++)
        {
            if (sources[i] is { } source && runs[i] is System.Text.Json.Nodes.JsonObject run)
            {
                run["read_source"] = source;
            }
        }

        return root.ToJsonString(JsonOptions);
    }

    /// <summary>
    /// #6254: adds <c>read_source</c> to the <c>collectors</c> rows of a <c>get_collection_health</c> reply whose collector has one
    /// (<paramref name="readSources"/> maps collector name to where its newest run read from). A reply with none is returned byte
    /// for byte. Shared by Lite and Darling.
    /// </summary>
    public static string WithCollectorReadSource(string json, IReadOnlyDictionary<string, string> readSources)
    {
        if (readSources.Count == 0)
        {
            return json;
        }

        var root = System.Text.Json.Nodes.JsonNode.Parse(json)!;
        if (root["collectors"] is not System.Text.Json.Nodes.JsonArray collectors)
        {
            return json;
        }

        foreach (var node in collectors)
        {
            if (node is System.Text.Json.Nodes.JsonObject row
                && row["collector"] is System.Text.Json.Nodes.JsonValue name
                && name.TryGetValue<string>(out var collector)
                && readSources.TryGetValue(collector, out var source))
            {
                row["read_source"] = source;
            }
        }

        return root.ToJsonString(JsonOptions);
    }

    /// <summary>
    /// Truncates a string to <paramref name="maxLength"/>, adding a truncation suffix. The cut lands on a whole text element
    /// (<see cref="TextElementCutLength"/>), because a split surrogate pair reaches the caller as U+FFFD.
    /// </summary>
    public static string? Truncate(string? value, int maxLength)
    {
        if (value == null || value.Length <= maxLength) return value;
        return value[..TextElementCutLength(value, maxLength)] + "... (truncated)";
    }

    /// <summary>
    /// <see cref="Truncate"/> for prose (#12396): the cut lands at the last word boundary within <paramref name="maxLength"/>.
    /// Text with no word end inside the limit is cut as <see cref="Truncate"/> cuts it. The kept text is trimmed at the end.
    /// </summary>
    public static string? TruncateAtWord(string? value, int maxLength)
    {
        if (value == null || value.Length <= maxLength) return value;
        var cut = TextElementCutLength(value, maxLength);
        if (cut < value.Length && !char.IsWhiteSpace(value[cut]))
        {
            var boundary = cut;
            while (boundary > 0 && !char.IsWhiteSpace(value[boundary - 1])) boundary--;
            if (boundary > 0 && !string.IsNullOrWhiteSpace(value[..boundary])) cut = boundary;
        }

        return value[..cut].TrimEnd() + "... (truncated)";
    }

    /// <summary>
    /// <see cref="Truncate"/> for statement text (#5320): the WHOLE text is judged first (<see cref="SensitiveStatements.Text"/>),
    /// then cut, because a prefix can be clean while the text past the cut names the secret (a URI's <c>user:secret@</c> trigger
    /// is its closing at-sign).
    /// </summary>
    public static string? TruncateStatement(string? value, int maxLength) =>
        Truncate(SensitiveStatements.Text(value), maxLength);

    /// <summary>
    /// The same filter-then-cut as <see cref="TruncateStatement"/> for a preview that carries no "... (truncated)"
    /// marker because its row has its own truncated flag (the Query Heatmap cell, the FinOps query preview).
    /// </summary>
    public static string? StatementPreview(string? value, int maxLength)
    {
        var filtered = SensitiveStatements.Text(value);
        if (filtered == null || filtered.Length <= maxLength) return filtered;
        return filtered[..TextElementCutLength(filtered, maxLength)];
    }

    /// <summary>
    /// How many UTF-16 units of <paramref name="text"/> to keep so the cut lands on a text-element boundary (an extended grapheme
    /// cluster: an emoji with its modifiers, a letter with its combining accent, a CR LF pair) at or before <paramref name="limit"/>.
    /// Matches the #3625 cut in <c>WebhookAlertService.SlackCutLength</c> on every input, which keeps its own copy because that
    /// project does not reference this one.
    ///
    /// <para>When no whole element fits, the cut falls back to a code-point boundary: one unit before a surrogate pair, else the limit.</para>
    ///
    /// <para>The walk starts at the last position at or before the limit whose two neighbours are both ASCII and not CR then LF. No
    /// ASCII character extends, joins or prefixes its neighbour, so that position is a boundary however the earlier text segments.
    /// An ASCII cut costs the same at any limit. Otherwise the walk goes back and segments forward, so the cost grows with the limit.</para>
    /// </summary>
    internal static int TextElementCutLength(ReadOnlySpan<char> text, int limit)
    {
        if (text.Length <= limit)
        {
            return text.Length;
        }

        if (limit <= 0)
        {
            return 0;
        }

        var start = limit;
        while (start > 0 && !IsAsciiBoundary(text, start))
        {
            start--;
        }

        if (start == limit)
        {
            return limit;
        }

        /* The window handed to the segmenter ends two units past the limit, as in SlackCutLength: two units hold any
           scalar that straddles the limit whole, and every boundary decision is made from the left, so each one at or
           before the limit is the one the full text would make. */
        var cut = start;
        while (true)
        {
            var window = text.Slice(cut, Math.Min(text.Length - cut, limit - cut + 2));
            var element = StringInfo.GetNextTextElementLength(window);
            if (cut + element > limit)
            {
                break;
            }

            cut += element;
        }

        if (cut > 0)
        {
            return cut;
        }

        return char.IsHighSurrogate(text[limit - 1]) && char.IsLowSurrogate(text[limit]) ? limit - 1 : limit;
    }

    private static bool IsAsciiBoundary(ReadOnlySpan<char> text, int index) =>
        char.IsAscii(text[index - 1])
        && char.IsAscii(text[index])
        && !(text[index - 1] == '\r' && text[index] == '\n');

    /// <summary>
    /// compare_analysis's baseline window (#5633 item 12). The comparison window is the last <paramref name="hoursBack"/> hours.
    /// The baseline is the same length and ends <c>baselineHoursBack - hoursBack</c> hours before the comparison's end, so the two
    /// are disjoint only when <c>baselineHoursBack &gt;= 2 x hoursBack</c>. An omitted <paramref name="baselineHoursBack"/> defaults
    /// to <c>hoursBack + 24</c>, raised to 2 x hoursBack when larger. Returns null when valid, with the value in
    /// <paramref name="resolved"/>, else the <see cref="Refusal"/> envelope naming both windows.
    /// </summary>
    public static string? ValidateBaselineWindow(int hoursBack, int? baselineHoursBack, out int resolved)
    {
        resolved = baselineHoursBack ?? Math.Max(hoursBack + 24, 2 * hoursBack);

        if (baselineHoursBack is null && resolved > MaxHoursBack)
        {
            return Refusal("baseline_hours_back", $"hours_back {hoursBack} leaves no room for a baseline window that does not overlap the comparison window inside the {MaxHoursBack}-hour limit (it needs {resolved} hours back). Use an hours_back of {MaxHoursBack / 2} or less.");
        }

        /* #11911: an explicit baseline outside 1-MaxHoursBack is refused under ITS name. ValidateHoursBack(resolved) named hours_back with the
           baseline's value, so a caller who passed hours_back 168 and baseline_hours_back 336 was told hours_back 336 was too long. A baseline
           of MaxHoursBack hours is the furthest back there is, so it leaves a compared window of at most half that. */
        if (baselineHoursBack is { } passed && (passed <= 0 || passed > MaxHoursBack))
        {
            return Refusal("baseline_hours_back", passed <= 0
                ? $"Invalid baseline_hours_back value '{passed}'. Must be a positive integer (1-{MaxHoursBack})."
                : $"baseline_hours_back value '{passed}' exceeds maximum of {MaxHoursBack} hours{DescribeCeiling(MaxHoursBack)}. The baseline window must end inside that, so hours_back can be at most {MaxHoursBack / 2}. Use a smaller baseline_hours_back.");
        }

        if (resolved < 2 * hoursBack)
        {
            /* #12397: past MaxHoursBack / 2 no baseline_hours_back within the limit reaches 2 x hours_back, so the advice is an hours_back that fits the baseline sent or the cap. Otherwise it is a baseline_hours_back of 2 x hours_back, or hours_back as half the baseline. A baseline of 1 admits no hours_back, so that clause is left out (#12425). */
            var advice = 2 * hoursBack > MaxHoursBack
                ? SmallerHoursBackAdvice(resolved)
                : resolved / 2 >= 1
                    ? $"Pass a baseline_hours_back of at least {2 * hoursBack}, or hours_back as {resolved / 2} or less with this baseline_hours_back."
                    : $"Pass a baseline_hours_back of at least {2 * hoursBack}.";
            /* #12425: the baseline window is named by its length and its start, so no figure is below zero when baseline_hours_back is under hours_back. */
            return Refusal("baseline_hours_back", $"The comparison window (the last {CountText.Plural(hoursBack, "hour")}) and the baseline window ({CountText.Plural(hoursBack, "hour")} long, starting {CountText.Plural(resolved, "hour")} back) would overlap: baseline_hours_back {resolved} is below 2 x hours_back ({2 * hoursBack}). {advice}");
        }

        return null;
    }

    /// <summary>
    /// The advice of an overlap refusal whose hours_back is past half the limit: each route is an hours_back with the baseline it goes with,
    /// so the next call is accepted as sent. The caller's own baseline gives <c>baseline / 2</c> (when that is at least 1), the limit gives half of it.
    /// </summary>
    private static string SmallerHoursBackAdvice(int baselineHoursBack)
    {
        var atMost = MaxHoursBack / 2;
        var limit = $"baseline_hours_back is limited to {MaxHoursBack}, so hours_back can be at most {atMost}.";
        if (baselineHoursBack >= MaxHoursBack)
        {
            return $"{limit} Pass hours_back as {atMost} or less.";
        }

        var withThisBaseline = baselineHoursBack / 2;
        return withThisBaseline >= 1
            ? $"{limit} Pass hours_back as {withThisBaseline} or less with this baseline_hours_back, or hours_back as {atMost} or less with baseline_hours_back {MaxHoursBack}."
            : $"{limit} Pass hours_back as {atMost} or less with baseline_hours_back {MaxHoursBack}.";
    }

    /// <summary>
    /// Validates hours_back. Returns null if valid, the <see cref="Refusal"/> envelope if invalid.
    ///
    /// <para>Every validator here returns the envelope, not the sentence (#3739): the call sites read
    /// <c>if (error != null) return error;</c>, so the returned value is the tool's whole result and must be JSON. A caller that
    /// needs the words reads them through <see cref="ErrorMessageOf"/>.</para>
    /// </summary>
    public static string? ValidateHoursBack(int hoursBack) => ValidateHoursBack(hoursBack, MaxHoursBack);

    /// <summary>
    /// <see cref="ValidateHoursBack(int)"/> against a ceiling the read declares (#5562): a bucketed trend read accepts a window
    /// longer than <see cref="MaxHoursBack"/>. Same refusals and sentences with the ceiling swapped in. Refuses, never clamps.
    /// <see cref="MaxHoursBack"/> itself never moves.
    /// </summary>
    public static string? ValidateHoursBack(int hoursBack, int maxHours)
    {
        if (hoursBack <= 0)
            return Refusal("hours_back", $"Invalid hours_back value '{hoursBack}'. Must be a positive integer (1-{maxHours}).");
        if (hoursBack > maxHours)
            return Refusal("hours_back", $"hours_back value '{hoursBack}' exceeds maximum of {maxHours} hours{DescribeCeiling(maxHours)}. Use a smaller value.");
        return null;
    }

    /// <summary>The ceiling as days when it is a whole number of them (168 is " (7 days)"), nothing otherwise.</summary>
    private static string DescribeCeiling(int maxHours) =>
        maxHours % 24 == 0
            ? $" ({maxHours / 24} days)"
            : string.Empty;

    /// <summary>
    /// Validates a <c>days_back</c> parameter against the ceiling its tool declares. Returns null if valid, the refusal if invalid:
    /// the day-grained twin of <see cref="ValidateHoursBack"/>, in the same sentence shape.
    ///
    /// <para>The ceiling is a parameter (#3653) because each tool's bound is the retention of the series it reads: the daily-summary
    /// range a year (<see cref="MaxDailySummaryDaysBack"/>), stall probes 60 days, collector cost 90, store metrics 400.
    /// Refuses, never clamps.</para>
    /// </summary>
    public static string? ValidateDaysBack(int daysBack, int maxDaysBack)
    {
        if (daysBack <= 0 || daysBack > maxDaysBack)
            return Refusal("days_back", $"Invalid days_back value '{daysBack}'. Must be a positive integer (1-{maxDaysBack}).");
        return null;
    }

    /// <summary>
    /// Validates a windowed read's two time knobs together and hands back the window's END, the one call every windowed read makes
    /// in place of a bare <see cref="ValidateHoursBack"/>.
    ///
    /// <para>The span is checked before the anchor, so a caller who sent both wrong hears about <c>hours_back</c> first.
    /// <paramref name="endUtc"/> is meaningful only when this returns null.</para>
    /// </summary>
    public static string? ValidateWindow(int hoursBack, string? asOf, out DateTime endUtc) =>
        ValidateWindow(hoursBack, asOf, MaxHoursBack, out endUtc);

    /// <summary>
    /// <see cref="ValidateWindow(int, string, out DateTime)"/> with the read's own ceiling (#5562), for a bucketed trend read that
    /// accepts a window past <see cref="MaxHoursBack"/>. Lists and rankings use the 168-hour overload, except
    /// <c>get_alert_history</c>, which passes its retention. Refuses, never clamps.
    /// </summary>
    public static string? ValidateWindow(int hoursBack, string? asOf, int maxHours, out DateTime endUtc)
    {
        endUtc = DateTime.UtcNow;

        var hoursError = ValidateHoursBack(hoursBack, maxHours);
        if (hoursError != null)
        {
            return hoursError;
        }

        return ResolveAsOf(asOf, out endUtc);
    }

    /// <summary>
    /// The window validation for the three uncapped reads (<c>get_collection_log</c>, <c>get_current_waits_trend</c>,
    /// <c>get_blocking_stats</c>): a positive span of any length, then the anchor. <see cref="ValidateWindow"/> without its
    /// <see cref="MaxHoursBack"/> ceiling.
    ///
    /// <para>A negative or zero span is refused (#3541 A13), never read as its absolute value: a window that ends before it starts
    /// has no meaning, and a zero-length window holds nothing by construction. The refusal borrows
    /// <see cref="ValidateHoursBack"/>'s first sentence and says there is no ceiling.</para>
    /// </summary>
    public static string? ValidateUncappedWindow(int hoursBack, string? asOf, out DateTime endUtc)
    {
        endUtc = DateTime.UtcNow;

        if (hoursBack <= 0)
        {
            return Refusal("hours_back", $"Invalid hours_back value '{hoursBack}'. Must be a positive integer. A negative or zero window has no meaning and is refused rather than read as its absolute value. This read has no upper bound on hours_back.");
        }

        return ResolveAsOf(asOf, out endUtc);
    }

    /// <summary>
    /// The ONLY spelling <c>summary_date</c> accepts on both SKUs' daily-summary tools: the ISO-8601 calendar
    /// date its own description has always promised.
    /// </summary>
    public const string SummaryDateFormat = "yyyy-MM-dd";

    /// <summary>
    /// Parses <c>get_daily_summary</c>'s <c>summary_date</c>: <paramref name="date"/> is <c>null</c> when the caller sent nothing
    /// (today, resolved by the reader), the UTC date when usable. Returns null when usable, the refusal when not.
    ///
    /// <para>Exact, not general (#3541 A9): a general <see cref="DateTime.TryParse(string, IFormatProvider, DateTimeStyles, out DateTime)"/>
    /// reads <c>01/02/2026</c> as <c>M/d/yyyy</c> under the invariant culture, answering 2 January for a caller who meant 1 February.
    /// This accepts <c>yyyy-MM-dd</c> only, like <see cref="ResolveAsOf"/>, and the refusal names that form.</para>
    /// </summary>
    public static string? ParseSummaryDate(string? summaryDate, out DateTime? date)
    {
        date = null;
        if (string.IsNullOrWhiteSpace(summaryDate))
        {
            return null;
        }

        if (!DateTime.TryParseExact(
                summaryDate.Trim(),
                SummaryDateFormat,
                CultureInfo.InvariantCulture,
                DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal,
                out var parsed))
        {
            return Refusal("summary_date", $"Invalid summary_date value '{summaryDate}'. Expected an ISO-8601 calendar date, yyyy-MM-dd (e.g. 2026-07-09), read as a UTC day. Other spellings, including 07/09/2026, are refused rather than guessed at, because 01/02/2026 reads as two different days depending on who wrote it.");
        }

        date = DateTime.SpecifyKind(parsed, DateTimeKind.Utc).Date;
        return null;
    }

    /// <summary>
    /// Query Store's execution outcomes, spelled as <c>sys.query_store_runtime_stats.execution_type_desc</c> reports them and both
    /// SKUs' collectors store them. <c>get_query_store_top</c>'s <c>execution_type</c> filter validates against this set
    /// (<see cref="ValidateChoice"/>) and filters on the canonical spelling.
    /// </summary>
    public static readonly IReadOnlyList<string> QueryStoreExecutionTypes = new[] { "Regular", "Aborted", "Exception" };

    /// <summary>
    /// #9341: why a Query Store ranking is empty over a window whose collector runs stored rows. A window is placed by each
    /// interval's start time, so an interval that started before it, such as an hourly interval still open, is not in it yet.
    /// Shared by both SKUs.
    /// </summary>
    public const string QueryStoreNoIntervalInWindow =
        "The window holds no Query Store interval yet. A window is placed by each interval's start time, so an hourly interval that is still open, or one that started before the window, is not in it. Try a wider window with hours_back.";

    /// <summary>
    /// The <c>empty</c> answer for an <c>execution_type</c> filter that matched nothing while the same read without it returns rows.
    /// It is a measured zero: Query Store is collecting and the window has rows, just none with that outcome, so the "Query Store may
    /// not be enabled" guess would be false. Shared by both SKUs.
    ///
    /// <para><paramref name="scopeText"/> (#5245) is for a read over several databases: the whole phrase (" for the chosen
    /// databases") replaces the <c>in database 'X'</c> text. Null leaves the one-name text.</para>
    /// </summary>
    public static string QueryStoreExecutionTypeEmpty(string executionType, int hoursBack, string? databaseName, object? hints = null, string? scopeText = null)
    {
        var scope = scopeText ?? (string.IsNullOrWhiteSpace(databaseName) ? "" : $" in database '{databaseName}'");
        return Status(
            "empty",
            $"No {executionType} executions{scope} in the {hoursBack}-hour window searched. The same read without "
            + "execution_type returns rows, so Query Store is collecting and this is a measured zero, not missing "
            + "data. Omit execution_type to see the other outcomes.",
            hints);
    }

    /// <summary>
    /// The <c>empty</c> answer for a <c>module_name</c> filter (#4057) that matched nothing while the same read without the filters
    /// returns rows: a measured zero, not the "may not be enabled" guess. Names an <c>execution_type</c> filter too when one rode
    /// along. Both SKUs pass their window floor (<paramref name="windowTruncated"/> and the served window as
    /// <paramref name="hints"/>), because the raw tier can stop short of the window asked for (#2364 Darling, #4231 Lite).
    /// <paramref name="scopeText"/> (#5245) is the several-databases phrase, as on <see cref="QueryStoreExecutionTypeEmpty"/>.
    /// </summary>
    public static string QueryStoreModuleEmpty(
        string moduleName, string? executionType, int hoursBack, string? databaseName,
        bool windowTruncated = false, object? hints = null, string? scopeText = null)
    {
        var outcome = executionType is null ? "" : $" with execution_type {executionType}";
        var scope = scopeText ?? (string.IsNullOrWhiteSpace(databaseName) ? "" : $" in database '{databaseName}'");
        return Status(
            "empty",
            $"No Query Store rows matched module_name '{moduleName}'{outcome}{scope} in the {hoursBack}-hour window "
            + "searched. The same read without the filters returns rows, so Query Store is collecting and this is a "
            + "measured zero. The match is exact and case-sensitive on the schema-qualified name the collector records "
            + "(the full_name get_top_procedures_by_cpu returns), applied after interval deduplication and before ranking."
            + (windowTruncated
                ? " The raw tier did not reach the whole window (window_truncated), so the module may have run before "
                  + "effective_start."
                : ""),
            hints);
    }

    /// <summary>
    /// Validates an optional enumerated filter, a parameter whose values are a closed set the caller cannot see. Returns null when
    /// the caller sent nothing or a member of the set, else the refusal naming the whole set. The match is case-insensitive, and the
    /// caller uses the canonical spelling from <paramref name="accepted"/> downstream.
    ///
    /// <para>Refuses rather than filters to nothing (#3541 A13): an unknown value in an equality filter returns an empty list that
    /// reads "no facts of that kind". Only a refusal that lists the set lets the caller fix it.</para>
    /// </summary>
    public static string? ValidateChoice(string? value, IReadOnlyCollection<string> accepted, string paramName)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        foreach (var candidate in accepted)
        {
            if (string.Equals(candidate, value.Trim(), StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }
        }

        return Refusal(paramName, $"Invalid {paramName} value '{value}'. Accepted values: {string.Join(", ", accepted)}. Omit it for all.");
    }

    /// <summary>
    /// The <c>as_of</c> parameter's description, shared verbatim by every windowed read on both SKUs, so the two cannot describe
    /// it differently.
    ///
    /// <para>The text is paid by every tool that carries it in every client that loads the catalog (#3898), so it keeps only what a
    /// caller must act on: the anchor is the window's END, a bare date is 00:00 UTC, omitting it means now, and a past incident is
    /// <c>as_of</c> at its end, never a wider <c>hours_back</c>. The reason for that last rule (a wider window is a different
    /// aggregate) lives in the server instructions under "Asking about a PAST window".</para>
    /// </summary>
    public const string AsOfDescription =
        "Optional ISO-8601 UTC END of the window (2026-08-18T14:30:00Z; 2026-08-18 = 00:00 UTC); " +
        "default now. For a past incident set as_of to its end; do not widen hours_back.";

    /// <summary>
    /// <see cref="AsOfDescription"/> for the reads whose span is measured in days. Separate because the shared text names
    /// <c>hours_back</c>, which these tools do not have: a caller would send it and the key would be ignored. The anchor day is
    /// included (the reader keeps the UTC date and ends the range on it), hence "LAST day" and no 00:00 caveat (#3898).
    /// </summary>
    public const string AsOfDaysDescription =
        "Optional ISO-8601 UTC LAST day of the range (2026-08-18; only the UTC date counts); default today. " +
        "For a past month set as_of to its last day; do not widen days_back.";

    /// <summary>
    /// The one clause every tool that publishes the window floor carries in its description, on both SKUs (#3653 item 17, #3703).
    ///
    /// <para><c>truncated</c> is the page cut (the caller's <c>limit</c> bit, remedy a bigger <c>limit</c>). <c>window_truncated</c> is
    /// the store's reach: the served series begins later than the requested start (#2364, #2353), beside <c>effective_start</c> and
    /// <c>effective_hours_back</c>, and no <c>limit</c> changes it. A client that reads one as the other raises the cap, the wrong
    /// move. Leading space: it is appended to each tool's own sentence.</para>
    ///
    /// <para>The WIRE CHANGE sentence stays served until the rename has shipped for one release (#3898). On a split description it
    /// sits in the guide tail get_tool_guide serves, else in the tools/list text.</para>
    /// </summary>
    public const string WindowTruncatedDescription =
        " window_truncated is true when the first point served is later than the start of the window: the store holds nothing earlier in this window at this tier. " +
        "It does not say why (retention, a query first seen later, a server that collected later); effective_start / " +
        "effective_hours_back say where the answer begins. A trend that names the tier (get_query_trend and the duration trends) " +
        "allows the first point 90 minutes of slack before it says truncated (an hourly bucket can begin up to an hour after a start that falls mid-hour, " +
        "and a raw series a collection cadence or two late), so inside that slack effective_start is later than the start while window_truncated stays false. Such a trend " +
        "adds start_older_than_tier, true only when the start is older than the tier that answered keeps (tier_keeps_days says how long): " +
        "only then has the earlier part aged out of that tier. That is the window floor, not a page cut: no limit " +
        "changes it. WIRE CHANGE: formerly named truncated.";

    /// <summary>
    /// The clock sentence of a SQL Server read whose every stamp is the store's naive UTC (<c>collection_time</c> and the bucket
    /// starts cut from it, <c>event_time</c>, <c>deadlock_time</c>, <c>interval_start_time_utc</c>, a latest snapshot's
    /// <c>captured_at</c>). Leading space: it is appended to the tool's prose, ahead of the shared closing sentences. Lite's
    /// <c>get_cpu_utilization</c>, stamped on the monitored server's clock, carries its own sentence.
    /// </summary>
    public const string UtcStampsDescription =
        " Every stamp here is UTC, not the monitored server's clock (get_server_properties has its utc_offset_minutes).";

    /// <summary>The clock sentence of <c>get_daily_summary_range</c>, whose row is a calendar day cut from UTC
    /// <c>collection_time</c>.</summary>
    public const string UtcDayDescription =
        " summary_date is a UTC day, not the monitored server's (get_server_properties has its utc_offset_minutes).";

    /// <summary>The clock sentence of a PostgreSQL target's time series, whose points are stamped
    /// <c>collection_time</c>; those targets have no <c>get_server_properties</c> offset to point at.</summary>
    public const string UtcCollectionTimeDescription =
        " collection_time is UTC, not the monitored server's clock.";

    /// <summary>The clock sentence of a PostgreSQL target's series whose points are stamped <c>sample_time</c>
    /// (get_pg_cpu_utilization's Performance Insights buckets).</summary>
    public const string UtcSampleTimeDescription =
        " sample_time is UTC, not the monitored server's clock.";

    /// <summary>
    /// #4966: <c>effective_start</c> as every window-floor payload prints it, always UTC with the trailing Z, on both SKUs. The
    /// served start is either the asked-for start (UTC) or the floor read off the store (naive), and a plain "o" printed the Z for
    /// only one. Only the kind is set: the instant is never shifted (no <c>ToUniversalTime</c>, which would take a naive floor for
    /// local time). A payload that keeps the store's naive form on every path does not call this.
    /// </summary>
    public static string FormatEffectiveStart(DateTime effectiveStart) =>
        DateTime.SpecifyKind(effectiveStart, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /// <summary>
    /// #11216: a stored collection instant (captured_at, last_collection, generated_at, window_start and the like) as UTC with the
    /// trailing Z. A <c>DateTime</c> read from the store has <c>Kind=Unspecified</c>, which a plain "o" writes without a zone,
    /// beside <c>sqlserver_start_time</c> which ends in Z. Only the kind is set: the instant is never shifted. Pass only a value
    /// whose frame is UTC, never one on a monitored server's own clock.
    /// </summary>
    public static string FormatUtcInstant(DateTime utcInstant) =>
        DateTime.SpecifyKind(utcInstant, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /// <summary><see cref="FormatUtcInstant(DateTime)"/> for an instant that may be absent: null stays null.</summary>
    public static string? FormatUtcInstant(DateTime? utcInstant) =>
        utcInstant is DateTime instant ? FormatUtcInstant(instant) : null;

    /// <summary>
    /// #5015: <see cref="FormatEffectiveStart(DateTime)"/> for an instant that may be absent (the oldest or newest of a page of
    /// events with a nullable time column). Every <c>oldest_returned_*</c> and <c>newest_returned_*</c> bound goes through it.
    /// </summary>
    public static string? FormatEffectiveStart(DateTime? effectiveStart) =>
        effectiveStart is DateTime instant ? FormatEffectiveStart(instant) : null;

    /// <summary>
    /// #6127: the whole hours back from <paramref name="windowEnd"/> that reach <paramref name="newestMeasuredDeltaAt"/>,
    /// rounded up, so a window of that many hours ending at the same anchor contains the snapshot.
    /// </summary>
    public static int SuggestedHoursBack(DateTime newestMeasuredDeltaAt, DateTime windowEnd) =>
        Math.Max(1, (int)Math.Ceiling((windowEnd - newestMeasuredDeltaAt).TotalHours));

    /// <summary>
    /// #6127, one sentence for both products: the window stored query_stats snapshots, but none carries a measured delta, so no CPU
    /// can be attributed. A CPU figure is the change in a plan's counters between two snapshots, and a plan sighted once or
    /// sighted again with unmoved counters stores zero deltas, which the ranking leaves out. Says which window would answer, when
    /// the store holds one.
    /// </summary>
    public static string SnapshotsWithoutDeltaMessage(string serverName, int hoursBack, long snapshots, DateTime? newestMeasuredDeltaAt, DateTime windowEnd)
    {
        var message = $"{serverName} stored {CountText.Plural(snapshots, "query_stats snapshot")} in the last {CountText.Plural(hoursBack, "hour")}, but none carries a measured delta, so no CPU can be attributed to a query in this window. "
            + "A CPU figure is the change in a plan's counters between two snapshots of the same plan; a plan sighted once, or sighted again with unmoved counters, stores zero deltas and is left out of the ranking. "
            + "This is not a collection gap, and collection health showing stored rows is consistent with it.";
        if (newestMeasuredDeltaAt is { } newest)
        {
            message += $" The newest snapshot with a measured delta is at {FormatEffectiveStart(newest)}; a window that reaches it (hours_back {SuggestedHoursBack(newest, windowEnd)} or more with the same as_of) answers.";
        }
        else
        {
            message += " No snapshot in the raw tier up to the window's end carries a measured delta, so a wider raw window does not answer; a window the hourly rollup holds (a longer hours_back) may.";
        }

        return message;
    }

    /// <summary>
    /// How far past <c>now</c> an <c>as_of</c> anchor may sit and still be accepted: the client-clock allowance. An agent whose
    /// clock runs a minute or two fast must not be refused, and the store's newest row is minutes old anyway. Beyond it is a real
    /// request for data that cannot exist yet.
    /// </summary>
    public static readonly TimeSpan AsOfFutureTolerance = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The only spellings <c>as_of</c> accepts, an allowlist rather than a general date parse: under the invariant culture
    /// <see cref="DateTime.TryParse(string, IFormatProvider, DateTimeStyles, out DateTime)"/> reads <c>01/02/2026</c> as
    /// <c>M/d/yyyy</c>, silently answering 2 January for a caller who meant 1 February.
    ///
    /// <para><c>K</c> matches an empty offset, a <c>Z</c> and a <c>±HH:mm</c>, so one format covers all three documented shapes. A
    /// space in place of the <c>T</c> is not accepted: the refusal names the forms that work.</para>
    /// </summary>
    private static readonly string[] AsOfFormats =
    {
        "yyyy-MM-dd",
        "yyyy-MM-ddTHH:mmK",
        "yyyy-MM-ddTHH:mm:ssK",
        "yyyy-MM-ddTHH:mm:ss.FFFFFFFK",
    };

    /// <summary>
    /// Resolves the END of a windowed read from the optional <c>as_of</c> anchor: <paramref name="endUtc"/> is
    /// <see cref="DateTime.UtcNow"/> when the caller sent nothing (#2495), else the parsed instant. Returns null when usable, an
    /// error message when not.
    ///
    /// <para>Refuses rather than substitutes, like <see cref="ValidateTop"/>: falling back to now answers a different question
    /// than the one asked, and nothing in the answer says so.</para>
    ///
    /// <para>There is no lower bound. An <c>as_of</c> older than the store holds gets the read's own <c>empty</c> or
    /// <c>unavailable</c> status, and a floor would have to guess at retention, which varies per deployment, server and collector.
    /// The span is still bounded by <see cref="ValidateHoursBack"/>.</para>
    /// </summary>
    public static string? ResolveAsOf(string? asOf, out DateTime endUtc)
    {
        var now = DateTime.UtcNow;
        endUtc = now;
        s_asOfAnchor.Value = null;

        if (string.IsNullOrWhiteSpace(asOf))
        {
            return null;
        }

        /* AssumeUniversal so a bare "2026-08-18T14:30:00" is read as UTC rather than as the SERVICE host's
           local time — the store is UTC throughout, the caller is an agent on some other machine, and a
           silent local-time reading would shift the window by the host's offset with nothing to show for it.
           AdjustToUniversal then normalises an explicit offset ("...+02:00") into the same UTC instant. */
        if (!DateTime.TryParseExact(
                asOf.Trim(),
                AsOfFormats,
                CultureInfo.InvariantCulture,
                DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal,
                out var parsed))
        {
            return Refusal("as_of", $"Invalid as_of value '{asOf}'. Expected an ISO-8601 UTC instant: '2026-08-18T14:30:00Z', " +
                   "'2026-08-18T14:30:00' (read as UTC), '2026-08-18T16:30:00+02:00', or '2026-08-18' for midnight UTC.");
        }

        if (parsed > now + AsOfFutureTolerance)
        {
            return Refusal("as_of", $"as_of value '{asOf}' is in the future. A stored read cannot cover data that has not been collected yet; anchor at or before now (UTC).");
        }

        endUtc = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
        s_asOfAnchor.Value = endUtc;
        return null;
    }

    /// <summary>
    /// #12276: one UTC instant a caller names as a window bound (<c>window_start</c>, <c>window_end</c>), in the spellings
    /// <c>as_of</c> accepts and with the same future tolerance. Unlike <see cref="ResolveAsOf"/> it leaves the per-call anchor alone,
    /// because a bound is not the window's anchor. Null when usable, the <see cref="Refusal"/> envelope when not.
    /// </summary>
    public static string? ParseWindowBound(string parameter, string text, out DateTime utc)
    {
        utc = default;
        if (!DateTime.TryParseExact(
                text.Trim(),
                AsOfFormats,
                CultureInfo.InvariantCulture,
                DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal,
                out var parsed))
        {
            return Refusal(parameter, $"Invalid {parameter} value '{text}'. Expected an ISO-8601 UTC instant: '2026-08-18T14:30:00Z', " +
                   "'2026-08-18T14:30:00' (read as UTC), '2026-08-18T16:30:00+02:00', or '2026-08-18' for midnight UTC.");
        }

        if (parsed > DateTime.UtcNow + AsOfFutureTolerance)
        {
            return Refusal(parameter, $"{parameter} value '{text}' is in the future. A stored read cannot cover data that has not been collected yet; use an instant at or before now (UTC).");
        }

        utc = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
        return null;
    }

    /// <summary>The anchor the current tool call's <c>as_of</c> resolved to, or null when the call named none.
    /// Set by <see cref="ResolveAsOf"/> in the tool's own flow, so an empty-window sentence can say which window it
    /// looked at without every reply builder carrying the anchor through its signature.</summary>
    private static readonly AsyncLocal<DateTime?> s_asOfAnchor = new();

    /// <summary>Sets the anchor <see cref="InTheLast"/> reads, for a reply builder whose own async frame did not resolve
    /// <c>as_of</c> (the anchor <see cref="ResolveAsOf"/> sets in a nested async method does not flow back to its caller).</summary>
    public static void AnchorAsOf(DateTime? anchor) => s_asOfAnchor.Value = anchor;

    /// <summary>
    /// "in the last 24 hours" for a read that ended now, and "in the 24 hours ending at 2026-11-10 12:00 UTC" for a read anchored at
    /// <c>as_of</c>, so an empty-window sentence does not describe a window nobody asked for. <paramref name="span"/> is the counted
    /// span ("24 hours", "7 days").
    /// </summary>
    public static string InTheLast(string span)
    {
        return s_asOfAnchor.Value is { } anchor
            ? string.Create(CultureInfo.InvariantCulture, $"in the {span} ending at {anchor:yyyy-MM-dd HH:mm} UTC")
            : $"in the last {span}";
    }

    /// <summary>
    /// The clock a whole-day read rates its last day against (#7504). Such a read keeps only the anchor's UTC date, so rating over
    /// the hours from midnight to the anchor gave no rate for a bare date and too high a rate for a mid-day stamp. The clock is
    /// the end of the anchor's date, or now while that date is still running. A read with no anchor is already at now.
    /// </summary>
    public static DateTime DayAnchorClock(string? asOf, DateTime endUtc)
    {
        if (string.IsNullOrWhiteSpace(asOf))
        {
            return endUtc;
        }

        var dayEnd = DateTime.SpecifyKind(endUtc.Date.AddDays(1), DateTimeKind.Utc);
        var now = DateTime.UtcNow;
        return dayEnd < now ? dayEnd : now;
    }

    /// <summary>
    /// #7903: the name filter <c>get_perfmon_stats</c> applies to <c>counter_name</c> and <c>instance_name</c> on both products. The
    /// rows whose name equals <paramref name="wanted"/> ignoring case, else the rows whose name contains it, so 'Transactions/sec'
    /// does not return Write Transactions/sec beside it. A null or empty <paramref name="wanted"/> keeps every row, and a row with a
    /// null name never matches a filter.
    /// </summary>
    public static IReadOnlyList<T> FilterByNameExactThenContains<T>(IEnumerable<T> rows, Func<T, string?> name, string? wanted)
    {
        var list = rows as IReadOnlyList<T> ?? rows.ToList();
        if (string.IsNullOrEmpty(wanted))
            return list;

        var exact = list.Where(r => string.Equals(name(r), wanted, StringComparison.OrdinalIgnoreCase)).ToList();
        if (exact.Count > 0)
            return exact;

        return list.Where(r => name(r) is { } n && n.Contains(wanted, StringComparison.OrdinalIgnoreCase)).ToList();
    }

    /// <summary>
    /// Validates top/limit. Returns null if valid, the <see cref="Refusal"/> envelope if invalid (<c>hints.parameter</c> is
    /// <paramref name="paramName"/>).
    /// </summary>
    public static string? ValidateTop(int top, string paramName = "limit") => ValidateTop(top, MaxTop, paramName);

    /// <summary>
    /// <see cref="ValidateTop(int, string)"/> against a tool's own ceiling, for a read whose page is smaller than
    /// <see cref="MaxTop"/> (#7610: <c>find_queries_by_text</c> returns text excerpts, so its ceiling is 50). The
    /// refusal reads the same, with <paramref name="max"/> where the shared ceiling would be.
    /// </summary>
    public static string? ValidateTop(int top, int max, string paramName = "limit")
    {
        if (top <= 0)
            return Refusal(paramName, $"Invalid {paramName} value '{top}'. Must be a positive integer (1-{max}).");
        if (top > max)
            return Refusal(paramName, $"{paramName} value '{top}' exceeds maximum of {max}. Use a smaller value.");
        return null;
    }

    /// <summary>
    /// Validates an optional Query Store <c>query_id</c> filter (#10845). Returns null when it is omitted or 1 or more, the
    /// <see cref="Refusal"/> envelope for a smaller one: Query Store numbers its queries from 1, so no row matches 0 or below.
    /// </summary>
    public static string? ValidateQueryId(long? queryId, string paramName = "query_id") =>
        queryId is { } id && id < 1
            ? Refusal(paramName, $"Invalid {paramName} value '{id}'. Must be a positive integer (a Query Store query_id).")
            : null;

    /// <summary>
    /// Turns a read fetched at <c>limit + 1</c> into the page the caller asked for and the truncation the extra row proves (#3541
    /// A3, #3594: bound the page, not the request).
    ///
    /// <para><c>rows.Count &gt;= limit</c> says "more" for a window of exactly <c>limit</c> rows (#3653). An extra row past the cap
    /// is an observation: it either came back or it did not.</para>
    ///
    /// <para><c>Page</c> is <paramref name="fetched"/> itself when nothing was cut, else its first <paramref name="limit"/> rows, so
    /// every count taken off it counts the page, never the over-fetch. A window total comes from <c>COUNT(*) OVER ()</c> on the
    /// reader's own statement, above the <c>LIMIT</c> (#3613).</para>
    ///
    /// <para>A fetch larger than <c>limit + 1</c> is fine: <c>Count &gt; limit</c> still holds. Callers run
    /// <see cref="ValidateTop"/> first, so <paramref name="limit"/> is positive.</para>
    /// </summary>
    public static (IReadOnlyList<T> Page, bool Truncated) BoundPage<T>(IReadOnlyList<T> fetched, int limit)
    {
        var truncated = fetched.Count > limit;
        IReadOnlyList<T> page = truncated ? fetched.Take(limit).ToList() : fetched;
        return (page, truncated);
    }

    /// <summary>
    /// Validates an optional millisecond floor, a <c>min_*_ms</c> filter. Returns null when the caller sent nothing or a usable
    /// value, an error message otherwise.
    ///
    /// <para>A negative floor is refused, like <see cref="ValidateTop"/>: it matches every row, and on a read where the floor also
    /// changes the ordering it hands back a differently sorted page with nothing to say the filter did not apply.</para>
    ///
    /// <para>Zero is accepted and differs from omitting the parameter: it admits every row and switches an ordering-switching read
    /// to rank by duration. Callers test for <c>null</c>, never falsiness.</para>
    ///
    /// <para>Non-finite is refused, and checked first because a negative test cannot see it: every comparison against <c>NaN</c> is
    /// false, and so is <c>+Infinity &lt; 0</c>. The web surface reaches all three, because <c>double.TryParse</c> accepts the
    /// literals <c>NaN</c> and <c>Infinity</c>, and an oversized number like <c>1e400</c> overflows to <c>+Infinity</c>. None can
    /// match a run, so accepting one returns an empty duration-ranked page.</para>
    /// </summary>
    public static string? ValidateMinMs(double? minMs, string paramName)
    {
        if (minMs is { } value && !double.IsFinite(value))
            return Refusal(paramName, $"Invalid {paramName} value '{Ms(minMs)}'. A duration floor must be a finite number. NaN and Infinity parse but can never match a run, so the read would come back empty and duration-ranked with nothing to say the floor was unusable. Note that an oversized number overflows to Infinity rather than being rejected as too large.");
        if (minMs is < 0)
            return Refusal(paramName, $"Invalid {paramName} value '{Ms(minMs)}'. A duration floor cannot be negative. Use 0 to admit every row, or omit it entirely.");
        return null;
    }

    /// <summary>
    /// A millisecond figure rendered for a message, invariant-culture, so a refusal does not spell <c>2.5</c> as <c>2,5</c> under a
    /// comma-decimal host locale while the JSON payload spells it invariantly.
    /// </summary>
    private static string Ms(double? value) =>
        value?.ToString(CultureInfo.InvariantCulture) ?? "";

    /// <summary>
    /// The two values <c>get_collection_log</c>'s <c>order</c> field takes on both SKUs. Constants because an MCP client keys on
    /// them, so the products must spell them identically.
    /// </summary>
    public const string CollectionLogOrderNewestFirst = "collection_time_desc";

    /// <inheritdoc cref="CollectionLogOrderNewestFirst"/>
    public const string CollectionLogOrderSlowestFirst = "duration_ms_desc";

    /// <summary>
    /// Names <c>get_collection_log</c>'s active filters back to the caller, for the status message a filtered read with no matches
    /// returns. Shared so both SKUs say the same words. The phrase slots after "...matched ", so it names the constraint rather than
    /// forming a sentence.
    ///
    /// <para>A list joined with "with" (#3869), not a per-subset cascade: the arms grow with every filter, and a missing arm drops a
    /// filter from the sentence that names what was applied.</para>
    /// </summary>
    public static string DescribeCollectionLogFilters(
        string? collectorName, double? minDurationMs, string? status = null)
    {
        var applied = new List<string>(3);

        if (!string.IsNullOrWhiteSpace(collectorName))
            applied.Add($"collector_name '{collectorName.Trim()}'");
        if (minDurationMs is not null)
            applied.Add($"min_duration_ms {Ms(minDurationMs)}");

        /* Named in the STORED spelling, not the caller's: the filter matched case-insensitively, so echoing
           "error" in a sentence about rows whose status reads "ERROR" would read as a mismatch rather than
           as the value that was applied. */
        if (!string.IsNullOrWhiteSpace(status))
            applied.Add($"status {status.Trim().ToUpperInvariant()}");

        /* Unreachable from every caller, which ask only when a filter was supplied. Written out rather than
           left to emit an empty string, because that would render "matched " with nothing after it -- a
           formatting bug in the one message whose whole job is to name what was applied, and one that would
           read as a product defect rather than as a misuse of this helper. */
        return applied.Count == 0 ? "no filters" : string.Join(" with ", applied);
    }

    /// <summary>
    /// The one wire shape a tool failure takes, on both SKUs: the <see cref="Status"/> envelope with <c>status</c> = <c>error</c>,
    /// the sentence <c>Error during {operation}: {ex.Message}</c> as <c>message</c>, and the operation again under
    /// <c>hints.operation</c> so a client can branch on which read failed. Every <c>catch</c> in every tool body returns through here
    /// (#3653 Q11), so a client keyed on <c>status</c> never reads a failure as successful prose. This includes the frozen
    /// Dashboard twin, which links this assembly.
    ///
    /// <para>A client branches on <c>status</c>. <c>error</c> is a failure to answer (the read threw), the only status to retry or
    /// report. The four miss words (<c>empty</c>, <c>not_collected</c>, <c>unavailable</c>, <c>precondition</c>) are answers about
    /// the data and are never produced here. Data results never carry a top-level <c>message</c>, which lets a consumer tell the
    /// envelope from data without a schema (the web dashboard's <c>classifyResponse</c> relies on it).</para>
    ///
    /// <para>A refusal (a request the tool cannot serve as given: a bad <c>hours_back</c>, an unresolvable <c>server_name</c>, a
    /// missing required parameter) does not come through here. It goes through <see cref="Refusal"/> with status <c>invalid</c>
    /// (#3739), which the web surface answers 400 where a failure answers 500.</para>
    /// </summary>
    /// <param name="operation">The tool name (every call site passes it); echoed in the sentence and as <c>hints.operation</c>.</param>
    /// <param name="ex">The caught exception; only its <see cref="Exception.Message"/> reaches the wire.</param>
    public static string FormatError(string operation, Exception ex)
    {
        return Status("error", ErrorSentence(operation, ex), new { operation });
    }

    /// <summary>
    /// The failure grammar itself, <c>Error during {operation}: {ex.Message}</c>, for the surfaces that render an error as text
    /// rather than on the MCP wire (the triage page's per-section <c>error</c> field, the web surface's <c>{"error": ...}</c> body).
    /// <see cref="FormatError"/> wraps this sentence in the envelope, so the words cannot drift.
    /// </summary>
    public static string ErrorSentence(string operation, Exception ex) =>
        IsClientTimeout(ex)
            ? $"Error during {operation}: {CommandTimeoutToken}: {ex.Message}"
            : $"Error during {operation}: {ex.Message}";

    /// <summary>
    /// The stable token <see cref="ErrorSentence"/> puts after the operation when the client's own command timeout stopped the read
    /// (#8570). The driver timeout (30 s) fires before the role's <c>statement_timeout</c> (60 s), so the store never reports
    /// SQLSTATE 57014 and the driver prose matched nothing a web surface could classify. The service's sentence matcher anchors on
    /// this word the way it anchors on a SQLSTATE.
    /// </summary>
    public const string CommandTimeoutToken = "command timeout";

    /// <summary>True for a <see cref="TimeoutException"/>, bare or wrapped by the database driver's own exception (a
    /// <see cref="System.Data.Common.DbException"/>, which is what Npgsql's exception derives from). The same two shapes the service's
    /// live-exception classifier treats as a statement timeout. A <see cref="TimeoutException"/> inside any OTHER wrapper is not one: an
    /// HttpClient request that timed out is a <see cref="TaskCanceledException"/> over a <see cref="TimeoutException"/>, and it is no store timeout.</summary>
    internal static bool IsClientTimeout(Exception ex) =>
        ex is TimeoutException || (ex is System.Data.Common.DbException && ex.InnerException is TimeoutException);

    /// <summary>
    /// The one wire shape a tool refusal takes, on both SKUs: <see cref="FormatError"/>'s twin for a request that cannot be served
    /// as given (a parameter the tool cannot honor, a required parameter not sent, a server name that resolves to nothing, a write
    /// body that will not parse). The envelope has <c>status</c> = <c>invalid</c>, the validator's sentence as <c>message</c>, and the
    /// refused parameter under <c>hints.parameter</c>, so a client can branch on what to fix without parsing prose.
    ///
    /// <para>The word is <c>invalid</c> (#3739): the write tools already used it for a body that would not parse, and the web
    /// surfaces map it to HTTP 400, the envelope as the body. <c>error</c> maps to 500, which a bad <c>limit</c> must not be.</para>
    ///
    /// <para>The hint is the parameter, not the operation: the producers are the shared validators and server resolvers, which know
    /// the parameter they refused and not the tool that called them. They build the envelope, so the
    /// <c>if (error != null) return error;</c> idiom at every call site passes it through untouched.</para>
    /// </summary>
    /// <param name="parameter">The parameter that was refused, by its wire name (<c>hours_back</c>, <c>server_name</c>, ...); echoed as <c>hints.parameter</c>.</param>
    /// <param name="sentence">The refusal itself: what was refused and what is accepted. Reaches the wire as <c>message</c>, verbatim.</param>
    public static string Refusal(string parameter, string sentence)
    {
        return Status("invalid", sentence, new { parameter });
    }

    /// <summary>
    /// The sentence a server-name miss opens with, shared by Darling's and Lite's resolvers (#7077). It always begins
    /// "Could not resolve server." because callers match on those words, then says whether the name matched no monitored server or
    /// none was sent and several are monitored. The caller appends " Available servers:\n" and the list.
    /// </summary>
    /// <param name="serverName">The name the caller sent, or null or blank when it sent none.</param>
    /// <param name="serverCount">How many servers are monitored.</param>
    public static string ServerMissOpening(string? serverName, int serverCount)
    {
        if (!string.IsNullOrWhiteSpace(serverName))
        {
            return $"Could not resolve server. No monitored server matches '{serverName.Trim()}'.";
        }

        return serverCount > 1
            ? $"Could not resolve server. server_name is required because {serverCount} servers are monitored."
            : "Could not resolve server.";
    }

    /// <summary>
    /// The bytes every error envelope begins with. <see cref="Status"/> serializes <c>status</c> first and compact, so
    /// <c>{"status":"error",</c> is exact, and the closing quote and comma keep a first key that merely starts with <c>status</c>,
    /// or a status of <c>error_count</c>, from matching.
    /// </summary>
    public const string ErrorEnvelopePrefix = "{\"status\":\"error\",";

    /// <summary>
    /// The bytes every refusal envelope begins with, <see cref="ErrorEnvelopePrefix"/>'s twin for <see cref="Refusal"/>. It also
    /// matches the write tools' <c>Outcome("invalid", ...)</c>, which serialize the same shape: one word, one recognizer, one HTTP
    /// code on both surfaces.
    /// </summary>
    public const string InvalidEnvelopePrefix = "{\"status\":\"invalid\",";

    /// <summary>
    /// Whether a tool result is the error envelope (a caught exception). A prefix test rather than a parse, because the callers
    /// (the web status mapping, the test guards) sit on the hot path of every response and a parse of a record-heavy page would
    /// cost more than the data. Leading whitespace is tolerated like the web surface's <c>{</c>-sniff. A refusal is not this
    /// envelope (#3739): it is <see cref="IsRefusalEnvelope"/>'s, so 500 and 400 are two prefix tests.
    /// </summary>
    public static bool IsErrorEnvelope(string? result) =>
        result is not null
        && result.AsSpan().TrimStart().StartsWith(ErrorEnvelopePrefix.AsSpan(), StringComparison.Ordinal);

    /// <summary>
    /// Whether a tool result is the refusal envelope (<see cref="Refusal"/>, or a write tool's <c>Outcome("invalid", ...)</c>), the
    /// client-correctable outcome the web surface answers 400. The same prefix test as <see cref="IsErrorEnvelope"/>.
    /// </summary>
    public static bool IsRefusalEnvelope(string? result) =>
        result is not null
        && result.AsSpan().TrimStart().StartsWith(InvalidEnvelopePrefix.AsSpan(), StringComparison.Ordinal);

    /// <summary>
    /// The sentence a human should read for a tool result: the envelope's <c>message</c> for an error or refusal envelope, the
    /// result itself otherwise (a bare string is already the sentence). For consumers that render an outcome as text: the web
    /// surface's <c>{"error": ...}</c> body, the triage page's error strip, the CLI's stderr, the <c>not_found</c> outcome a write
    /// tool builds around the resolver's miss. An envelope that will not parse falls back to the raw result, because an error
    /// renderer must never hide the payload.
    /// </summary>
    public static string ErrorMessageOf(string result)
    {
        if (!IsErrorEnvelope(result) && !IsRefusalEnvelope(result))
        {
            return result;
        }

        try
        {
            using var document = JsonDocument.Parse(result);
            if (document.RootElement.TryGetProperty("message", out var message) && message.ValueKind == JsonValueKind.String)
            {
                return message.GetString()!;
            }
        }
        catch (JsonException)
        {
            /* Fall through to the raw result: the prefix matched but the body did not parse, which is not a
               shape this helper produces — show what arrived rather than guess. */
        }

        return result;
    }

    /// <summary>
    /// Builds the JSON envelope for a non-data outcome, a legitimate miss, so an LLM consumer can branch on the kind of nothing it
    /// got back. Data-bearing results keep their own shape and must not use this.
    ///
    /// <para>Two more status words ride this envelope and are not misses, each with its own builder. <c>error</c> is a failure
    /// (the read threw), built only by <see cref="FormatError"/> (#3739). <c>invalid</c> is a refusal, built by
    /// <see cref="Refusal"/> or the write tools' <c>Outcome("invalid", ...)</c>, which write the same bytes. A client reads six
    /// words: four kinds of nothing, one failure, one refusal.</para>
    /// </summary>
    /// <param name="status">
    /// One word from the small miss vocabulary:
    /// <list type="bullet">
    /// <item><c>empty</c> — a true negative: we looked and there is genuinely nothing (all clear).</item>
    /// <item><c>not_collected</c> — the input names something this server does not collect.</item>
    /// <item><c>unavailable</c> — it existed but is not retrievable now (evicted, purged, or not collected yet).</item>
    /// <item><c>precondition</c> — a setup step on the monitored server is unsatisfied, and the message says
    /// which one and how to satisfy it (#2546). Distinct from <c>not_collected</c>, which is permanent, and
    /// from <c>unavailable</c>, which sends the reader to collection health. Re-derived on every read.</item>
    /// </list>
    /// </param>
    /// <param name="message">The human-readable explanation.</param>
    /// <param name="hints">Optional structured payload to help the caller recover (e.g. the counters that ARE collected). Omitted from the JSON when null.</param>
    public static string Status(string status, string message, object? hints = null)
    {
        return hints is null
            ? JsonSerializer.Serialize(new { status, message }, JsonOptions)
            : JsonSerializer.Serialize(new { status, message, hints }, JsonOptions);
    }

    /// <summary>The first words of <see cref="CollectedThroughSentence"/>; a client or a product's own check can tell the answer by them.</summary>
    public const string CollectedThroughOpening = "Nothing was recorded through the last collection at ";

    /// <summary>
    /// #7724: what an offline server's empty window says when part of it was collected: the newest collection, and that nothing after it is
    /// known. The time is ISO-8601 UTC, which the web page shows in the viewer's local time.
    /// </summary>
    public static string CollectedThroughSentence(DateTime newestCollectionUtc) =>
        CollectedThroughOpening
        + DateTime.SpecifyKind(newestCollectionUtc, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)
        + ". Nothing after that is known.";

    /// <summary>
    /// #7724: the answer for an offline server whose window holds collected history up to <paramref name="newestCollectionUtc"/>.
    /// The word stays <c>unavailable</c>, so no client reads it as an all-clear, and <c>collected_through</c> carries the newest
    /// collection. The <c>message</c> opens with <paramref name="offlineLead"/> (the offline sentence) then
    /// <see cref="CollectedThroughSentence"/>. <c>collected_through_note</c> is that second sentence alone, for the web page whose
    /// red strip carries the lead. Shared by Lite and Darling.
    /// </summary>
    public static string CollectedThroughStatus(DateTime newestCollectionUtc, string? offlineLead = null)
    {
        var sentence = CollectedThroughSentence(newestCollectionUtc);
        return JsonSerializer.Serialize(new
        {
            status = "unavailable",
            message = string.IsNullOrWhiteSpace(offlineLead) ? sentence : offlineLead.TrimEnd() + " " + sentence,
            collected_through = FormatEffectiveStart(newestCollectionUtc),
            collected_through_note = sentence,
        }, JsonOptions);
    }

    /// <summary>
    /// #7724: what an empty read answers for a server already judged offline. A window that ends at or before the newest collection
    /// lies inside collected history, so there is no offline answer (<c>null</c>: the read's own answer stands). A window that
    /// starts at or before it gets <see cref="CollectedThroughStatus"/>. A window with no collection in it, or no start, gets
    /// <paramref name="offlineAnswerJson"/>. Shared by Lite and Darling.
    /// </summary>
    public static string? OfflineEmptyAnswer(
        string offlineLead, DateTime? newestCollectionUtc, DateTime windowEndUtc, DateTime? windowStartUtc, string offlineAnswerJson)
    {
        if (newestCollectionUtc is not { } through)
        {
            return offlineAnswerJson;
        }

        if (windowEndUtc <= through)
        {
            return null;
        }

        return windowStartUtc is { } start && through >= start
            ? CollectedThroughStatus(through, offlineLead)
            : offlineAnswerJson;
    }

    /// <summary>True when <paramref name="answerJson"/> is a status envelope whose <c>status</c> is <c>empty</c> or <c>unavailable</c> (#6074).</summary>
    public static bool IsEmptyOrUnavailableStatus(string answerJson)
    {
        try
        {
            return System.Text.Json.Nodes.JsonNode.Parse(answerJson) is System.Text.Json.Nodes.JsonObject node
                && node["status"] is System.Text.Json.Nodes.JsonValue status
                && status.TryGetValue<string>(out var word)
                && (word == "empty" || word == "unavailable");
        }
        catch (System.Text.Json.JsonException)
        {
            return false;
        }
    }

    /// <summary>
    /// <paramref name="statusJson"/> (an envelope another helper built) with <paramref name="suffix"/> appended to its
    /// <c>message</c> (#6074), so one sentence can ride on whichever empty answer a read produced. A null or blank suffix, an
    /// answer with no string <c>message</c> and anything that is not a JSON object come back unchanged.
    /// </summary>
    public static string AppendToMessage(string statusJson, string? suffix)
    {
        if (string.IsNullOrWhiteSpace(suffix))
        {
            return statusJson;
        }

        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(statusJson) is System.Text.Json.Nodes.JsonObject node
                && node["message"] is System.Text.Json.Nodes.JsonValue value
                && value.TryGetValue<string>(out var message))
            {
                node["message"] = message + suffix;
                return node.ToJsonString(JsonOptions);
            }
        }
        catch (System.Text.Json.JsonException)
        {
            /* Not an envelope: nothing to append to. */
        }

        return statusJson;
    }

    /// <summary>
    /// <see cref="Status"/> for a read that takes <c>database_name</c> (#5244): the same <c>status</c>, <c>message</c> and optional
    /// <c>hints</c>, with the database echo beside them. <paramref name="databaseName"/> is the name for one database, "the chosen
    /// databases" for two or more and null for every database. The key is always written, null included, so a client reads it
    /// without first checking whether it got data.
    /// </summary>
    public static string StatusForDatabase(string status, string message, string? databaseName, object? hints = null)
    {
        return hints is null
            ? JsonSerializer.Serialize(new { status, message, database_name = databaseName }, JsonOptions)
            : JsonSerializer.Serialize(new { status, message, database_name = databaseName, hints }, JsonOptions);
    }

    /// <summary>
    /// <paramref name="statusJson"/> (a <c>not_collected</c> or <c>precondition</c> envelope another helper built) with the
    /// <c>database_name</c> echo added (#5244), so every answer shape of a tool that takes <c>database_name</c> says which databases
    /// it was limited to. The echo is the name for one database, "the chosen databases" for two or more and null for every
    /// database, and the key is written even when null. Null in, null out, so it wraps a <c>??</c> ladder's rungs. An envelope
    /// that already carries the key is returned unchanged.
    /// </summary>
    public static string? WithDatabase(string? statusJson, string? databaseName)
    {
        if (statusJson is null)
        {
            return null;
        }

        var node = System.Text.Json.Nodes.JsonNode.Parse(statusJson) as System.Text.Json.Nodes.JsonObject;
        if (node is null || node.ContainsKey("database_name"))
        {
            return statusJson;
        }

        node["database_name"] = databaseName;
        return node.ToJsonString(JsonOptions);
    }

    /// <summary>
    /// #10250: <paramref name="emptyAnswer"/> (the read's own <c>empty</c> envelope) as the <c>unavailable</c> answer for a
    /// collector that has never run for the server: nobody looked, so "nothing found" is not an all-clear. Any other answer comes
    /// back unchanged, and the <c>database_name</c> echo of the empty envelope rides along. The caller asks the never-ran probe
    /// only when <see cref="IsEmptyEnvelope"/> says it matters (twins: <c>McpRuntimePrecondition.NeverRanAsync</c> on Lite,
    /// <c>DarlingRuntimePrecondition.NeverRanAsync</c> on Darling). A read whose empty sentence says more than the generic one
    /// (get_pvs_stats, #7699) passes it as <paramref name="message"/>.
    /// </summary>
    public static string NeverRanUnavailable(string emptyAnswer, string serverName, string collectorName, string? message = null)
    {
        if (System.Text.Json.Nodes.JsonNode.Parse(emptyAnswer) is not System.Text.Json.Nodes.JsonObject node
            || node["status"]?.GetValue<string>() != "empty")
        {
            return emptyAnswer;
        }

        message ??= $"No {collectorName} collector run has EVER been recorded for {serverName}, so nothing has been collected yet and this is NOT an all-clear: "
            + "there is nothing to read. Check that collection is running for this server before concluding it was quiet.";
        return node.ContainsKey("database_name")
            ? StatusForDatabase("unavailable", message, node["database_name"]?.GetValue<string>())
            : Status("unavailable", message);
    }

    /// <summary>Whether <paramref name="answer"/> is an <c>empty</c> status envelope (the only answer <see cref="NeverRanUnavailable"/> changes).</summary>
    public static bool IsEmptyEnvelope(string answer)
    {
        try
        {
            return System.Text.Json.Nodes.JsonNode.Parse(answer) is System.Text.Json.Nodes.JsonObject node && node["status"]?.GetValue<string>() == "empty";
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>
    /// #7706: <paramref name="statusJson"/> (an <c>empty</c> envelope another helper built) with <see cref="PvsSecondaryNote.Key"/>
    /// beside its message, so a database filter that picks only availability group secondary copies, which have no PVS row, still
    /// gets the sentence that explains why. Null in, null out. Unchanged when <paramref name="note"/> is null or the key is present.
    /// </summary>
    public static string? WithSecondaryReplicaNote(string? statusJson, string? note)
    {
        if (statusJson is null || note is null)
        {
            return statusJson;
        }

        var node = System.Text.Json.Nodes.JsonNode.Parse(statusJson) as System.Text.Json.Nodes.JsonObject;
        if (node is null || node.ContainsKey(PvsSecondaryNote.Key))
        {
            return statusJson;
        }

        node[PvsSecondaryNote.Key] = note;
        return node.ToJsonString(JsonOptions);
    }

    /// <summary>
    /// #5633: <paramref name="statusJson"/> (an envelope another helper built) with the databases the read left out beside it:
    /// <see cref="DatabasesLeftOut.NamesKey"/> (capped), <see cref="DatabasesLeftOut.CountKey"/> and
    /// <see cref="DatabasesLeftOut.NoteKey"/>. Null in, null out. Unchanged when nothing was left out or the key is present.
    /// </summary>
    public static string? WithDatabasesLeftOut(string? statusJson, IReadOnlyList<string>? leftOut)
    {
        if (statusJson is null || leftOut is null || leftOut.Count == 0)
        {
            return statusJson;
        }

        var node = System.Text.Json.Nodes.JsonNode.Parse(statusJson) as System.Text.Json.Nodes.JsonObject;
        if (node is null || node.ContainsKey(DatabasesLeftOut.NamesKey))
        {
            return statusJson;
        }

        node[DatabasesLeftOut.NamesKey] =
            JsonSerializer.SerializeToNode(DatabasesLeftOut.Named(leftOut), JsonOptions);
        node[DatabasesLeftOut.CountKey] = DatabasesLeftOut.Count(leftOut);
        node[DatabasesLeftOut.NoteKey] = DatabasesLeftOut.Note(leftOut);
        return node.ToJsonString(JsonOptions);
    }

    /// <summary>
    /// #4966: the claim an empty answer carries instead of its "quiet" or "all-clear" clause when its window notice says the window
    /// is cut (<c>hints.window_truncated</c> true) and names where the store's data starts (<c>hints.effective_start</c> set).
    /// Shared by both apps so a client reads the same words from either.
    /// </summary>
    public const string CutWindowNothingMessage = "Nothing in the part of the window the store covers; the store's data for this read starts at effective_start (see hints), so the stretch before it is not a report that nothing happened.";

    /// <summary>
    /// #4966: the cut-window claim for an empty answer whose notice has NO <c>effective_start</c>: the store holds no data for
    /// the read in the window at all, so there is no start to point at and the sentence points at the note instead.
    /// </summary>
    public const string CutWindowNothingReadMessage = "Nothing was read: the store holds no data for this read in the window (see hints.truncation_note), so this empty answer is not a report that nothing happened.";

    /// <summary>The cut-window claim for a notice: <see cref="CutWindowNothingMessage"/> when it names a start, else <see cref="CutWindowNothingReadMessage"/>.</summary>
    public static string CutWindowClaim(string? effectiveStart) =>
        string.IsNullOrEmpty(effectiveStart) ? CutWindowNothingReadMessage : CutWindowNothingMessage;

    /// <summary>
    /// #4966: builds the message of an empty answer at run time, replacing only the claim clause. The <paramref name="factual"/>
    /// first sentence (counts, thresholds, filter echoes), without its closing period, is kept either way. A covered window reads
    /// <paramref name="factual"/> + <paramref name="coveredClaim"/> (the claim carries its own leading separator). A cut window
    /// (<paramref name="windowTruncated"/>) reads <paramref name="factual"/> + ". " + <see cref="CutWindowClaim"/> for
    /// <paramref name="effectiveStart"/>. <paramref name="tail"/> follows the claim on both branches. A failed probe leaves the
    /// notice uncut, so the covered text is kept.
    /// </summary>
    public static string QuietUnlessCut(
        bool windowTruncated, string? effectiveStart, string factual, string coveredClaim, string tail = "") =>
        windowTruncated
            ? factual + ". " + CutWindowClaim(effectiveStart) + tail
            : factual + coveredClaim + tail;
}
