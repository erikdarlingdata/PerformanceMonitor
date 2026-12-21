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
    /// A reply tree with its float noise rounded away (#8572): every number written with more than <see cref="MaxReplyDecimals"/> decimals is
    /// rounded by the one rate rule (<see cref="TrendPayloads.RoundRate(double, int)"/>: two places, and two significant digits for a small figure),
    /// so 9.531238439784213 reads 9.53 and 0.07894736842105263 reads 0.079. For the replies whose figures come out of a drill-down, a fact's
    /// metadata or a stored document, where no single field is the one to round. A number with six decimals or fewer, an integer, a string and a
    /// null are left as they are. The node is changed in place and returned.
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
    /// Maximum days of history the daily-summary RANGE read allows (a year).
    ///
    /// <para>Separate from <see cref="MaxHoursBack"/> rather than derived from it: that ceiling is seven days,
    /// which is a sensible bound on a per-collection window and useless on a calendar whose whole premise is
    /// months. Bounded all the same, because the aggregate underneath scans the raw per-collection series for
    /// every signal except the query count. Shared so the two SKUs cannot accept different spans and answer
    /// the same question differently.</para>
    /// </summary>
    public const int MaxDailySummaryDaysBack = 366;

    /// <summary>
    /// Maximum rows/items to return.
    /// </summary>
    public const int MaxTop = 1000;

    /// <summary>
    /// Shared JSON serializer options for MCP tool results — compact, not indented (#2350).
    ///
    /// <para>The only consumer of an MCP tool result is a language model, and indentation buys a model
    /// nothing. It was costing roughly 23% of the bytes of a record-heavy result (measured on a 15-field
    /// blocking-event shape: 2,977 → 2,297 at 10 rows, 29,082 → 22,462 at 100). <b>The token saving is smaller
    /// than the byte saving</b> — BPE tokenizers pack runs of spaces efficiently — so this is not the 23%
    /// win it looks like in bytes. It is still free, and it compounds where it matters: tool results are the
    /// bulk of what fills an agent's context on a real incident, and the fleet-wide reads are the widest
    /// results we return.</para>
    ///
    /// <para>Deliberately NOT applied to the config files (servers.json, profiles, schedules, alert state).
    /// Those are read and hand-edited by people, and <c>ServerManager</c>/<c>ProfileManager</c>/
    /// <c>ScheduleManager</c> keep their own indented options for that reason. This object is MCP output only
    /// — every one of its ~78 call sites serializes a tool result or the web endpoint twin of one.</para>
    ///
    /// <para>Nothing parses our output positionally: it is JSON to a JSON reader on both sides, and the tests
    /// that touch this object assert field NAMES (there is no naming policy here, so snake_case comes from
    /// <c>[JsonPropertyName]</c> attributes) rather than layout.</para>
    /// </summary>
    public static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = false };

    /// <summary>
    /// What a <c>get_database_config</c> read says when its database filter matches nothing in a snapshot that does hold databases.
    /// The data stays <c>database_count 0</c>; this only says why, because the snapshot is a connect-time reading and the collector
    /// skips master, model and msdb. Shared by Lite and Darling.
    /// </summary>
    public const string DatabaseConfigFilterMissNote =
        "No database in the snapshot taken at captured_at matches the filter. This tool reads that snapshot, not the live server: " +
        "a database created since then appears after the next connect, and master, model and msdb are not collected.";

    /// <summary>
    /// #6254: adds <c>read_source</c> to the runs of a <c>get_collection_log</c> page that have one, in page order. A run with none (every
    /// run of a server with the Query Store replica setting off, and every run from before the setting existed) gets no key at all, so a
    /// page with no <c>read_source</c> is returned as it is, byte for byte. Shared by Lite and Darling so the two tools carry the same field.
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
    /// (<paramref name="readSources"/> maps collector name to where its newest run read from). A collector with none, which is every
    /// collector of a server with the Query Store replica setting off, gets no key, so a reply with no read source is returned as it is,
    /// byte for byte. Shared by Lite and Darling so the two tools carry the same field.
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
    /// Truncates a string to the specified maximum length, adding a truncation suffix. The cut lands on a whole
    /// text element at or before <paramref name="maxLength"/> (<see cref="TextElementCutLength"/>), so it never
    /// splits an emoji's surrogate pair or a letter from its accent. A split pair would reach the caller as U+FFFD,
    /// because System.Text.Json writes that in place of a lone surrogate.
    /// </summary>
    public static string? Truncate(string? value, int maxLength)
    {
        if (value == null || value.Length <= maxLength) return value;
        return value[..TextElementCutLength(value, maxLength)] + "... (truncated)";
    }

    /// <summary>
    /// <see cref="Truncate"/> for prose (#12396): the cut lands at the last word boundary within <paramref name="maxLength"/>,
    /// so the kept text never ends mid-word. Text with no word end inside the limit (no whitespace, or only leading whitespace)
    /// is cut as <see cref="Truncate"/> cuts it. The kept text is trimmed at the end, so a text whose first
    /// <paramref name="maxLength"/> characters are all whitespace yields only the truncation suffix.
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
    /// <see cref="Truncate"/> for statement text (#5320): the WHOLE text is judged first
    /// (<see cref="SensitiveStatements.Text"/>), then cut. A value can sit early in a batch with the text that
    /// names it past the cut (a URI's <c>user:secret@</c> trigger is its closing at-sign), so a prefix can be
    /// judged clean while it holds part of a secret. A statement judged named is the placeholder, so no cut text
    /// can hold half of one.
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
    /// How many UTF-16 units of <paramref name="text"/> to keep so the cut lands on a text-element boundary (an
    /// extended grapheme cluster: an emoji with its modifiers, a letter with its combining accent, a CR LF pair) at
    /// or before <paramref name="limit"/>. The rule and the walk are the #3625 cut in
    /// <c>WebhookAlertService.SlackCutLength</c>, which this matches on every input. That project does not reference
    /// this one, so it keeps its own copy.
    ///
    /// <para>When no whole element fits (one element wider than the whole limit, such as a long run of combining
    /// marks), the cut falls back to a code-point boundary: one unit before a surrogate pair, else the limit.</para>
    ///
    /// <para>The walk starts at the last position at or before the limit whose two neighbours are both ASCII and are
    /// not CR then LF. No ASCII character extends, joins or prefixes the character next to it, so such a position is a
    /// text-element boundary however the text before it segments. Most values are ASCII at the cut, so most calls
    /// return without segmenting anything, and when the text is ASCII at the cut a 512,000-unit limit costs no more
    /// than a 40-unit one. When it is not (a non-ASCII character or a CR LF pair at the cut), the walk goes back toward
    /// the start of the text and segments forward from there, so the cost then grows with the limit.</para>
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
    /// compare_analysis's baseline window (#5633 item 12). The comparison window is the last <paramref name="hoursBack"/>
    /// hours; the baseline window is the same length and ends <c>baselineHoursBack - hoursBack</c> hours before the
    /// comparison's end, so the two are disjoint only when <c>baselineHoursBack &gt;= 2 x hoursBack</c>. An omitted
    /// <paramref name="baselineHoursBack"/> defaults to <c>hoursBack + 24</c> (28 for the default 4; yesterday same time),
    /// raised to 2 x hoursBack when that is larger (hours_back past 24). Returns null when valid, with the resolved value in
    /// <paramref name="resolved"/>; otherwise the <see cref="Refusal"/> envelope, naming both windows.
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
    /// Validates hours_back parameter. Returns null if valid, the <see cref="Refusal"/> envelope if invalid.
    ///
    /// <para><b>Every validator in this file returns the envelope, not the sentence (#3739).</b> The ~210
    /// call sites on both SKUs read <c>if (error != null) return error;</c>, so the value a validator hands back
    /// IS the tool's whole result — and until #3739 it was a bare sentence, the one outcome on the wire that
    /// was not JSON. Shaping it here, in the handful of producers, is what shapes four hundred tool returns
    /// without touching one of them. A caller that needs the WORDS (a test, a CLI, a web body that renders
    /// text) reads them back through <see cref="ErrorMessageOf"/>; nothing concatenates a validator's return
    /// any more, because it is no longer text.</para>
    /// </summary>
    public static string? ValidateHoursBack(int hoursBack) => ValidateHoursBack(hoursBack, MaxHoursBack);

    /// <summary>
    /// <see cref="ValidateHoursBack(int)"/> against a ceiling the READ declares (#5562): the per-read opt-in by which
    /// a bucketed trend read accepts a window longer than <see cref="MaxHoursBack"/>. Same two refusals, same envelope,
    /// same sentences with the ceiling swapped in, so a caller who has seen the 168-hour refusal recognises this one.
    /// Refuses, never clamps: a window past <paramref name="maxHours"/> is an error, not a quietly shorter question.
    ///
    /// <para><see cref="MaxHoursBack"/> itself never moves. A read opts in by passing its own ceiling here (one line
    /// per read, from the web read-reach table), and every read that does not keeps the 168-hour rule.</para>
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
    /// Validates a <c>days_back</c> parameter against the ceiling its tool declares. Returns null if valid, an
    /// error message if invalid — the day-grained twin of <see cref="ValidateHoursBack"/>, in the same sentence
    /// shape, so a caller who has seen one refusal recognises the other.
    ///
    /// <para><b>Why the ceiling is a parameter (#3653, one vocabulary).</b> Five tools took <c>days_back</c> and
    /// each refused it INLINE with its own copy of this sentence, because no shared validator existed for a
    /// day-grained span and their ceilings differ for real reasons: the daily-summary range reads a year
    /// (<see cref="MaxDailySummaryDaysBack"/>, shared across both SKUs), the stall-probe samples keep 60 days,
    /// the collector-cost series 90, the store-metrics daily series 400 — each the retention of the series it
    /// reads, which is the only honest bound on a history read. One validator with the ceiling handed in keeps
    /// the refusal one sentence on the wire while leaving each tool's bound where its lineage is documented.
    /// Refuses, never clamps: a span the tool cannot honour is an error, not a quietly different question.</para>
    /// </summary>
    public static string? ValidateDaysBack(int daysBack, int maxDaysBack)
    {
        if (daysBack <= 0 || daysBack > maxDaysBack)
            return Refusal("days_back", $"Invalid days_back value '{daysBack}'. Must be a positive integer (1-{maxDaysBack}).");
        return null;
    }

    /// <summary>
    /// Validates a windowed read's two time knobs together and hands back the window's END — the single call
    /// every windowed read makes in place of a bare <see cref="ValidateHoursBack"/>.
    ///
    /// <para>The span is checked BEFORE the anchor so a caller who sent both wrong is told about
    /// <c>hours_back</c> first, exactly as they were before <c>as_of</c> existed. <paramref name="endUtc"/> is
    /// only meaningful when this returns null.</para>
    /// </summary>
    public static string? ValidateWindow(int hoursBack, string? asOf, out DateTime endUtc) =>
        ValidateWindow(hoursBack, asOf, MaxHoursBack, out endUtc);

    /// <summary>
    /// <see cref="ValidateWindow(int, string, out DateTime)"/> with the read's own ceiling (#5562): the opt-in a
    /// bucketed trend read uses to accept a window past <see cref="MaxHoursBack"/>. Lists and rankings stay on the
    /// 168-hour overload, except <c>get_alert_history</c> (a list, ruling R8), which passes its retention. Refuses, never clamps.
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
    /// The window validation for the three UNCAPPED reads (<c>get_collection_log</c>, <c>get_current_waits_trend</c>,
    /// <c>get_blocking_stats</c>): a positive span of any length, then the anchor — <see cref="ValidateWindow"/>
    /// minus its <see cref="MaxHoursBack"/> ceiling.
    ///
    /// <para><b>What this replaces (#3541 A13).</b> Those three tools never went through <see cref="ValidateHoursBack"/>
    /// because its 168-hour ceiling would take reach away from exactly the reads whose premise is looking further
    /// back than the default — and having stepped around the validator they <c>Math.Abs</c>'d the span instead.
    /// A caller who sent <c>hours_back = -24</c> asked a question with no meaning (a window that ends before it
    /// starts), and got the last 24 hours back with nothing to say the sign had been flipped: an answer to a
    /// different question, indistinguishable from a correct one, which is the silently-different-answer class
    /// every validator in this file exists to remove. Zero is refused with it — a zero-length window holds
    /// nothing by construction, and an empty result under a "genuinely quiet" sentence would be a lie.</para>
    ///
    /// <para>The refusal borrows <see cref="ValidateHoursBack"/>'s first sentence so a caller who has seen the
    /// capped reads' message recognises it, and then says the one thing that differs: there is no ceiling.</para>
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
    /// Parses <c>get_daily_summary</c>'s <c>summary_date</c>: <paramref name="date"/> is <c>null</c> when the
    /// caller sent nothing (today, resolved by the reader), the UTC date when they sent a usable one. Returns
    /// null when usable, the refusal when not.
    ///
    /// <para><b>Exact, not general (#3541 A9).</b> This sat in the same file as <see cref="AsOfFormats"/>'s
    /// strict allowlist and used a general <see cref="DateTime.TryParse(string, IFormatProvider, DateTimeStyles, out DateTime)"/>,
    /// which under the invariant culture also accepts <c>01/02/2026</c> as <c>M/d/yyyy</c> — so a caller who
    /// meant 1 February was answered about 2 January, correctly formatted, with nothing to say so. The tool's
    /// description promised <c>yyyy-MM-dd</c>; the parser now agrees with it instead of exceeding it, exactly as
    /// <see cref="ResolveAsOf"/> does for <c>as_of</c>. The refusal names the one accepted form.</para>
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
    /// Query Store's execution outcomes, spelled as <c>sys.query_store_runtime_stats.execution_type_desc</c>
    /// reports them and as both SKUs' collectors store them. <c>get_query_store_top</c>'s <c>execution_type</c>
    /// filter validates against this set through <see cref="ValidateChoice"/> and then filters on the canonical
    /// spelling, so a caller's "aborted" compares equal to the stored "Aborted".
    /// </summary>
    public static readonly IReadOnlyList<string> QueryStoreExecutionTypes = new[] { "Regular", "Aborted", "Exception" };

    /// <summary>
    /// #9341: why a Query Store ranking is empty over a window whose collector runs stored rows. The ranking places a window by each
    /// interval's start time, so an interval collected inside the window that started before it, such as an hourly interval that is
    /// still open, is not in it yet. Shared so both SKUs say it in the same words.
    /// </summary>
    public const string QueryStoreNoIntervalInWindow =
        "The window holds no Query Store interval yet. A window is placed by each interval's start time, so an hourly interval that is still open, or one that started before the window, is not in it. Try a wider window with hours_back.";

    /// <summary>
    /// The <c>empty</c> answer for an <c>execution_type</c> filter that matched nothing while the same read
    /// without it returns rows. Most queries never abort, so this is the common answer to an Aborted or
    /// Exception filter, and it is a measured zero: Query Store is collecting and the window has rows, just none
    /// with that outcome. Without it the read fell through to the "Query Store may not be enabled" guess, which
    /// is the one thing the unfiltered rows prove false. Shared so both SKUs say it in the same words.
    ///
    /// <para><paramref name="scopeText"/> (#5245) is for a read over SEVERAL databases, which has no one name to put in
    /// the sentence: the caller hands the whole phrase (" for the chosen databases") and it replaces the
    /// <c>in database 'X'</c> text. Left null, the text is exactly what it was, so Lite's answers and every one-name
    /// answer are byte-identical.</para>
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
    /// The <c>empty</c> answer for a <c>module_name</c> filter (#4057) that matched nothing while the same read
    /// without the filters returns rows: Query Store is collecting and the window has rows, just none from that
    /// module, so it is a measured zero rather than the "may not be enabled" guess. Names an <c>execution_type</c>
    /// filter too when one rode along, since either can be why nothing matched. Shared so both SKUs say it in the
    /// same words. Both SKUs pass their window floor (<paramref name="windowTruncated"/> and the served window as
    /// <paramref name="hints"/>), because the raw tier can stop short of the window asked for (#2364 on Darling,
    /// #4231 on Lite). <paramref name="scopeText"/> (#5245) is the several-databases phrase, as on
    /// <see cref="QueryStoreExecutionTypeEmpty"/>; null keeps today's text.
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
    /// Validates an optional ENUMERATED filter — a parameter whose usable values are a closed set the
    /// caller cannot see. Returns null when the caller sent nothing or a member of the set, the refusal
    /// naming the whole set when not. The match is case-insensitive, and the caller is expected to use the
    /// canonical spelling from <paramref name="accepted"/> downstream rather than the caller's.
    ///
    /// <para><b>Refuses rather than filters to nothing (#3541 A13).</b> <c>get_analysis_facts</c> applied an
    /// unknown <c>source</c> as an equality filter and returned an empty list, under a description that
    /// documented four of the engine's source names — so a caller who typed the fifth read "no facts of that
    /// kind" for a value that could never have matched. An unknown member of a closed set is a caller error,
    /// and the refusal that lists the set is the only answer that lets the caller fix it.</para>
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
    /// The <c>as_of</c> parameter's description, shared VERBATIM by every windowed read on both SKUs.
    ///
    /// <para>It is a constant rather than 100 hand-typed attribute strings for the reason the rest of the
    /// two-SKU parity rules exist: the same parameter described two different ways on two servers is a
    /// divergence no test would catch and every agent would notice.</para>
    ///
    /// <para><b>The rule, not the reasoning (#3898).</b> This text rides on 91 tools on Darling and 56 on
    /// Lite, so every character here is paid that many times in every client that loads the catalog; at 379
    /// characters it was a tenth of Darling's <c>tools/list</c>. It keeps what a caller must act on: the
    /// anchor is the window's END, a bare date is 00:00 UTC (the start of that day, so a whole-day question
    /// anchors on the next date), omitting it means now, and a past incident is <c>as_of</c> at its end, never
    /// a wider <c>hours_back</c>. The WHY of that last rule (a wider window is a different aggregate, not the
    /// same one with more rows) and the other accepted spellings live once, in both SKUs' server instructions
    /// under "Asking about a PAST window", and <c>AsOfWindowAnchorTests</c> holds both halves.</para>
    /// </summary>
    public const string AsOfDescription =
        "Optional ISO-8601 UTC END of the window (2026-08-18T14:30:00Z; 2026-08-18 = 00:00 UTC); " +
        "default now. For a past incident set as_of to its end; do not widen hours_back.";

    /// <summary>
    /// <see cref="AsOfDescription"/> for the reads whose span is measured in DAYS rather than hours.
    ///
    /// <para>A separate constant rather than a reuse, because the shared one names <c>hours_back</c> in its
    /// own text. A parameter description that names a parameter the tool does not have is worse than a
    /// slightly generic one: the caller reads it, sends <c>hours_back</c>, and the key is ignored rather than
    /// rejected. Same contract, same anchor, same resolver — only the unit of the span differs.</para>
    ///
    /// <para>Cut to the rule by #3898 for the reason its sibling was. Unlike that one, the anchor day is
    /// INCLUDED (the reader keeps only the UTC date and ends the range on it), which is why the text says
    /// LAST day and needs no 00:00 caveat.</para>
    /// </summary>
    public const string AsOfDaysDescription =
        "Optional ISO-8601 UTC LAST day of the range (2026-08-18; only the UTC date counts); default today. " +
        "For a past month set as_of to its last day; do not widen days_back.";

    /// <summary>
    /// The one clause every tool that publishes the WINDOW FLOOR carries in its description, on both SKUs
    /// (#3653 item 17, the second fact #3703 found under the page dialect's spelling).
    ///
    /// <para><c>truncated</c> meant two things on the wire. On every paged tool it is the page cut — the caller's
    /// <c>limit</c> bit, observed off a <c>cap + 1</c> fetch, beside a <c>*_returned</c> count, and the remedy is
    /// a bigger <c>limit</c>. On the #2364 / #2353 trend family (<c>get_query_trend</c>, the duration-trend
    /// trio) and on <c>get_query_store_top</c> it was the store's REACH — the served series begins later than
    /// the requested start because the tier that answered no longer holds the window's head — beside
    /// <c>effective_start</c> / <c>effective_hours_back</c>, and no <c>limit</c> changes it. A client that had
    /// learned the first meaning read the second as "raise the cap", which is exactly the wrong move. The
    /// window-floor fact is now spelled <c>window_truncated</c> (the <c>&lt;bound&gt;_truncated</c> dialect
    /// #3703 classified for a second bound in one payload), the page cut keeps <c>truncated</c>, and
    /// <c>McpPayloadContractCensusTests</c> holds the two apart on both SKUs.</para>
    ///
    /// <para>A constant for the reason <see cref="AsOfDescription"/> is one: the clause is the same true
    /// sentence on every tool that publishes the key, and a rename is a WIRE CHANGE the description has to
    /// own — a client still reading <c>truncated</c> off these tools reads a key that is no longer there and
    /// gets <c>undefined</c>, not <c>false</c>. Leading space: it is appended to each tool's own sentence.</para>
    ///
    /// <para>#3898 cut it to the fact and the remedy it rules out. The WIRE CHANGE sentence stays served until
    /// the rename has shipped for one release (#3898's ruling on wire-change notices); it has not shipped in one
    /// yet. On a tool whose description is split it sits in the guide tail get_tool_guide serves; on an unsplit
    /// one it is still in the tools/list text.</para>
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
    /// The clock sentence of a SQL Server read whose every stamp is the store's naive UTC: <c>collection_time</c>
    /// and the bucket starts cut from it, the Extended Events <c>event_time</c> and <c>deadlock_time</c>, Query
    /// Store's <c>interval_start_time_utc</c>, and a latest snapshot's <c>captured_at</c>. Leading space: it is
    /// appended to the tool's own prose, ahead of the shared sentences that close a description, so on a split
    /// description it sits in the guide tail. The one read stamped on the monitored server's clock, Lite's
    /// <c>get_cpu_utilization</c>, carries its own sentence instead.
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
    /// #4966: <c>effective_start</c> as every window-floor payload prints it, always as UTC with the trailing Z, on
    /// both SKUs. The served start is either the start that was asked for (already UTC, so a plain "o" printed the Z)
    /// or the floor read off the store (a naive instant, so a plain "o" printed none), and the zone marker used to
    /// come and go with <c>window_truncated</c>, on the one value a reader most needs to read right. Only the kind is
    /// set: the instant is the value's own and is never shifted (no <c>ToUniversalTime</c>, which would take a naive
    /// floor for local time). A payload that keeps the store's naive form on every path, so that
    /// <c>effective_start</c> prints like its first point's <c>time</c> beside it (the Performance-Trends
    /// disclosure), does not call this.
    /// </summary>
    public static string FormatEffectiveStart(DateTime effectiveStart) =>
        DateTime.SpecifyKind(effectiveStart, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /// <summary>
    /// #11216: a stored collection instant (captured_at, last_collection, generated_at, window_start and the like) as UTC
    /// with the trailing Z. A <c>DateTime</c> read back from the store has <c>Kind=Unspecified</c>, and a plain "o" writes
    /// no zone for it, so the reply carried an instant that looked like local time beside <c>sqlserver_start_time</c>,
    /// which ends in Z. Only the kind is set (Unspecified becomes Utc, Utc stays): the instant is never shifted. A caller
    /// passes only a value whose frame is UTC. A value on a monitored server's own clock does not go through here.
    /// </summary>
    public static string FormatUtcInstant(DateTime utcInstant) =>
        DateTime.SpecifyKind(utcInstant, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /// <summary><see cref="FormatUtcInstant(DateTime)"/> for an instant that may be absent: null stays null.</summary>
    public static string? FormatUtcInstant(DateTime? utcInstant) =>
        utcInstant is DateTime instant ? FormatUtcInstant(instant) : null;

    /// <summary>
    /// #5015: <see cref="FormatEffectiveStart(DateTime)"/> for an instant that may be absent (the oldest or newest of a page
    /// of events whose time column is nullable, which is null for a page that holds none). Every
    /// <c>oldest_returned_*</c> and <c>newest_returned_*</c> bound goes through the one formatter, so each prints UTC with
    /// the Z whatever the column's own kind.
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
    /// #6127, one sentence for both products: the window stored query_stats snapshots, but none carries a measured delta, so
    /// no CPU figure can be attributed. A CPU figure is the change in a plan's counters between two snapshots of it; a plan
    /// sighted once (first sighting, a restart, a gap) or sighted again with unmoved counters stores zero deltas, which the
    /// ranking leaves out. Says which window would answer, when the store holds one.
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
    /// How far past <c>now</c> an <c>as_of</c> anchor may sit and still be accepted.
    ///
    /// <para>Not a grace period for asking about the future — it is the client-clock allowance. An agent that
    /// computes "now" from its own clock and sends it as <c>as_of</c> must not be refused because that clock
    /// runs a minute or two fast, and a stored read is answering out of a store whose newest row is minutes
    /// old anyway. Anything beyond this is a real request for data that cannot exist yet.</para>
    /// </summary>
    public static readonly TimeSpan AsOfFutureTolerance = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The ONLY spellings <c>as_of</c> accepts — an explicit allowlist rather than a general date parse.
    ///
    /// <para><see cref="DateTime.TryParse(string, IFormatProvider, DateTimeStyles, out DateTime)"/> would be
    /// the obvious choice and is the wrong one: under the invariant culture it also accepts <c>08/18/2026</c>
    /// as <c>M/d/yyyy</c>, so <c>01/02/2026</c> silently resolves to 2 January for a caller who meant 1
    /// February. That is the failure this parameter exists to remove — an answer to a subtly different
    /// question, with nothing to say so — one step removed from the silent fall back to "now" that IS refused.
    /// An allowlist makes the parser agree with the documented contract instead of exceeding it.</para>
    ///
    /// <para><c>K</c> matches an empty offset, a <c>Z</c>, and a <c>±HH:mm</c>, which is what lets one format
    /// cover all three documented shapes. A space in place of the <c>T</c> is deliberately NOT accepted: the
    /// refusal names the forms that work, which is more useful than guessing at a fifth one.</para>
    /// </summary>
    private static readonly string[] AsOfFormats =
    {
        "yyyy-MM-dd",
        "yyyy-MM-ddTHH:mmK",
        "yyyy-MM-ddTHH:mm:ssK",
        "yyyy-MM-ddTHH:mm:ss.FFFFFFFK",
    };

    /// <summary>
    /// Resolves the END of a windowed read from the optional <c>as_of</c> anchor: <paramref name="endUtc"/>
    /// receives <see cref="DateTime.UtcNow"/> when the caller sent nothing (the pre-#2495 behaviour, exactly),
    /// or the parsed instant when they did. Returns null when the anchor is usable, an error message when it
    /// is not.
    ///
    /// <para>REFUSES rather than substitutes, following <see cref="ValidateTop"/>: a caller who sent an anchor
    /// we could not use asked a specific question, and quietly answering a different one — silently falling
    /// back to now — is the failure mode this whole parameter exists to remove. A read that says "the last 4
    /// hours" when it was asked for "the 4 hours ending Tuesday 03:00" is indistinguishable from a correct
    /// answer.</para>
    ///
    /// <para>There is deliberately NO lower bound. An <c>as_of</c> older than anything the store holds is a
    /// legitimate question with an honest answer — the read's own <c>empty</c> / <c>unavailable</c> status —
    /// and the caller knows the anchor they sent, so that status is unambiguous. A hardcoded floor would have
    /// to guess at retention, which is per-deployment, per-server and per-collector, and would refuse real
    /// reads on a long-retention store. The SPAN is still bounded by <see cref="ValidateHoursBack"/>; only the
    /// anchor is free.</para>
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
    /// "in the last 24 hours" for a read that ended now, and "in the 24 hours ending at 2026-11-10 12:00 UTC" for a
    /// read anchored at <c>as_of</c>. An empty-window sentence that says "the last 24 hours" about a window that
    /// ended at an earlier instant describes a window nobody asked for. <paramref name="span"/> is the counted span
    /// ("24 hours", "7 days").
    /// </summary>
    public static string InTheLast(string span)
    {
        return s_asOfAnchor.Value is { } anchor
            ? string.Create(CultureInfo.InvariantCulture, $"in the {span} ending at {anchor:yyyy-MM-dd HH:mm} UTC")
            : $"in the last {span}";
    }

    /// <summary>
    /// The clock a whole-day read rates its last day against (#7504). Such a read keeps only the anchor's UTC date,
    /// so its counts cover that whole date whatever time the anchor names. Rating them over the hours from midnight
    /// to the anchor gave no rate at all for a bare date and too high a rate for a mid-day stamp. So the clock is the
    /// end of the anchor's date, or now while that date is still running. A read with no anchor is already at now.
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
    /// #7903: the name filter <c>get_perfmon_stats</c> applies to <c>counter_name</c> and <c>instance_name</c> on both
    /// products. The rows whose name equals <paramref name="wanted"/>, ignoring case; when no row's name does, the rows
    /// whose name contains it, ignoring case. So 'Transactions/sec' returns that one counter and not Write
    /// Transactions/sec beside it, while a partial name still finds its counters. A null or empty
    /// <paramref name="wanted"/> keeps every row; a row with a null name never matches a filter.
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
    /// Validates top/limit parameter. Returns null if valid, the <see cref="Refusal"/> envelope if invalid
    /// (<c>hints.parameter</c> is <paramref name="paramName"/>, so a tool that calls this for <c>top</c> refuses
    /// <c>top</c> by name).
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
    /// Turns a read fetched at <c>limit + 1</c> into the page the caller asked for and the truncation the extra
    /// row PROVES — the one place the page-contract rule "bound the page, not the request" (#3541 A3, #3594)
    /// is spelled in code rather than re-derived at every tool.
    ///
    /// <para>The mechanism: a tool that wants to say whether its window held more than <c>limit</c> rows cannot
    /// learn that from a page of <c>limit</c> rows. <c>rows.Count &gt;= limit</c> — the shape #3594 named and
    /// #3653 kept finding (<c>get_pg_server_config</c> and its three siblings, then <c>get_pg_deadlocks</c>,
    /// <c>get_pg_plan_capture_readiness</c>, <c>get_pg_index_bloat</c>) — says <b>more</b> for a window of
    /// exactly <c>limit</c> rows, and on a tool that withholds its summaries when truncated, withholds figures
    /// that were complete. Asking the reader for one row past the cap and testing <c>Count &gt; limit</c> is an
    /// OBSERVATION: the extra row either came back or it did not.</para>
    ///
    /// <para>The returned <c>Page</c> is <paramref name="fetched"/> itself when nothing was cut and the first
    /// <paramref name="limit"/> rows otherwise, so every count a caller takes off it — <c>*_returned</c>, the
    /// coverage verdict's <c>returnedRows</c>, a per-row summary — is a count of the page and never of the
    /// over-fetch. Any total meant to be the WINDOW's does not come from here: it is a <c>COUNT(*) OVER ()</c>
    /// on the reader's own statement, above the <c>LIMIT</c> (#3613's idiom).</para>
    ///
    /// <para>Deliberately tolerant of a fetch larger than <c>limit + 1</c> (a fingerprint scan ceiling, say):
    /// <c>Count &gt; limit</c> is the correct observation for any over-fetch, and the page is still the first
    /// <c>limit</c> rows in the reader's order. Not tolerant of an unvalidated cap — callers run
    /// <see cref="ValidateTop"/> first, as every paged tool already does, so <paramref name="limit"/> is
    /// positive here by construction. <c>McpPageContractTests</c> accepts either this helper or the proven
    /// inline spelling (<c>var truncated = rows.Count &gt; limit;</c> beside a <c>limit + 1</c> fetch); both
    /// are the observation, and the census's only enemy is the inference.</para>
    /// </summary>
    /// <param name="fetched">The rows a reader returned for a request of <c>limit + 1</c>.</param>
    /// <param name="limit">The caller's cap, already validated.</param>
    public static (IReadOnlyList<T> Page, bool Truncated) BoundPage<T>(IReadOnlyList<T> fetched, int limit)
    {
        var truncated = fetched.Count > limit;
        IReadOnlyList<T> page = truncated ? fetched.Take(limit).ToList() : fetched;
        return (page, truncated);
    }

    /// <summary>
    /// Validates an optional millisecond FLOOR — a <c>min_*_ms</c> filter. Returns null when the caller sent
    /// nothing or sent a usable value, an error message when the value cannot mean what it says.
    ///
    /// <para>REFUSES a negative rather than treating it as "no floor", following <see cref="ValidateTop"/>.
    /// A duration is non-negative, so a negative floor matches every row — and on a read where supplying the
    /// floor also changes the ORDERING, quietly accepting one hands back a differently-sorted full page with
    /// nothing to say the filter did not apply. That is the silently-dropped-parameter failure these filters
    /// exist to remove, so it is an error instead.</para>
    ///
    /// <para>ZERO is accepted and is NOT the same as omitting the parameter: it is the floor that admits every
    /// row, which on an ordering-switching read is how a caller asks to rank the whole window by duration
    /// rather than by time. Callers must therefore test for <c>null</c>, never for falsiness.</para>
    ///
    /// <para>NON-FINITE is refused, and checked FIRST because a negative test cannot see it: every comparison
    /// against <c>NaN</c> is false, and <c>+Infinity &lt; 0</c> is false too. All three are reachable from the
    /// web surface — <c>double.TryParse</c> under <c>NumberStyles.Float</c> accepts the literal
    /// <c>NaN</c> and <c>Infinity</c> regardless of the style flags, and it also accepts a merely OVERSIZED
    /// number like <c>1e400</c>, which silently overflows to <c>+Infinity</c> (measured, all four). None can
    /// ever match a run, so accepting one returns an empty, duration-RANKED page with nothing to say the
    /// floor was unusable: the silently-dropped-parameter failure this validator exists to remove, wearing a
    /// number instead of a typo.</para>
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
    /// A millisecond figure rendered for a MESSAGE, invariant-culture.
    ///
    /// <para>The JSON payload spells these numbers invariantly, so a refusal or a no-matches message that
    /// rendered <c>2.5</c> as <c>2,5</c> under a comma-decimal host locale would give the caller two
    /// spellings of the value they sent, in the two places they compare.</para>
    /// </summary>
    private static string Ms(double? value) =>
        value?.ToString(CultureInfo.InvariantCulture) ?? "";

    /// <summary>
    /// The two values <c>get_collection_log</c>'s <c>order</c> field takes on BOTH SKUs.
    ///
    /// <para>Constants rather than inline literals for the reason <see cref="AsOfDescription"/> is one: this
    /// is a value an MCP client keys on, so the two products must spell it identically, and a token published
    /// to clients is a consumer API rather than a label.</para>
    /// </summary>
    public const string CollectionLogOrderNewestFirst = "collection_time_desc";

    /// <inheritdoc cref="CollectionLogOrderNewestFirst"/>
    public const string CollectionLogOrderSlowestFirst = "duration_ms_desc";

    /// <summary>
    /// Names <c>get_collection_log</c>'s active filters back to the caller, for the status message a filtered
    /// read with no matches returns.
    ///
    /// <para>Shared so both SKUs say the same words about the same state, which is the rule the tool's two
    /// empty branches already follow — a user moving between the products must not be told a different story
    /// about the same read. The phrase is written to slot after "…matched ", so it names the constraint rather
    /// than forming a sentence of its own.</para>
    ///
    /// <para>#3869 added the third filter and with it rewrote the shape: the pairwise cascade this method
    /// used to be needed one arm per SUBSET, so two filters cost three arms and three cost seven — growth
    /// that guarantees the next filter arrives with an arm missing, and a missing arm here silently drops a
    /// filter from the one sentence whose whole job is to name what was applied. A list joined with "with"
    /// emits exactly the same text for all three of the old reachable cases (the parity pin and the
    /// no-matches tests compare that text verbatim) and cannot omit a filter it was given.</para>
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
    /// The ONE wire shape a tool FAILURE takes, on both SKUs: the same JSON envelope <see cref="Status"/> builds
    /// for a miss, with <c>status</c> = <c>error</c>, the sentence <c>Error during {operation}: {ex.Message}</c> as
    /// <c>message</c>, and the operation named again under <c>hints.operation</c> so a client can branch on
    /// WHICH read failed without parsing the sentence. Every <c>catch</c> in every tool body returns through
    /// here (#3653 Q11); the census that holds that line is
    /// <c>McpPayloadContractCensusTests.EveryToolCatch_ReturnsThroughASharedErrorShape_AndTheAdHocRosterIsExact</c>.
    ///
    /// <para><b>The two-shape history.</b> Until #3653 this returned the bare sentence, and it was the error
    /// shape of every Lite tool and every SQL Server-family Darling tool — 214 call sites. The PostgreSQL tool
    /// files, written later, answered their catches with <c>Status("error", "Reading X failed: …")</c> instead:
    /// 30 catches in 21 files (twenty PostgreSQL tool files plus the collector-cost tool). #3699's census
    /// inventoried the split at file grain
    /// and #3703's vocabulary lane routed the one ad-hoc sentence (<c>list_servers</c>) through here, which left
    /// exactly TWO shared shapes on the wire — a sentence and an envelope — and a client keyed on <c>status</c>
    /// read two hundred tools' failures as successful prose. The maintainer's ruling (#3653 Q11) collapsed
    /// them onto this helper: one helper owns the shape AND the grammar, so the PostgreSQL catches now call
    /// this too and their "Reading X failed" dialect is retired. This is a WIRE CHANGE for every tool that
    /// used the sentence, including the frozen Dashboard twin, which links this assembly.</para>
    ///
    /// <para><b>What a client branches on.</b> <c>status</c>. <c>error</c> is a failure to answer — the read
    /// threw — and is the only status a caller should retry or report; the four miss words
    /// (<c>empty</c> / <c>not_collected</c> / <c>unavailable</c> / <c>precondition</c>) are answers ABOUT the
    /// data and are never produced here. The message text is unchanged from the sentence era so log greps
    /// and any pinned message string survive; <c>hints.operation</c> is the <paramref name="operation"/>
    /// verbatim — every call site passes its tool name. Data results keep their own shape and never carry a
    /// top-level <c>message</c>, which is what lets a consumer tell the envelope from data without a schema
    /// (the web dashboard's <c>classifyResponse</c> relies on exactly that).</para>
    ///
    /// <para><b>What it does NOT cover.</b> A REFUSAL — a request the tool cannot serve as given: a bad
    /// <c>hours_back</c>, an unresolvable <c>server_name</c>, a required parameter that was not sent — is not
    /// a failure and does not come through here. It has its own twin, <see cref="Refusal"/>, and its own
    /// status word, <c>invalid</c> (#3739): the read threw nothing, the caller has something to fix, and a
    /// web surface answers it 400 where a failure answers 500. Until #3739 those refusals were the validators'
    /// bare sentences on both SKUs (roughly four hundred return sites) and nine PostgreSQL refusals wore this
    /// helper's <c>error</c> word by hand, so the web surface read a client-correctable <c>limit</c> as a
    /// server fault. The census that keeps the two words apart is
    /// <c>McpPayloadContractCensusTests.EveryRefusal_ReturnsThroughTheSharedShape_AndTheBareSentenceRosterIsExact</c>;
    /// the only producer of <c>Status("error", …)</c> anywhere is this method.</para>
    /// </summary>
    /// <param name="operation">The tool name (every call site passes it); echoed in the sentence and as <c>hints.operation</c>.</param>
    /// <param name="ex">The caught exception; only its <see cref="Exception.Message"/> reaches the wire.</param>
    public static string FormatError(string operation, Exception ex)
    {
        return Status("error", ErrorSentence(operation, ex), new { operation });
    }

    /// <summary>
    /// The failure grammar itself — <c>Error during {operation}: {ex.Message}</c> — for the surfaces that
    /// render an error as TEXT rather than put it on the MCP wire (the triage page's per-section
    /// <c>error</c> field, the web surface's <c>{"error": …}</c> body). <see cref="FormatError"/> wraps this
    /// sentence in the envelope; nothing else spells the sentence, so the words a web card shows and the
    /// words an MCP client reads cannot drift.
    /// </summary>
    public static string ErrorSentence(string operation, Exception ex) =>
        IsClientTimeout(ex)
            ? $"Error during {operation}: {CommandTimeoutToken}: {ex.Message}"
            : $"Error during {operation}: {ex.Message}";

    /// <summary>
    /// The stable token <see cref="ErrorSentence"/> puts right after the operation when the read was stopped by the CLIENT's own command
    /// timeout (#8570). A read's driver timeout (30 s) fires before the role's <c>statement_timeout</c> (60 s), so the store never reports
    /// SQLSTATE 57014 for it: the driver throws a <see cref="TimeoutException"/> (bare, or wrapped by the driver's own exception) whose
    /// message is driver prose, and the sentence a tool builds from it matched nothing a web surface could classify. The token is a word the
    /// service's sentence matcher anchors on, the same way it anchors on a SQLSTATE, so a tool-caught client timeout answers as a timeout.
    /// </summary>
    public const string CommandTimeoutToken = "command timeout";

    /// <summary>True for a <see cref="TimeoutException"/>, bare or wrapped by the database driver's own exception (a
    /// <see cref="System.Data.Common.DbException"/>, which is what Npgsql's exception derives from). The same two shapes the service's
    /// live-exception classifier treats as a statement timeout. A <see cref="TimeoutException"/> inside any OTHER wrapper is not one: an
    /// HttpClient request that timed out is a <see cref="TaskCanceledException"/> over a <see cref="TimeoutException"/>, and it is no store timeout.</summary>
    internal static bool IsClientTimeout(Exception ex) =>
        ex is TimeoutException || (ex is System.Data.Common.DbException && ex.InnerException is TimeoutException);

    /// <summary>
    /// The ONE wire shape a tool REFUSAL takes, on both SKUs — <see cref="FormatError"/>'s twin for the fourth
    /// kind of outcome. A tool answers with data, with a miss (the four words <see cref="Status"/> documents), with
    /// a failure (<c>error</c>: it threw), or with a refusal: the request AS GIVEN cannot be served — a parameter
    /// the tool cannot honor, a required parameter that was not sent, a server name that resolves to nothing, a
    /// write body that will not parse. The refusal is the same envelope with <c>status</c> = <c>invalid</c>, the
    /// validator's sentence as <c>message</c> (unchanged from the bare-string era, so every pinned fragment and
    /// every log grep survives), and the parameter named under <c>hints.parameter</c> so a client can branch
    /// on WHAT to fix without parsing prose.
    ///
    /// <para><b>The word is <c>invalid</c>, widened, by ruling (#3739).</b> It was already the write tools'
    /// word for a body that would not parse (<c>Outcome("invalid", …)</c> across the mute-rule, alert-settings,
    /// custom-alert and custom-view verbs; the web write surface already mapped it to HTTP 400), and "a body
    /// that will not parse" is one instance of "the request as given cannot be served". So the read surface
    /// says the same word for the same kind of thing rather than coining a fifth one — <c>refused</c> /
    /// <c>rejected</c> were considered and not added — and ONE rule maps it on both web surfaces: <c>invalid</c>
    /// is 400, the envelope passed through as the body. <c>error</c> was the wrong word (the web reads it as a
    /// 500, and nine PostgreSQL refusals that borrowed it answered 500 for a bad <c>limit</c>), and no word at
    /// all was the state of the other four hundred: a bare sentence where every other outcome is JSON, which a
    /// client keyed on <c>status</c> — what the instructions teach it to key on — could not classify.</para>
    ///
    /// <para><b>Why the hint is the PARAMETER and not the operation.</b> The producers of a refusal are the
    /// shared validators and the server resolvers, which are called from four hundred tools and know nothing
    /// about which one; what they DO know, every one of them, is the parameter they refused — and that is
    /// also the thing the caller has to change. <see cref="FormatError"/> names the operation because a
    /// failure's useful question is "which read broke"; a refusal's is "which knob".</para>
    ///
    /// <para><b>Where it is built.</b> In the producers, not at the call sites: the validators in this file
    /// (<see cref="ValidateHoursBack"/>, <see cref="ValidateTop"/>, <see cref="ValidateDaysBack"/>,
    /// <see cref="ResolveAsOf"/>, <see cref="ParseSummaryDate"/>, <see cref="ValidateChoice"/>,
    /// <see cref="ValidateMinMs"/> and the two window validators over them), both SKUs' <c>ServerResolver</c>
    /// miss, the web dispatch's missing-parameter refusal, and the handful of tools that refuse a parameter of
    /// their own inline. The <c>if (error != null) return error;</c> idiom at every call site passes the
    /// envelope through untouched, which is why four hundred sites did not need to change.</para>
    /// </summary>
    /// <param name="parameter">The parameter that was refused, by its wire name (<c>hours_back</c>, <c>server_name</c>, …); echoed as <c>hints.parameter</c>.</param>
    /// <param name="sentence">The refusal itself: what was refused and what is accepted. Reaches the wire as <c>message</c>, verbatim.</param>
    public static string Refusal(string parameter, string sentence)
    {
        return Status("invalid", sentence, new { parameter });
    }

    /// <summary>
    /// The sentence a server-name miss opens with, shared by Darling's and Lite's resolvers (#7077). It always begins
    /// "Could not resolve server." because callers match on those words. Then it says what the caller did wrong: the name
    /// it sent matched no monitored server, or it sent none and several servers are monitored. The caller appends
    /// " Available servers:\n" and the list.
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
    /// The bytes every error envelope begins with. <see cref="Status"/> serializes its anonymous object with
    /// <see cref="JsonOptions"/> (compact) and <c>status</c> first, so <c>{"status":"error",</c> is exact against
    /// the one producer — the closing quote and comma are part of it so a data payload whose first key merely
    /// starts with <c>status</c>, or a status of <c>error_count</c>, cannot match. Pinned against
    /// <see cref="FormatError"/>'s and <see cref="Status"/>'s real output rather than trusted.
    /// </summary>
    public const string ErrorEnvelopePrefix = "{\"status\":\"error\",";

    /// <summary>
    /// The bytes every refusal envelope begins with — <see cref="ErrorEnvelopePrefix"/>'s twin for
    /// <see cref="Refusal"/>, exact against <see cref="Status"/> for the same reasons. It also matches the write
    /// tools' <c>Outcome("invalid", …)</c>, which serialize the same anonymous shape through the same options:
    /// that is the point, not an accident — one word, one recognizer, one HTTP code on both surfaces.
    /// </summary>
    public const string InvalidEnvelopePrefix = "{\"status\":\"invalid\",";

    /// <summary>
    /// Whether a tool result is the error envelope (a caught exception). A prefix test rather than a parse:
    /// the callers are the HTTP status mapping on the web surface and the test guards that used to read
    /// <c>StartsWith("Error during")</c>, both on the hot path of every response, and a parse of a
    /// record-heavy data page to learn it is not an error would cost more than the data did. Leading whitespace
    /// is tolerated the way the web surface's <c>{</c>-sniff tolerates it. Since #3739 a refusal is NOT this
    /// envelope — it is <see cref="IsRefusalEnvelope"/>'s — so the two consumers that split 500 from 400 can
    /// tell them apart with two prefix tests.
    /// </summary>
    public static bool IsErrorEnvelope(string? result) =>
        result is not null
        && result.AsSpan().TrimStart().StartsWith(ErrorEnvelopePrefix.AsSpan(), StringComparison.Ordinal);

    /// <summary>
    /// Whether a tool result is the refusal envelope (<see cref="Refusal"/>, or a write tool's
    /// <c>Outcome("invalid", …)</c>) — the client-correctable outcome the web surface answers 400 with the
    /// envelope as the body. The same prefix test as <see cref="IsErrorEnvelope"/>, for the same reasons.
    /// </summary>
    public static bool IsRefusalEnvelope(string? result) =>
        result is not null
        && result.AsSpan().TrimStart().StartsWith(InvalidEnvelopePrefix.AsSpan(), StringComparison.Ordinal);

    /// <summary>
    /// The sentence a human should read for a tool result: the envelope's <c>message</c> when the result is
    /// the error envelope OR the refusal envelope, the result itself otherwise (a bare string is already the
    /// sentence). For the consumers that render an outcome as TEXT — the web surface's <c>{"error": …}</c>
    /// body, the triage page's per-section error strip and its resolution note, the CLI's stderr, the
    /// <c>not_found</c> outcome a write tool builds around the resolver's miss — so a failure or a refusal is
    /// shown as the words that explain it rather than as the JSON that carried them. An envelope that will
    /// not parse falls back to the raw result rather than to nothing: hiding the payload is the one thing an
    /// error renderer must never do.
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
    /// Builds a consistent JSON envelope for a NON-DATA outcome — a legitimate miss — so an LLM
    /// consumer can branch on the kind of nothing it got back. Data-bearing results keep their own
    /// shape and must NOT use this.
    ///
    /// <para>Two more status words ride this envelope and are NOT misses, and each has its own builder so one
    /// helper owns its grammar: <c>error</c> is a FAILURE (the read threw) and is built ONLY by
    /// <see cref="FormatError"/> — a tool's <c>catch</c> returns that, never this method directly, and since
    /// #3739 nothing else builds <c>Status("error", …)</c> either (a refusal that borrowed the word answered
    /// HTTP 500 for a bad <c>limit</c>); <c>invalid</c> is a REFUSAL (the request as given cannot be served — a
    /// parameter the tool cannot honor, a required one not sent, an unresolvable server name, a write body that
    /// will not parse) and is built by <see cref="Refusal"/>, or by the write tools' own <c>Outcome("invalid",
    /// …)</c>, which is the same word and the same bytes. A client reads six words on the wire: four kinds of
    /// nothing, one failure, one refusal.</para>
    /// </summary>
    /// <param name="status">
    /// One word from the small miss vocabulary:
    /// <list type="bullet">
    /// <item><c>empty</c> — a true negative: we looked and there is genuinely nothing (all clear).</item>
    /// <item><c>not_collected</c> — the input names something this server does not collect.</item>
    /// <item><c>unavailable</c> — it existed but is not retrievable now (evicted, purged, or not collected yet).</item>
    /// <item><c>precondition</c> — a setup step on the monitored server is unsatisfied, and the message says
    /// which one and how to satisfy it (#2546). Distinct from <c>not_collected</c>, which is permanent, and
    /// from <c>unavailable</c>, which sends the reader to collection health where they will find a collector
    /// that is running and doing its best. Re-derived on every read, so a precondition satisfied a minute ago
    /// stops being reported on the next call.</item>
    /// </list>
    /// </param>
    /// <param name="message">The human-readable explanation (kept intact from the prior bare-string text).</param>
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
    /// #7724: the answer for an offline server whose window holds collected history up to <paramref name="newestCollectionUtc"/>. The word stays
    /// <c>unavailable</c>, so no client reads it as an all-clear, and <c>collected_through</c> carries the newest collection. The <c>message</c>
    /// opens with <paramref name="offlineLead"/> (the sentence that says the server is offline and why, so an MCP caller still learns it) and
    /// then <see cref="CollectedThroughSentence"/>. <c>collected_through_note</c> is that second sentence alone: the web page prints it, because
    /// its red strip already carries the lead. Shared by Lite and Darling.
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
    /// #7724: what an empty read answers for a server already judged offline, from the newest collection and the window. A window that ends at or before
    /// the newest collection lies inside collected history, so there is no offline answer (<c>null</c>: the read's own answer stands). A window that
    /// starts at or before the newest collection holds collected history, so the answer says what was collected through
    /// (<see cref="CollectedThroughStatus"/>). A window with no collection in it, or a caller that passes no start, gets <paramref name="offlineAnswerJson"/>,
    /// the offline sentence as it was before. Shared by Lite and Darling so the boundary is one rule.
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
    /// <c>message</c> (#6074), so one extra sentence can ride on whichever empty answer a read produced without each
    /// builder growing a parameter. A null or blank suffix, an answer with no string <c>message</c> and anything that is not a JSON object
    /// come back unchanged.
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
    /// <see cref="Status"/> for a read that takes <c>database_name</c> (#5244 review L2): the same <c>status</c>,
    /// <c>message</c> and optional <c>hints</c>, with the database echo beside them, so an empty answer says which
    /// databases it was limited to the way the answer with rows does. <paramref name="databaseName"/> is the name for one
    /// database, "the chosen databases" for two or more and null for every database (Darling's
    /// <c>DatabaseFilter.Describe()</c>, Lite's <c>McpDatabaseSelection.Describe</c>); the key is always written, null
    /// included, so a client reads it without first checking whether it got data.
    /// </summary>
    public static string StatusForDatabase(string status, string message, string? databaseName, object? hints = null)
    {
        return hints is null
            ? JsonSerializer.Serialize(new { status, message, database_name = databaseName }, JsonOptions)
            : JsonSerializer.Serialize(new { status, message, database_name = databaseName, hints }, JsonOptions);
    }

    /// <summary>
    /// <paramref name="statusJson"/> (a <c>not_collected</c> or <c>precondition</c> envelope another helper built) with
    /// the <c>database_name</c> echo added, so every answer shape of a tool that takes <c>database_name</c> says which
    /// databases the call was limited to (#5244 PR4 review round 2, L2). The echo is the name for one database, "the chosen
    /// databases" for two or more and null for every database (Darling's <c>DatabaseFilter.Describe()</c>, Lite's single
    /// name); the key is written even when null. Null in, null out, so it wraps a <c>??</c> ladder's rungs. An envelope that
    /// already carries the key is returned unchanged.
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
    /// #10250: <paramref name="emptyAnswer"/> (the read's own <c>empty</c> envelope) as the <c>unavailable</c> answer for a collector that has never run
    /// for the server: nobody looked, so "nothing found" is not an all-clear. Any other answer (a data page, not_collected, precondition, an offline
    /// <c>unavailable</c>) comes back unchanged, and so does an <c>empty</c> one that is not an envelope. The <c>database_name</c> echo of the empty
    /// envelope rides along. The caller asks the never-ran probe only when <see cref="IsEmptyEnvelope"/> says it matters; Lite's twin of the probe is
    /// <c>McpRuntimePrecondition.NeverRanAsync</c>, Darling's <c>DarlingRuntimePrecondition.NeverRanAsync</c>. A read whose empty sentence already
    /// says more than the generic one (get_pvs_stats: "its collector has not completed a cycle", #7699) passes it as <paramref name="message"/>,
    /// and the unavailable answer carries that sentence instead.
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
    /// #7706: <paramref name="statusJson"/> (an <c>empty</c> envelope another helper built) with <see cref="PvsSecondaryNote.Key"/> beside
    /// its message, so a database filter that picks only availability group secondary copies, which have no PVS row, still gets the
    /// sentence that explains why. Null in, null out; unchanged when <paramref name="note"/> is null or the envelope already carries the key.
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
    /// #5633 review (finding D): <paramref name="statusJson"/> (an envelope another helper built) with the databases the read
    /// left out beside it: <see cref="DatabasesLeftOut.NamesKey"/> (the names, capped), <see cref="DatabasesLeftOut.CountKey"/> (how many in all) and
    /// <see cref="DatabasesLeftOut.NoteKey"/>. Null in, null out; an envelope returned unchanged
    /// when nothing was left out or when it already carries the key.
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
    /// #4966: the claim an empty answer carries INSTEAD of its "quiet" or "all-clear" clause when its window notice says the
    /// window is cut (<c>hints.window_truncated</c> true) and names where the store's data starts
    /// (<c>hints.effective_start</c> set). Both apps use this one constant, so a client reads the same words from either;
    /// <c>McpMissMessageParityPinTests</c> holds the literal.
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
    /// #4966: builds the message of an empty answer at run time, replacing only the CLAIM clause. The
    /// <paramref name="factual"/> first sentence (counts, thresholds, filter echoes), written without its closing period,
    /// is kept either way. A covered window then reads <paramref name="factual"/> + <paramref name="coveredClaim"/> exactly
    /// (the claim carries its own leading separator, so the covered text is what it was before #4966); a cut window
    /// (<paramref name="windowTruncated"/>) reads <paramref name="factual"/> + ". " + <see cref="CutWindowClaim"/> for
    /// <paramref name="effectiveStart"/>. <paramref name="tail"/> is more text, after the claim, that is not a claim and
    /// is kept on both branches. A failed probe leaves the notice uncut, so the covered text is kept.
    /// </summary>
    public static string QuietUnlessCut(
        bool windowTruncated, string? effectiveStart, string factual, string coveredClaim, string tail = "") =>
        windowTruncated
            ? factual + ". " + CutWindowClaim(effectiveStart) + tail
            : factual + coveredClaim + tail;
}
