/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The response-size target every MCP read tool's default arguments are sized against (#4198). It is a target for each
/// tool's own default <c>limit</c>/<c>top</c> and field widths, not a filter: a trim after the fact would make the tool's
/// <c>truncated</c> and <c>*_returned</c> fields wrong, cut calls that asked for more rows, and drop the newest rows of an
/// oldest-first read. <see cref="TrendBuckets.McpPointBudget"/> is the matching point count for trend reads.
/// </summary>
public static class McpResponseBudget
{
    /// <summary>
    /// The size target: 32 KB, roughly 8k tokens. Default arguments (row limits, field widths) keep a default call under it,
    /// because Claude Code refuses oversized results inline and spills them to a file (#4198).
    /// </summary>
    public const int DefaultBytes = 32 * 1024;

    /// <summary>
    /// <c>get_collection_log</c>'s fleet-wide form (#4199) default row limit, shared so Darling and Lite return the same page
    /// size. The per-server form is sized by <see cref="CollectionLogPerServerDefaultLimit"/>. The fleet row is the per-server
    /// row plus <c>server_name</c> (#4198), so this page stays under <see cref="DefaultBytes"/> with room for the envelope.
    /// </summary>
    public const int CollectionLogFleetDefaultLimit = 60;

    /// <summary>
    /// <c>get_collection_log</c>'s one-server form default row limit (#4198). Sized for the wider SQL Server row shape
    /// (<c>query_store</c> rows carry the <c>plan_fetch</c>/<c>text_fetch</c> split), with room for the envelope. The
    /// byte-budget tests (<c>McpCollectionLogPerServerResponseBudgetLivePostgresTests</c> and its Lite twin) hold the measurement.
    /// </summary>
    public const int CollectionLogPerServerDefaultLimit = 58;

    /// <summary>
    /// #6180: the largest count of leading items whose full reply (envelope included) fits <paramref name="budgetBytes"/>.
    /// At least <paramref name="minimum"/> items are kept even over budget, and items are left off the end, never trimmed.
    /// </summary>
    /// <param name="total">How many items there are.</param>
    /// <param name="serializeFirst">The full reply for the first <c>n</c> items.</param>
    /// <param name="budgetBytes">The UTF-8 byte target, normally <see cref="DefaultBytes"/>.</param>
    /// <param name="minimum">The fewest items to keep, even when they are over the budget. Default 1.</param>
    /// <returns>The count that fits and that count's reply.</returns>
    public static (int Count, string Json) FitPrefix(int total, Func<int, string> serializeFirst, int budgetBytes = DefaultBytes, int minimum = 1)
    {
        ArgumentNullException.ThrowIfNull(serializeFirst);
        var floor = Math.Clamp(minimum, 0, Math.Max(total, 0));

        var whole = serializeFirst(total);
        if (total <= floor || System.Text.Encoding.UTF8.GetByteCount(whole) <= budgetBytes)
        {
            return (total, whole);
        }

        /* Largest n in [floor, total) whose reply fits; floor when none does. */
        var lo = floor;
        var hi = total - 1;
        var best = floor;
        string? bestJson = null;
        while (lo <= hi)
        {
            var mid = lo + ((hi - lo) / 2);
            var json = serializeFirst(mid);
            if (mid == floor || System.Text.Encoding.UTF8.GetByteCount(json) <= budgetBytes)
            {
                best = mid;
                bestJson = json;
                lo = mid + 1;
            }
            else
            {
                hi = mid - 1;
            }
        }

        return (best, bestJson ?? serializeFirst(best));
    }

    /// <summary>
    /// #12204: <see cref="FitPrefix"/> for rows of unequal worth: the highest <paramref name="rank"/> is left off first,
    /// kept rows stay in reply order, and <paramref name="serialize"/> receives kept and left-off items.
    /// At least <paramref name="minimum"/> items are kept.
    /// </summary>
    /// <returns>The count kept and the reply for it.</returns>
    public static (int Count, string Json) FitPrefixByRank<T>(
        IReadOnlyList<T> items, Func<T, int> rank, Func<IReadOnlyList<T>, IReadOnlyList<T>, string> serialize,
        int budgetBytes = DefaultBytes, int minimum = 1)
    {
        ArgumentNullException.ThrowIfNull(items);
        ArgumentNullException.ThrowIfNull(rank);
        ArgumentNullException.ThrowIfNull(serialize);

        /* LINQ's OrderBy is stable, so equal ranks stay in reply order. */
        var cutOrder = Enumerable.Range(0, items.Count).OrderBy(i => rank(items[i])).ToArray();

        string Reply(int keptCount)
        {
            if (keptCount >= items.Count)
            {
                return serialize(items, Array.Empty<T>());
            }

            var keptIndexes = new HashSet<int>(cutOrder.Take(keptCount));
            var kept = new List<T>(keptCount);
            var leftOff = new List<T>(items.Count - keptCount);
            for (var i = 0; i < items.Count; i++)
            {
                (keptIndexes.Contains(i) ? kept : leftOff).Add(items[i]);
            }

            return serialize(kept, leftOff);
        }

        return FitPrefix(items.Count, Reply, budgetBytes, minimum);
    }

    /// <summary><see cref="CollectionHealthCutRank"/>: the rows with an error or a denied run, kept the longest.</summary>
    public const int CutFailing = 0;

    /// <summary><see cref="CollectionHealthCutRank"/>: a row with a band other than HEALTHY and no error or denial (STOPPED, WARNING, or FAILING from session-missing or extension-missing runs), kept after the rows with an error or a denial and before every HEALTHY row (#12214).</summary>
    public const int CutNotHealthy = 1;

    /// <summary><see cref="CollectionHealthCutRank"/>: every other row that does not compact and is not an explained zero (a HEALTHY row with a did-not-look note, any other HEALTHY row that gets the partial shape).</summary>
    public const int CutNeedsLook = 2;

    /// <summary><see cref="CollectionHealthCutRank"/>: the HEALTHY zero-row rows whose output_finding explains the zero (#9086).</summary>
    public const int CutExplainedZero = 3;

    /// <summary><see cref="CollectionHealthCutRank"/>: the healthy rows that compact.</summary>
    public const int CutHealthy = 4;

    /// <summary><see cref="CollectionHealthCutRank"/>: the rows appended after the logged ones (not_collected), which the cut leaves off first.</summary>
    public const int CutAppended = 5;

    /// <summary>
    /// #12204, #12214: the <c>rank</c> of <see cref="FitPrefixByRank"/> for a get_collection_health row, lowest kept longest.
    /// A compacting row is cut first. Of the rest, errors or denials give <see cref="CutFailing"/>, a band other than HEALTHY
    /// <see cref="CutNotHealthy"/>, an explained zero (#9086) <see cref="CutExplainedZero"/>, else <see cref="CutNeedsLook"/>.
    /// Appended rows rank <see cref="CutAppended"/> and are not ranked here.
    /// </summary>
    public static int CollectionHealthCutRank(
        bool compactEligible, bool explainedZero, string? healthStatus, long errorCount, long permissionDeniedCount) =>
        compactEligible
            ? CutHealthy
            : errorCount > 0 || permissionDeniedCount > 0
                ? CutFailing
                : !string.Equals(healthStatus, CollectorHealthClassifier.Healthy, StringComparison.Ordinal)
                    ? CutNotHealthy
                    : explainedZero
                        ? CutExplainedZero
                        : CutNeedsLook;

    /// <summary>
    /// #12204, #12214: get_collection_health's <c>size_note</c> for a reply that left rows off. A <c>full_detail</c> call is
    /// told to call again without it. A default call is told to read the row with get_collection_log and a <c>collector_name</c>,
    /// or its fleet form. The note is the same for every kind of left-off row. They are named in <c>collectors_omitted</c>.
    /// </summary>
    public static string CollectionHealthSizeNote(int leftOff, int total, bool fullDetail)
    {
        var verb = leftOff == 1 ? "was" : "were";
        var cut = string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"{leftOff} of {CountText.Plural(total, "collector row")} {verb} left off, the ones needing the least attention first, to keep this answer within about 32 KB");
        if (fullDetail)
        {
            return string.Create(System.Globalization.CultureInfo.InvariantCulture,
                $"{cut}. Call again without full_detail: healthy collectors are then compacted and every collector fits.");
        }

        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"{cut} (collectors_omitted names them): read one with get_collection_log and its collector_name, or with this read's fleet form (server_name \"*\" with collector_name).");
    }

    /// <summary>
    /// #12204: the <c>collector</c> a row names for itself, for a row built as an object whose type the caller does not hold (the
    /// not_collected rows appended after the logged ones). Empty when the row names none.
    /// </summary>
    public static string CollectorNameOf(object row, System.Text.Json.JsonSerializerOptions options) =>
        System.Text.Json.JsonSerializer.SerializeToElement(row, options) is { ValueKind: System.Text.Json.JsonValueKind.Object } element
            && element.TryGetProperty("collector", out var name)
            && name.ValueKind == System.Text.Json.JsonValueKind.String
                ? name.GetString() ?? string.Empty
                : string.Empty;

    /// <summary>
    /// #12204: <paramref name="payload"/> with <paramref name="key"/>, an array of <paramref name="names"/>, written right after
    /// <paramref name="afterKey"/> (or last when that key is absent). With no names the payload is returned unchanged.
    /// </summary>
    public static object WithNamesAfter(
        object payload, string afterKey, string key, IReadOnlyList<string> names, System.Text.Json.JsonSerializerOptions options)
    {
        if (names.Count == 0)
        {
            return payload;
        }

        var node = System.Text.Json.JsonSerializer.SerializeToNode(payload, options)?.AsObject()
            ?? throw new InvalidOperationException("the payload did not serialize to a JSON object");
        var list = new System.Text.Json.Nodes.JsonArray(names.Select(n => (System.Text.Json.Nodes.JsonNode?)n).ToArray());
        var ordered = new System.Text.Json.Nodes.JsonObject();
        foreach (var (name, value) in node.ToList())
        {
            node.Remove(name);
            ordered[name] = value;
            if (string.Equals(name, afterKey, StringComparison.Ordinal))
            {
                ordered[key] = list;
            }
        }

        if (!ordered.ContainsKey(key))
        {
            ordered[key] = list;
        }

        return ordered;
    }

    /// <summary>
    /// How many leading rows of a page fit <paramref name="budgetBytes"/> (#6131). <paramref name="serializedBytes"/> returns the
    /// byte size of the whole answer carrying its first n rows, so the count is exact. Bisection finds the largest n that fits.
    /// Never below one row when there is one: a single row wider than the budget is still the answer.
    /// </summary>
    public static int RowsThatFit(int rowCount, Func<int, int> serializedBytes, int budgetBytes = DefaultBytes)
    {
        if (rowCount <= 1 || serializedBytes(rowCount) <= budgetBytes)
        {
            return rowCount;
        }

        var low = 1;
        var high = rowCount - 1;
        while (low < high)
        {
            var mid = (low + high + 1) / 2;
            if (serializedBytes(mid) <= budgetBytes)
            {
                low = mid;
            }
            else
            {
                high = mid - 1;
            }
        }

        return low;
    }

    /// <summary>
    /// The one sentence a tool prints when <see cref="RowsThatFit"/> cut its page (#6131), in the wording the Availability
    /// Group read uses ("fit the N-byte response budget").
    /// </summary>
    public static string PageCutNote(int rowsInScope, int rowsReturned, string order, string noun = "rows") =>
        string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"TRUNCATED: {rowsInScope:#,0} {noun} were read; only {rowsReturned:#,0} fit the {DefaultBytes:#,0}-byte response budget ({order}). Lower the row count asked for, or narrow the window or database, to see the rest.");

    /// <summary>
    /// <see cref="PageCutNote(int, int, string, string)"/> with the read's own way to the rows left out (#8568), a whole
    /// sentence in <paramref name="remedy"/>. Both verbs agree with their counts (#12519): <paramref name="noun"/> is the plural, or
    /// the singular from a caller whose read can be one row.
    /// </summary>
    public static string PageCutNote(int rowsInScope, int rowsReturned, string order, string noun, string remedy) =>
        string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"TRUNCATED: {rowsInScope:#,0} {noun} {CountText.WasOrWere(rowsInScope)} read; only {rowsReturned:#,0} fit the {DefaultBytes:#,0}-byte response budget ({order}), so {rowsInScope - rowsReturned:#,0} {CountText.WasOrWere(rowsInScope - rowsReturned)} left out. {remedy}");

    /// <summary>
    /// #13456: the remedy of a newest-first page the budget cut. The window end is inclusive, so <c>as_of</c> at the oldest row
    /// returned moves on only when the page holds a newer row too. For a page of one time it names the instant just before.
    /// </summary>
    /// <param name="times">The page's row times, newest first, before the budget cut.</param>
    /// <param name="kept">How many of them the reply holds.</param>
    /// <param name="oldestField">The reply's field with the oldest time returned.</param>
    /// <param name="noun">The rows, plural.</param>
    /// <param name="otherRead">Another call that lists every row, as a clause that starts with a verb, or null.</param>
    /// <param name="filters">The read's filters.</param>
    public static string ReadOnRemedy(
        IReadOnlyList<DateTime?> times, int kept, string oldestField, string noun, string? otherRead, params ReadOnFilter[] filters)
    {
        ArgumentNullException.ThrowIfNull(times);
        var shown = times.Take(kept).ToList();
        if (shown.Min() is not DateTime oldest)
        {
            return $"The {noun} returned have no time to move as_of to. {RestRemedy(kept, Enumerable.Range(kept, times.Count - kept), otherRead, filters)}";
        }

        if (shown.Max() > oldest)
        {
            return $"Pass as_of at {oldestField} to read on from there.";
        }

        var skipped = Enumerable.Range(kept, times.Count - kept).Where(i => times[i] == oldest).ToList();
        return $"The {noun} returned all have one time, so a window that ends there returns them again. "
            + $"Pass as_of {JustBefore(oldest)} to read the older {noun}"
            + (skipped.Count > 0 ? $", which skips the rest at that time. {RestRemedy(kept, skipped, otherRead, filters)}" : ".");
    }

    /// <summary>
    /// How to read the rows <paramref name="leftOut"/> (indexes into the page) that <c>as_of</c> cannot reach: the filters that
    /// split them from the rows shown, else <paramref name="otherRead"/>, else that no call of this read lists them.
    /// </summary>
    public static string RestRemedy(int kept, IEnumerable<int> leftOut, string? otherRead, params ReadOnFilter[] filters)
    {
        ArgumentNullException.ThrowIfNull(filters);
        var rows = leftOut.ToList();
        var names = filters.Where(Splits).Select(f => f.Name).ToList();
        return names.Count > 0
            ? $"To read more of those, narrow the page with {(names.Count == 1 ? names[0] : string.Join(", ", names.Take(names.Count - 1)) + " or " + names[^1])}."
            : otherRead is null ? "This read cannot list those." : $"To read those, {otherRead}.";

        /* A filter helps when its value on a row left out drops a row shown, which leaves room for the row left out. */
        bool Splits(ReadOnFilter filter)
        {
            if (filter.Drops is { } drops)
            {
                return rows.Any(left => Enumerable.Range(0, kept).Any(shown => drops(left, shown)));
            }

            var shownValues = Enumerable.Range(0, kept).Select(i => filter.ValueOf(i) ?? string.Empty).Distinct(StringComparer.OrdinalIgnoreCase).Take(2).ToList();
            return shownValues.Count > 0 && rows.Select(filter.ValueOf).Any(v => !string.IsNullOrEmpty(v)
                && (shownValues.Count > 1 || !string.Equals(shownValues[0], v, StringComparison.OrdinalIgnoreCase)));
        }
    }

    /// <summary><see cref="RestRemedy(int, IEnumerable{int}, string?, ReadOnFilter[])"/> for a page of <paramref name="total"/> rows whose whole tail was left out.</summary>
    public static string RestRemedy(int kept, int total, string? otherRead, params ReadOnFilter[] filters) =>
        RestRemedy(kept, Enumerable.Range(kept, total - kept), otherRead, filters);

    /// <summary>The other read of a page ranked by cost, where <c>as_of</c> at a returned time would skip rows.</summary>
    public const string ShorterWindows = "read the window in shorter parts with hours_back and as_of";

    /// <summary>
    /// One filter of a read: its argument and its value on the page's row at an index. <paramref name="Drops"/> is for a filter that
    /// does not keep equal values only: whether the filter set for the row left out (first index) drops the row shown (second index).
    /// </summary>
    public readonly record struct ReadOnFilter(string Name, Func<int, string?> ValueOf, Func<int, int, bool>? Drops = null);

    /// <summary>#13456: the last <c>as_of</c> before <paramref name="instant"/>. Both stores keep microseconds.</summary>
    public static string JustBefore(DateTime instant) =>
        instant.AddTicks(-TimeSpan.TicksPerMicrosecond).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// A long text field cut to a preview for the response budget (#8568): the text, whether it was cut, and the whole text's
    /// length in characters. The cut lands on a whole text element (<see cref="McpHelpers.Truncate"/>'s rule) and carries no
    /// marker, because the row's <c>*_truncated</c> flag and <c>*_length</c> are the marker. <paramref name="whole"/> keeps the text.
    /// </summary>
    public static (string? Text, bool Truncated, int? Length) Preview(string? value, int maxLength, bool whole = false)
    {
        if (value is null)
        {
            return (null, false, null);
        }

        return whole || value.Length <= maxLength
            ? (value, false, value.Length)
            : (value[..McpHelpers.TextElementCutLength(value, maxLength)], true, value.Length);
    }

    /// <summary>
    /// Cuts <paramref name="payload"/>'s <paramref name="arrayKey"/> array to the rows that fit <paramref name="budgetBytes"/> (#6131)
    /// and writes <c>truncated</c> and <c>budget_note</c> (the <see cref="PageCutNote"/> sentence, null when nothing was cut).
    /// Returns the payload serialized with <see cref="McpHelpers.JsonOptions"/>. A ranked page loses its lightest rows.
    /// A tool whose own payload also carries a window-floor flag keeps that flag under its own name.
    /// </summary>
    public static string CapPage(System.Text.Json.Nodes.JsonObject payload, string arrayKey, string order, string noun, int budgetBytes = DefaultBytes) =>
        CapPage(payload, arrayKey, order, noun, remedy: null, budgetBytes);

    /// <summary>
    /// <see cref="CapPage(System.Text.Json.Nodes.JsonObject, string, string, string, int)"/> with the read's own way to the
    /// rows left out (#8568), a whole sentence. A ranked page keeps its heaviest rows, so the remedy names the filter for the lighter ones.
    /// </summary>
    public static string CapPage(System.Text.Json.Nodes.JsonObject payload, string arrayKey, string order, string noun, string? remedy, int budgetBytes = DefaultBytes) =>
        CapArray(payload, arrayKey, order, noun, remedy is null ? null : _ => remedy, budgetBytes, "truncated", "budget_note", null);

    /// <summary>
    /// #8812: <see cref="CapPage(System.Text.Json.Nodes.JsonObject, string, string, string, string?, int)"/> for a payload
    /// that already uses <c>truncated</c> or <c>window_truncated</c>, or counts the cut array, so the cut is written under
    /// its own keys and <paramref name="onKept"/> rewrites the counts. <paramref name="keepNewest"/> cuts the first rows.
    /// </summary>
    public static string CapArray(
        System.Text.Json.Nodes.JsonObject payload, string arrayKey, string order, string noun, Func<int, string?>? remedyForKept, int budgetBytes,
        string truncatedKey, string noteKey, Action<System.Text.Json.Nodes.JsonObject, int>? onKept, bool keepNewest = false)
    {
        if (payload[arrayKey] is not System.Text.Json.Nodes.JsonArray page)
        {
            return payload.ToJsonString(McpHelpers.JsonOptions);
        }

        var rowNodes = page.ToList();
        var inScope = rowNodes.Count;

        string Measure(int n)
        {
            var cut = n < inScope;
            payload[arrayKey] = new System.Text.Json.Nodes.JsonArray((keepNewest ? rowNodes.Skip(inScope - n) : rowNodes.Take(n)).Select(x => x?.DeepClone()).ToArray());
            onKept?.Invoke(payload, n);
            payload[truncatedKey] = cut;
            var remedy = cut ? remedyForKept?.Invoke(n) : null;
            payload[noteKey] = !cut ? null : remedy is null ? PageCutNote(inScope, n, order, noun) : PageCutNote(inScope, n, order, noun, remedy);
            KeepDiscontinuitiesLast(payload);
            return payload.ToJsonString(McpHelpers.JsonOptions);
        }

        var fit = RowsThatFit(inScope, n => System.Text.Encoding.UTF8.GetByteCount(Measure(n)), budgetBytes);
        return Measure(fit);
    }

    /// <summary>
    /// #12909: get_top_procedures_by_cpu's reply held to the budget, heaviest first. A reply that fits is returned unchanged.
    /// <paramref name="moreThanTop"/> keeps <c>truncated</c> true for either cut. The note names the call that returns the rows left off.
    /// </summary>
    public static string CapProceduresReply(string reply, int offset, DateTime windowEndUtc, bool moreThanTop, int budgetBytes = DefaultBytes,
        Action<System.Text.Json.Nodes.JsonObject, int>? onKept = null)
    {
        return CapOffsetReply(reply, "procedures", "heaviest first", "procedures", "top", offset, AsOfArgument(windowEndUtc),
            (payload, count, inScope) =>
            {
                payload["truncated"] = moreThanTop || count < inScope;
                onKept?.Invoke(payload, count);
            }, budgetBytes);
    }

    /// <summary>
    /// #12927: get_waiting_tasks' reply held to the budget, oldest rows left off, the same on both apps.
    /// <paramref name="times"/> are the page's row times as the reply prints its page bounds, newest first.
    /// </summary>
    public static string CapWaitingTasksReply(
        string reply, int offset, DateTime windowEndUtc, bool moreThanPage, IReadOnlyList<string?> times, int budgetBytes = DefaultBytes) =>
        CapOffsetReply(reply, "tasks", "newest capture first", "waiting tasks", "limit", offset, AsOfArgument(windowEndUtc),
            (payload, kept, inScope) =>
            {
                payload["tasks_returned"] = kept;
                payload["truncated"] = moreThanPage || kept < inScope;
                payload["oldest_returned_collection_time"] = times[kept - 1];
            }, budgetBytes);

    /// <summary>#12927: the <c>as_of</c> a cut note names, so the next page reads the same window.</summary>
    public static string AsOfArgument(DateTime windowEndUtc) =>
        string.Create(System.Globalization.CultureInfo.InvariantCulture, $"as_of {windowEndUtc:yyyy-MM-ddTHH:mm:ss.FFFFFFF'Z'}");

    /// <summary>
    /// #12927: a paged reply held to the budget, cut from the end. A reply that fits is returned unchanged. A cut one adds
    /// <c>budget_truncated</c> and <c>budget_note</c>, which names the offset, the <paramref name="pageArgument"/> and the
    /// <paramref name="window"/> that return the rows left off, then <paramref name="caution"/>. <paramref name="onKept"/> gets
    /// the payload, the rows kept and the rows the page held.
    /// </summary>
    public static string CapOffsetReply(
        string reply, string arrayKey, string order, string noun, string pageArgument, int offset, string window,
        Action<System.Text.Json.Nodes.JsonObject, int, int> onKept, int budgetBytes = DefaultBytes, string caution = "")
    {
        if (System.Text.Encoding.UTF8.GetByteCount(reply) <= budgetBytes)
        {
            return reply;
        }

        var inScope = (System.Text.Json.Nodes.JsonNode.Parse(reply)?[arrayKey] as System.Text.Json.Nodes.JsonArray)?.Count ?? 0;
        return CapArrayInReply(reply, arrayKey, order, noun,
            kept => string.Create(System.Globalization.CultureInfo.InvariantCulture,
                $"To read the ones left out, call again with offset {offset + kept}, {pageArgument} {inScope - kept}, {window} and the same other arguments.{caution}"),
            "budget_truncated", "budget_note", budgetBytes,
            (payload, count) => onKept(payload, count, inScope));
    }

    /// <summary>
    /// <c>discontinuities</c> (BaselineDiscontinuities.PayloadKey, which Common cannot name) ends every trend payload on both SKUs.
    /// <see cref="KeepDiscontinuitiesLast"/> moves it back to the end after the cut adds its keys (#11243).
    /// </summary>
    private const string DiscontinuitiesKey = "discontinuities";

    private static void KeepDiscontinuitiesLast(System.Text.Json.Nodes.JsonObject payload)
    {
        if (payload.ContainsKey(DiscontinuitiesKey))
        {
            var value = payload[DiscontinuitiesKey];
            payload.Remove(DiscontinuitiesKey);
            payload[DiscontinuitiesKey] = value;
        }
    }

    /// <summary>
    /// <see cref="CapArray"/> for a reply that is already text and may be a status answer with no array (#9195). The notice's keys
    /// count against the budget. An answer that is not a JSON object holding <paramref name="arrayKey"/> as an array is returned
    /// unchanged. <paramref name="onKept"/> and <paramref name="keepNewest"/> work like <see cref="CapArray"/>'s.
    /// </summary>
    public static string CapArrayInReply(
        string reply, string arrayKey, string order, string noun, Func<int, string?>? remedyForKept, string truncatedKey, string noteKey,
        int budgetBytes = DefaultBytes, Action<System.Text.Json.Nodes.JsonObject, int>? onKept = null, bool keepNewest = false)
    {
        System.Text.Json.Nodes.JsonNode? root;
        try
        {
            root = System.Text.Json.Nodes.JsonNode.Parse(reply);
        }
        catch (System.Text.Json.JsonException)
        {
            return reply;
        }

        return root is System.Text.Json.Nodes.JsonObject payload && payload[arrayKey] is System.Text.Json.Nodes.JsonArray
            ? CapArray(payload, arrayKey, order, noun, remedyForKept, budgetBytes, truncatedKey, noteKey, onKept, keepNewest)
            : reply;
    }

    /// <summary>
    /// #11910: keeps a time-binned grid inside <paramref name="budgetBytes"/> by keeping the newest whole bins (at least
    /// one), because a bin with missing cells reads as "nothing ran there". <paramref name="serialize"/> gets cells oldest
    /// bin first. Only a cut reply adds <c>budget_truncated</c>, <c>budget_note</c> and <c>as_of</c>, and sets
    /// <c>truncated</c> (#12398).
    /// </summary>
    public static string CapBinnedGrid<TCell>(
        IReadOnlyList<TCell> cells, Func<TCell, DateTime> binOf, Func<IReadOnlyList<TCell>, string> serialize,
        double windowHours, int budgetBytes = DefaultBytes)
        => CapBinnedGridKept(cells, binOf, serialize, windowHours, budgetBytes).Json;

    /// <summary>
    /// <see cref="CapBinnedGrid"/> that also returns the cells the reply carries (#11967), so a caller can run the cut on a grid whose text is not
    /// complete yet and learn which cells it keeps before it completes them. <c>Kept</c> is <paramref name="cells"/> itself when nothing was cut.
    /// </summary>
    public static (string Json, IReadOnlyList<TCell> Kept) CapBinnedGridKept<TCell>(
        IReadOnlyList<TCell> cells, Func<TCell, DateTime> binOf, Func<IReadOnlyList<TCell>, string> serialize,
        double windowHours, int budgetBytes = DefaultBytes)
    {
        ArgumentNullException.ThrowIfNull(cells);
        ArgumentNullException.ThrowIfNull(binOf);
        ArgumentNullException.ThrowIfNull(serialize);

        var bins = cells.Select(binOf).Distinct().OrderBy(bin => bin).ToList();

        string Reply(int newestBins)
        {
            if (newestBins >= bins.Count)
            {
                return serialize(cells);
            }

            var oldestKept = bins[bins.Count - newestBins];
            var kept = cells.Where(cell => binOf(cell) >= oldestKept).ToList();
            var node = System.Text.Json.Nodes.JsonNode.Parse(serialize(kept))!.AsObject();
            var widerBinMinutes = Math.Min(1440, (int)Math.Ceiling(windowHours * 60 / newestBins));
            node["budget_truncated"] = true;
            /* #12398: the serialized reply carries the cell cap's `truncated`; a budget cut leaves cells out too, so the flag is true for either cut
               and budget_truncated stays the budget part alone, as the Query Store reads define them. */
            node["truncated"] = true;
            node["budget_note"] = PageCutNote(
                cells.Count, kept.Count, "newest time bins kept, whole bins only", "cells",
                string.Create(System.Globalization.CultureInfo.InvariantCulture,
                    $"Raise bucket_minutes to about {widerBinMinutes} or more to cover the window in fewer cells, or pass an earlier as_of to read the bins before first_time_bin."));
            return node.ToJsonString(McpHelpers.JsonOptions);
        }

        var fit = FitPrefix(bins.Count, Reply, budgetBytes);
        if (fit.Count >= bins.Count)
        {
            return (fit.Json, cells);
        }

        var oldestKeptBin = bins[bins.Count - fit.Count];
        return (fit.Json, cells.Where(cell => binOf(cell) >= oldestKeptBin).ToList());
    }
}
