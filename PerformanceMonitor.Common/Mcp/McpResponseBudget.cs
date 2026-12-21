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
/// The shared response-size target every MCP read tool's DEFAULT arguments are sized against (#4198). #4198
/// measured 12 tools over 50 KB and 3 over 100 KB at default arguments on one server — the worst,
/// <c>get_query_store_regressions</c>, at 211 KB — and Claude Code refused <c>get_fleet_overview</c> (67-81 KB)
/// inline outright, spilling the result to a file instead.
///
/// <para>An earlier pass of this work trimmed any oversized reply after the fact, in one call-tool filter shared
/// by every tool. #4198 ruled that out: a trim after the fact makes the tool's own <c>truncated</c> /
/// <c>*_returned</c> fields wrong, cuts calls that explicitly asked for more rows, and — for anything sorted
/// oldest-first — drops the newest rows instead of the oldest. So this is a SIZE TARGET for each tool's own
/// default <c>limit</c>/<c>top</c> and field widths, not a filter: every tool sizes its own defaults so that a
/// default call stays near this many bytes, the same way <see cref="TrendBuckets.McpPointBudget"/> is the point
/// count trend reads size their own default bucketing against.</para>
/// </summary>
public static class McpResponseBudget
{
    /// <summary>
    /// The size target: 32 KB, roughly 8k tokens at a common 4-bytes-per-token estimate. Each read tool's
    /// default arguments (row limits, field widths) are sized so a default call on a large production store
    /// stays under this — #4198 measured Claude Code refusing three 65,860-80,816 CHARACTER
    /// <c>get_fleet_overview</c> results outright ("result exceeds maximum allowed tokens") and writing them to
    /// files instead.
    /// </summary>
    public const int DefaultBytes = 32 * 1024;

    /// <summary>
    /// <c>get_collection_log</c>'s fleet-wide form (#4199, both products) default row limit, shared so a caller
    /// who omits <c>server_name</c> (or passes <c>"*"</c>) gets the same page size from Darling and Lite. The
    /// per-server form keeps its own default — sized separately by <see cref="CollectionLogPerServerDefaultLimit"/>.
    /// #4198 measured a per-server default call at 85-88 KB for 200 rows (about 435-440 bytes/row); the fleet
    /// form's row is that same shape plus one added <c>server_name</c> field, so a page this size stays under
    /// <see cref="DefaultBytes"/> with room for the envelope fields around the array. See the fleet-form
    /// byte-budget tests in Darling.Tests / Lite.Tests for the measured number this was set from.
    /// </summary>
    public const int CollectionLogFleetDefaultLimit = 60;

    /// <summary>
    /// <c>get_collection_log</c>'s ONE-SERVER form (#4198) default row limit. The old default (200) measured
    /// 85,206-90,514 bytes on a seeded store — about 2.6-2.8x <see cref="DefaultBytes"/> — with the SQL Server
    /// target shape the wider of the two, because its <c>query_store</c> rows carry the <c>plan_fetch</c>/
    /// <c>text_fetch</c> deferred-fetch split that PostgreSQL targets never populate. Sized down so a default
    /// call stays under budget on the wider shape, with room for the envelope fields around the array; a
    /// caller after more rows still passes <c>limit</c> explicitly. See
    /// <c>McpCollectionLogPerServerResponseBudgetLivePostgresTests</c> / the Lite.Tests twin for the measured
    /// numbers this was set from.
    /// </summary>
    public const int CollectionLogPerServerDefaultLimit = 58;

    /// <summary>
    /// #6180: how many LEADING items of a list a reply can carry and still fit <paramref name="budgetBytes"/>, for the
    /// reads that answer a caller who asked for more than the budget holds (<c>full_detail</c>, a large <c>limit</c>) or
    /// whose defaults were over it (<c>get_perfmon_stats</c>' whole counter set). The reply is serialized through
    /// <paramref name="serializeFirst"/> with the first <c>n</c> items, so the envelope's own digits, flags and notes
    /// count against the budget, and the largest <c>n</c> that fits wins (binary search: the size only grows with
    /// <c>n</c>). At least <paramref name="minimum"/> items are always kept, so one item bigger than the budget is still
    /// answered whole rather than cut mid-way or replaced by nothing. Items are never trimmed, only left off the end.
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
    /// #12204: <see cref="FitPrefix"/> for rows that are not worth the same to the caller. <paramref name="items"/> are in reply order and
    /// <paramref name="rank"/> says how soon an item is left off (the highest rank goes first, equal ranks keep their reply order). The reply
    /// for everything is <paramref name="serialize"/> with every item kept and none left off, so a reply that fits is the reply as it is
    /// without a cut. Past the budget the longest run of the best-ranked items that fits is kept, in reply order, and
    /// <paramref name="serialize"/> receives the kept items and the items left off, both in reply order, so the reply can name what it dropped
    /// and count that name against the budget. At least <paramref name="minimum"/> items are always kept.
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
    /// #12204, #12214: how soon a get_collection_health row is left off when the reply is over the budget, as the <c>rank</c> of
    /// <see cref="FitPrefixByRank"/>: a lower rank is kept longer. A row that compacts is healthy by the tool's own predicate
    /// (<paramref name="compactEligible"/>) and goes after every row that needs a look. Of the rest, a row with an error or a denied run is
    /// <see cref="CutFailing"/>, whatever its band. A row whose band (<paramref name="healthStatus"/>, compared ordinally) is not HEALTHY is
    /// <see cref="CutNotHealthy"/>. A row whose zero the finding explains (<paramref name="explainedZero"/>, the tool's own #9086 predicate) is
    /// <see cref="CutExplainedZero"/>. Every other row is <see cref="CutNeedsLook"/>. The rows appended after the logged ones rank
    /// <see cref="CutAppended"/> and are not ranked here.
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
    /// #12204, #12214: get_collection_health's <c>size_note</c> for a reply that left rows off. A <c>full_detail</c> call is told to call
    /// again without it, which compacts the healthy rows. A default call is already that call, so it is told how to read a row it was
    /// not given: get_collection_log with a <c>collector_name</c>, or the fleet form of the read (<c>server_name</c> of <c>*</c> with
    /// <c>collector_name</c>). The note is the same whichever rows were left off: the rows appended after the logged ones are split off a logged
    /// row or built from the catalog, and the two reads answer differently for each kind. The rows left off are named in <c>collectors_omitted</c>.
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
    /// <paramref name="afterKey"/> (or last when that key is absent). With no names the payload is returned as it came, so a reply that left
    /// nothing off carries no such key.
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
    /// How many leading rows of a page fit <paramref name="budgetBytes"/> (#6131). <paramref name="serializedBytes"/>
    /// returns the byte size of the WHOLE answer carrying its first n rows, built the way the tool really writes it
    /// (envelope, cut note and all), so the count is exact rather than an estimate from one row's size. The answer
    /// grows with n, so the largest n that fits is found by bisection (about eight serializations for the 200-row
    /// ceiling) instead of one per row. Never below one row when there is one: a single row wider than the budget is
    /// still the answer, as <c>get_collection_log</c> and the Availability Group read treat it.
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
    /// <see cref="PageCutNote(int, int, string, string)"/> with the read's own way to the rows left out (#8568): a
    /// page that has an <c>offset</c>, a filter or a narrower window names it in <paramref name="remedy"/>, a whole
    /// sentence.
    /// </summary>
    public static string PageCutNote(int rowsInScope, int rowsReturned, string order, string noun, string remedy) =>
        string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"TRUNCATED: {rowsInScope:#,0} {noun} were read; only {rowsReturned:#,0} fit the {DefaultBytes:#,0}-byte response budget ({order}), so {rowsInScope - rowsReturned:#,0} were left out. {remedy}");

    /// <summary>
    /// A long text field cut to a preview for the response budget (#8568): the text to print, whether it was cut, and
    /// the whole text's length in characters, so a row says how much of its field the caller is not looking at. The
    /// cut lands on a whole text element (<see cref="McpHelpers.Truncate"/>'s rule) and carries no marker of its
    /// own, because the row's <c>*_truncated</c> flag and <c>*_length</c> are the marker. <paramref name="whole"/>
    /// keeps the text exactly, for a caller who asked for it.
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
    /// Cuts <paramref name="payload"/>'s <paramref name="arrayKey"/> array to the rows that fit <paramref name="budgetBytes"/> and says
    /// so (#6131): <c>truncated</c> (true when rows were left out, false when none were) and <c>budget_note</c> (the
    /// <see cref="PageCutNote"/> sentence, null when nothing was cut) are written onto the payload, and the answer is returned
    /// serialized with <see cref="McpHelpers.JsonOptions"/>. The rows keep their order, so a ranked page loses its lightest rows.
    /// <c>truncated</c> here is the budget cut only: a tool whose own payload also carries a window-floor flag keeps that
    /// flag under its own name.
    /// </summary>
    public static string CapPage(System.Text.Json.Nodes.JsonObject payload, string arrayKey, string order, string noun, int budgetBytes = DefaultBytes) =>
        CapPage(payload, arrayKey, order, noun, remedy: null, budgetBytes);

    /// <summary>
    /// <see cref="CapPage(System.Text.Json.Nodes.JsonObject, string, string, string, int)"/> with the read's own way to
    /// the rows left out (#8568), a whole sentence, in place of the shared one: a ranked page keeps its heaviest rows,
    /// so fewer rows asked for returns the same ones, and the read names the filter that lists the lighter ones.
    /// </summary>
    public static string CapPage(System.Text.Json.Nodes.JsonObject payload, string arrayKey, string order, string noun, string? remedy, int budgetBytes = DefaultBytes) =>
        CapArray(payload, arrayKey, order, noun, remedy is null ? null : _ => remedy, budgetBytes, "truncated", "budget_note", null);

    /// <summary>
    /// The general form of <see cref="CapPage(System.Text.Json.Nodes.JsonObject, string, string, string, string?, int)"/> for a read whose own
    /// payload already uses <c>truncated</c> (a limit cut) or <c>window_truncated</c>, or that carries counts of the array it cuts (#8812). The
    /// cut is written under <paramref name="truncatedKey"/> and <paramref name="noteKey"/> (the fleet overview's <c>budget_truncated</c> and
    /// <c>budget_note</c>), the remedy is built from the count that was kept (a trend names the bucket width that fits that many points), and
    /// <paramref name="onKept"/> rewrites the payload's own counts for the rows kept. By default the rows left off are the last ones, so a ranked page
    /// loses its lightest rows. With <paramref name="keepNewest"/> they are the FIRST ones instead and the rows kept are the last that fit, still in
    /// their order: a trend loses its oldest points and keeps the newest, which a caller checking a recent change needs.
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
    /// <c>discontinuities</c> (BaselineDiscontinuities.PayloadKey, which Common cannot name): every trend payload on both SKUs ends on it. The cut's
    /// own keys are new to the payload and would land after it, so <see cref="KeepDiscontinuitiesLast"/> puts it back at the end (#11243). Other
    /// payloads, get_analysis_facts' <c>collection_caveats</c> among them, keep the cut's keys last as they always have.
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
    /// <see cref="CapArray"/> for a reply that is already text and may be a status answer with no array (#9195): the analysis facts read
    /// is finished (window notice attached) before it is cut, so the notice's own keys count against the budget. An answer that is not a
    /// JSON object holding <paramref name="arrayKey"/> as an array is returned as it came. <paramref name="onKept"/> rewrites the
    /// payload's own counts for the rows kept, and <paramref name="keepNewest"/> keeps the last rows that fit and leaves off the first
    /// ones, as <see cref="CapArray"/> does.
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
    /// Keeps a time-binned grid inside <paramref name="budgetBytes"/> (#11910): the heatmap's cells, oldest bin first, cut to the newest
    /// WHOLE bins that fit, because a bin with some of its cells missing reads as "nothing ran there" and not as "the read stopped here".
    /// <paramref name="serialize"/> writes the reply for the cells it is given (oldest bin first), exactly as the tool answers when nothing is
    /// cut, and that is what comes back when the cells fit. A cut reply is the same reply for the kept cells plus <c>budget_truncated</c> true,
    /// <c>truncated</c> true (#12398: either cut leaves cells out, <c>budget_truncated</c> is the budget part alone) and <c>budget_note</c>, which names the bin width (<c>bucket_minutes</c>) that would put the window in the bins that fit, and
    /// <c>as_of</c> for the bins before the first one kept. At least one bin is always kept. A reply that fits carries neither budget key, and its <c>truncated</c> is the cell cap's.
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
