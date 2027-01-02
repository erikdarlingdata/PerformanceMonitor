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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The three window-floor keys <see cref="DarlingMcpWindowNotice.Build"/> answers (#4966). <see cref="EffectiveStart"/> is null
/// only for an empty answer over a window the store holds nothing in.
/// </summary>
internal readonly record struct McpWindowNotice(string? EffectiveStart, bool WindowTruncated, string? TruncationNote)
{
    /// <summary>
    /// The notice a failed coverage probe leaves (#4966): no verdict on the window, so a tool writes neither the keys nor hints.
    /// A failed probe costs the notice, never the rows.
    /// </summary>
    internal static McpWindowNotice Unavailable { get; } = new(null, false, null) { IsUnavailable = true };

    /// <summary>True for <see cref="Unavailable"/>: the probe failed, so no key and no hint may be written.</summary>
    internal bool IsUnavailable { get; init; }

    /// <summary>What the watched-range rule said (<see cref="WatchVerdict.State"/>, #12948), or null when it was not asked.</summary>
    internal string? WindowState { get; init; }

    /// <summary>Where the watched part ends when that is before the range's end, else null.</summary>
    internal string? EffectiveEnd { get; init; }

    /// <summary>The watched-range sentence, or null when the note came from the row floor alone.</summary>
    internal string? WatchSentence { get; init; }

    /// <summary><see cref="WatchVerdict.SentenceOverRows"/> of the same verdict.</summary>
    internal string? WatchSentenceOverRows { get; init; }

    /// <summary><see cref="McpHelpers.QuietUnlessCut"/> over this notice.</summary>
    internal string QuietUnlessCut(string factual, string coveredClaim, string tail = "") =>
        McpHelpers.QuietUnlessCut(WindowTruncated, EffectiveStart, factual, coveredClaim, tail, WatchSentence);

    /// <summary><see cref="McpHelpers.WithWatchSentence"/> over this notice.</summary>
    internal string AfterText(string text) => McpHelpers.WithWatchSentence(text, WatchSentence, EffectiveStart);

    /// <summary>
    /// <see cref="QuietUnlessCut"/> over a finished text whose claim starts right after <paramref name="factualEnd"/> (#12948). A text
    /// without those words is returned as it is.
    /// </summary>
    internal string QuietUnlessCutAfter(string text, string factualEnd)
    {
        var at = text.IndexOf(factualEnd, StringComparison.Ordinal);
        return at < 0 ? text : QuietUnlessCut(factual: text[..(at + factualEnd.Length)], coveredClaim: text[(at + factualEnd.Length)..]);
    }

    /// <summary>The sentence an <c>unavailable</c> text ends on (#13018): why nothing was watched, else <paramref name="otherwise"/>.</summary>
    internal string WatchSentenceOr(string otherwise) => WatchSentence ?? otherwise;

    /// <summary>
    /// This notice for an <c>unavailable</c> answer (#13018): a range the rule calls covered is no all-clear when none of its rows was read.
    /// Without a good run in the range the row floor finds no start either, which <see cref="Judged"/> reads as <c>not_held</c>, but nothing
    /// was purged. With <paramref name="ranInside"/> the row floor's own note stays.
    /// </summary>
    internal McpWindowNotice WithoutAllClear(bool ranInside = false) => WatchSentence is not null ? this : WindowState switch
    {
        "all_clear" => this with { WindowState = null },
        "not_held" when !ranInside => this with { WindowState = null, TruncationNote = "No good run of the collector falls inside this range." },
        _ => this,
    };

    /// <summary>
    /// This notice for an answer that a clean run in the range proves (#13617). A run that finds nothing stores no row, so an empty table leaves
    /// the row floor without a start, which <see cref="Judged"/> reads as <c>not_held</c>. Rows that were purged since have a <see cref="WatchSentence"/>.
    /// </summary>
    internal McpWindowNotice WithCleanRun() =>
        WindowState == "not_held" && EffectiveStart is null && WatchSentence is null
            ? new McpWindowNotice(null, false, null) { WindowState = "all_clear" }
            : this;

    /// <summary>Adds the window keys to hints built by hand: none for a failed probe, the watched-range keys only when it was judged (#12948).</summary>
    internal void AddTo(IDictionary<string, object?> hints)
    {
        if (IsUnavailable) return;
        hints["effective_start"] = EffectiveStart;
        if (WindowState is not null) hints["effective_end"] = EffectiveEnd;
        hints["window_truncated"] = WindowTruncated;
        if (WindowState is not null) hints["window_state"] = WindowState;
        hints["truncation_note"] = TruncationNote;
    }

    /// <summary>
    /// This empty answer's notice after the watched-range rule (#12948). An all-clear keeps the row floor's own answer. Anything else
    /// takes the rule's sentence, and its start and end when part of the range was watched.
    /// </summary>
    internal McpWindowNotice Judged(WatchVerdict verdict, DateTime windowEnd)
    {
        if (verdict.IsAllClear)
        {
            if (IsUnavailable) return this;
            return this with { WindowState = !WindowTruncated ? verdict.State : EffectiveStart is null ? "not_held" : "partly_watched" };
        }

        var partly = verdict.Kind == WatchKind.PartlyWatched;
        return new McpWindowNotice(partly ? McpHelpers.FormatEffectiveStart(verdict.FromUtc!.Value) : null, true, verdict.Sentence)
        {
            WindowState = verdict.State,
            WatchSentence = verdict.Sentence,
            WatchSentenceOverRows = verdict.SentenceOverRows,
            EffectiveEnd = partly && verdict.ToUtc < windowEnd ? McpHelpers.FormatEffectiveStart(verdict.ToUtc!.Value) : null,
        };
    }

    /// <summary>
    /// #13180: this notice for an <c>empty</c> answer that names what was recorded earlier in the window and has cleared since. It does not say
    /// that nothing was found, and for an offline server it says that nothing after the last collection is known. The answer must not go
    /// through <see cref="DarlingServerOfflineNote.EmptyAsync"/>, which would drop what it names.
    /// </summary>
    internal async Task<McpWindowNotice> OverClearedAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, DateTime windowStart, DateTime windowEnd, CancellationToken cancellationToken)
    {
        var notice = this is { WatchSentence: { } claims, WatchSentenceOverRows: { } plain }
            ? this with { TruncationNote = TruncationNote?.Replace(claims, plain, StringComparison.Ordinal), WatchSentence = plain }
            : this;
        var (sentence, newest) = await DarlingServerOfflineNote.NothingAfterAsync(postgres, serverId, displayName, windowEnd, cancellationToken);
        if (sentence is null)
        {
            return notice;
        }

        var note = notice.WindowTruncated && notice.TruncationNote is { } cut ? cut + " " + sentence : sentence;
        return notice with
        {
            IsUnavailable = false,
            EffectiveStart = notice.WindowTruncated ? notice.EffectiveStart : notice.EffectiveStart ?? McpHelpers.FormatEffectiveStart(windowStart),
            EffectiveEnd = notice.EffectiveEnd ?? (newest is { } at ? McpHelpers.FormatEffectiveStart(at) : null),
            WindowTruncated = true,
            WindowState = notice.WindowState is null or "all_clear" ? "partly_watched" : notice.WindowState,
            TruncationNote = note,
            WatchSentence = note,
        };
    }

    /// <summary>
    /// The three keys for an <c>empty</c> status, carried under <c>hints</c>: an empty answer over a window the store does not
    /// reach back to is not a true negative. <c>not_collected</c> does not carry them. Null for a failed probe.
    /// </summary>
    internal object? AsHints() => IsUnavailable ? null : WindowState is null
        ? new { effective_start = EffectiveStart, window_truncated = WindowTruncated, truncation_note = TruncationNote }
        : new { effective_start = EffectiveStart, effective_end = EffectiveEnd, window_truncated = WindowTruncated, window_state = WindowState, truncation_note = TruncationNote };
}

/// <summary>
/// The window-floor notice a time-ranged MCP tool writes beside <c>hours_back</c> (#4966), worded like Lite's
/// <c>McpQueryTools.WindowNotice</c> (a test holds the two equal).
/// <para>Probes with <see cref="DataWindowFloor.GetAsync"/>, never <see cref="DataWindowFloor.GetForServerAsync"/>, which answers
/// null for windows of 90 minutes or less and would read as "not covered".</para>
/// </summary>
internal static class DarlingMcpWindowNotice
{
    /// <summary>
    /// The watched-range verdict of a Query Store read that found other runs in the range (#12948). <paramref name="heldElsewhere"/>: the
    /// interval table or the daily rollup answered. They outlive raw's purge, so such an answer is judged on the collector's runs alone.
    /// </summary>
    internal static Task<WatchVerdict> JudgeQueryStoreAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, bool heldElsewhere, CancellationToken cancellationToken, DateTime? heldFrom = null) =>
        JudgeHeldAsync(postgres, serverId, "query_store", start, end, heldElsewhere, cancellationToken, heldFrom);

    /// <summary>
    /// The verdict for a read that a rollup can serve: with <paramref name="heldElsewhere"/> the runs alone decide, because the rows the raw
    /// table lost are still in the rollup. <paramref name="heldFrom"/>: where that tier's proven history starts, when the caller knows it.
    /// </summary>
    internal static async Task<WatchVerdict> JudgeHeldAsync(
        NpgsqlDataSource postgres, int serverId, string collector, DateTime start, DateTime end, bool heldElsewhere, CancellationToken cancellationToken, DateTime? heldFrom = null)
    {
        try
        {
            var range = await CollectorWatchReader.ReadAsync(postgres, serverId, null, collector, start, end, cancellationToken);
            return range is null ? WatchVerdict.Unknown : (heldElsewhere ? range with { HeldFromUtc = heldFrom ?? range.StartUtc } : range).Judge();
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            /* A failed read keeps the unknown verdict, which claims nothing. */
            return WatchVerdict.Unknown;
        }
    }

    /// <summary>
    /// The notice for a probe's <paramref name="floor"/> (null: no coverage start). A null floor means NOT covered on an empty answer
    /// (<c>window_truncated</c> true, no <c>effective_start</c>) and covered at the requested start on an answer with rows.
    /// <paramref name="tail"/> is one more sentence for a truncated note. <paramref name="tailFor"/> (#6750) picks it from the
    /// effective start and replaces <paramref name="tail"/>. Neither is read for a store subject.
    /// <paramref name="retentionRemoved"/> (#9104) ends an empty, floorless note with the retention sentence instead of the
    /// collection health pointer. <paramref name="fleet"/>: the read covers every server, so the note does not speak of one.
    /// </summary>
    internal static McpWindowNotice Build(
        DateTime? floor, DateTime requestedStart, string table, string? tail = null, bool emptyAnswer = false, bool listOnly = false,
        bool storeSubject = false, Func<DateTime, string?>? tailFor = null, RetentionBoundary? retentionRemoved = null, string tierWord = "raw", TimeSpan? slack = null,
        bool fleet = false)
    {
        if (storeSubject)
        {
            return BuildForStore(floor, requestedStart, table, tail, emptyAnswer);
        }

        var servers = fleet ? "these servers" : "this server";
        if (floor is null && listOnly)
        {
            /* The windowed list is empty but the answer carries other data (a latest-snapshot block), so it is not an empty answer. */
            return new McpWindowNotice(
                null,
                true,
                $"The store holds no collection of {table} for {servers} in this window, so no windowed rows were read, and a list with no rows is not a report that nothing happened. "
                    + $"The window may reach further back than the store retains, {servers} may have been monitored for less time than that, or collection may have stopped; get_collection_health shows which.");
        }

        if (floor is null && emptyAnswer)
        {
            return new McpWindowNotice(
                null,
                true,
                $"The store holds no collection of {table} for {servers} in this window, so nothing was read, and this empty answer is not a report that nothing happened. "
                    + (retentionRemoved is null
                        ? $"The window may reach further back than the store retains, {servers} may have been monitored for less time than that, or collection may have stopped; get_collection_health shows which."
                        : retentionRemoved.Describe()));
        }

        var truncated = RawWindowFloor.IsTruncated(floor, requestedStart, slack ?? DurationTrendRouting.TruncationSlack);
        var effectiveStart = RawWindowFloor.EffectiveStart(floor, requestedStart);
        tail = tailFor?.Invoke(effectiveStart) ?? tail;
        return new McpWindowNotice(
            McpHelpers.FormatEffectiveStart(effectiveStart),
            truncated,
            truncated
                ? $"The window reaches further back than {(fleet ? "these servers'" : "this server's")} {tierWord} {table} {(fleet ? "retain" : "retains")} (or {servers} {(fleet ? "have" : "has")} been monitored for less time than that), so the older part of it was not read."
                    + (tail is null ? "" : " " + tail)
                : null);
    }

    /// <summary>
    /// <see cref="Build"/> for a tool whose subject is the STORE's own history (<c>storeSubject</c>), not a monitored server's
    /// collection: the same three keys, with wording that does not talk about "this server" or point at get_collection_health.
    /// </summary>
    private static McpWindowNotice BuildForStore(DateTime? floor, DateTime requestedStart, string table, string? tail, bool emptyAnswer)
    {
        if (floor is null && emptyAnswer)
        {
            return new McpWindowNotice(
                null,
                true,
                $"The store holds no {table} that read the extension in this window, so nothing was read, and this empty answer is not a report that nothing happened. "
                    + "The window may reach further back than the history exists, or snapshots may not have been taken yet.");
        }

        var truncated = RawWindowFloor.IsTruncated(floor, requestedStart);
        return new McpWindowNotice(
            McpHelpers.FormatEffectiveStart(RawWindowFloor.EffectiveStart(floor, requestedStart)),
            truncated,
            truncated
                ? $"The window reaches further back than the store's own {table} goes (its first snapshot is later than the start of the window), so the older part of it was not read."
                    + (tail is null ? "" : " " + tail)
                : null);
    }

    /// <summary>
    /// <see cref="Build"/> with its coverage probe. An answer with rows over a window within
    /// <see cref="DurationTrendRouting.TruncationSlack"/> skips the probe unless <paramref name="listOnly"/> (an empty windowed
    /// list beside other data). An EMPTY answer is always probed.
    /// <para>A probe failure other than the caller's cancel logs a Warning and answers <see cref="McpWindowNotice.Unavailable"/>,
    /// so rows already read are not turned into an error. An empty answer still gets the judge's sentence.</para>
    /// <para><paramref name="watched"/> (#12948) judges an empty answer from the collector's good runs (<see cref="WatchedBy"/>).</para>
    /// </summary>
    internal static async Task<McpWindowNotice> ReadAsync(
        Func<Task<DateTime?>> probe, DateTime requestedStart, DateTime windowEnd, string table, string? tail = null, bool emptyAnswer = false,
        bool listOnly = false, Func<DateTime, string?>? tailFor = null, RetentionBoundary? retentionRemoved = null, string tierWord = "raw", ILogger? logger = null,
        TimeSpan? slack = null, Func<Task<WatchVerdict>>? watched = null, bool fleet = false, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(probe);
        McpWindowNotice notice;
        try
        {
            var floor = emptyAnswer || listOnly || windowEnd - requestedStart > (slack ?? DurationTrendRouting.TruncationSlack) ? await probe() : null;
            notice = Build(floor, requestedStart, table, tail, emptyAnswer, listOnly, tailFor: tailFor, retentionRemoved: retentionRemoved, tierWord: tierWord, slack: slack, fleet: fleet);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            logger?.LogWarning(ex, "The coverage probe of {Table} failed; the answer goes without its window-floor notice.", table);
            notice = McpWindowNotice.Unavailable;
        }

        /* #12948: judged outside the probe's try, so a failed probe does not take the watched-range sentence with it. */
        return emptyAnswer && watched is not null ? notice.Judged(await watched(), windowEnd) : notice;
    }

    /// <summary>
    /// The <c>watched</c> argument of <see cref="ReadAsync"/> for one collector, or for several of which any one can show what the read
    /// looks for (<see cref="WatchVerdict.Either"/>).
    /// </summary>
    internal static Func<Task<WatchVerdict>> WatchedBy(
        NpgsqlDataSource postgres, string serverName, DateTime start, DateTime end, ILogger? logger, CancellationToken cancellationToken,
        params string[] collectors) =>
        async () =>
        {
            WatchVerdict? best = null;
            foreach (var collector in collectors)
            {
                var verdict = await CollectorWatchReader.JudgeAsync(
                    postgres, null, serverName, collector, start, end,
                    onFailure: ex => logger?.LogWarning(ex, "The watched range of {Collector} could not be read.", collector),
                    cancellationToken: cancellationToken);
                best = best is null ? verdict : WatchVerdict.Either(best, verdict);
            }

            return best ?? WatchVerdict.Unknown;
        };

    /// <summary><see cref="WatchedBy"/> for the collector a probe source reads, or null when it has none (a rollup, the collection log).</summary>
    internal static Func<Task<WatchVerdict>>? WatchedBySource(
        NpgsqlDataSource postgres, DataWindowFloor.Source source, string serverName, DateTime start, DateTime end, ILogger? logger,
        CancellationToken cancellationToken) =>
        TestOnlyProbe is null && (source.LogCollectorName ?? source.CollectorName) is { } collector
            ? WatchedBy(postgres, serverName, start, end, logger, cancellationToken, collector.ToLowerInvariant())
            : null;

    /// <summary><see cref="WatchedBySource"/> for a collector table.</summary>
    internal static Func<Task<WatchVerdict>>? WatchedByTable(
        NpgsqlDataSource postgres, string table, string serverName, DateTime start, DateTime end, ILogger? logger,
        CancellationToken cancellationToken) =>
        DataWindowFloor.Source.TryForCollectorTable(table, out var source)
            ? WatchedBySource(postgres, source, serverName, start, end, logger, cancellationToken)
            : null;

    /// <summary>
    /// The earlier of two instants, a null (nothing to report) giving way to the other; null when both are. Lite's
    /// <c>LocalDataService.EarlierCoverageFloor</c>.
    /// </summary>
    internal static DateTime? Earlier(DateTime? first, DateTime? second) =>
        first is DateTime a && second is DateTime b ? (a <= b ? a : b) : first ?? second;

    /// <summary>
    /// The later of two instants, null giving way to the other. For two series (get_blocking_stats) the answer is only as complete
    /// as its least-covered one. Lite's <c>LocalDataService.LaterCoverageFloor</c>.
    /// </summary>
    internal static DateTime? Later(DateTime? first, DateTime? second) =>
        first is DateTime a && second is DateTime b ? (a >= b ? a : b) : first ?? second;

    /// <summary>
    /// <see cref="ReadAsync"/> for an EVENT list (#4966). The probe reads <c>collection_time</c> but rows window on the event's own
    /// time, so a first collector run can show an event older than the floor. On a data answer the floor is the EARLIER of the probe's
    /// and <paramref name="oldestEventShown"/>. The comparison runs inside the probe delegate, so a skipped probe stays covered and a
    /// throwing probe still answers <see cref="McpWindowNotice.Unavailable"/>.
    /// </summary>
    internal static Task<McpWindowNotice> ReadEventAsync(
        Func<Task<DateTime?>> probe, DateTime? oldestEventShown, DateTime requestedStart, DateTime windowEnd, string table,
        bool emptyAnswer = false, ILogger? logger = null, Func<Task<WatchVerdict>>? watched = null, bool fleet = false, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(probe);
        return ReadAsync(
            async () => Earlier(await probe(), oldestEventShown),
            requestedStart, windowEnd, table, emptyAnswer: emptyAnswer, logger: logger, watched: watched, fleet: fleet, cancellationToken: cancellationToken);
    }

    /// <summary>
    /// <see cref="ReadEventAsync"/> for every length a page can be cut to for the response budget: element <c>n</c> is the notice
    /// for the first <c>n</c> events (element 0 unused). The probe is read once, and a failure is logged once, by the first length.
    /// </summary>
    internal static async Task<McpWindowNotice[]> ReadEventPrefixesAsync(
        Func<Task<DateTime?>> probe, IReadOnlyList<DateTime?> eventTimes, DateTime requestedStart, DateTime windowEnd, string table,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(probe);
        ArgumentNullException.ThrowIfNull(eventTimes);
        var coverage = new Lazy<Task<DateTime?>>(probe);
        var notices = new McpWindowNotice[eventTimes.Count + 1];
        DateTime? oldest = null;
        var probeFailed = false;
        for (var shown = 1; shown <= eventTimes.Count; shown++)
        {
            oldest = Earlier(oldest, eventTimes[shown - 1]);
            notices[shown] = await ReadEventAsync(
                () => coverage.Value, oldest, requestedStart, windowEnd, table, logger: probeFailed ? null : logger, cancellationToken: cancellationToken);
            probeFailed = probeFailed || notices[shown].IsUnavailable;
        }

        return notices;
    }

    /// <summary>
    /// A payload already serialized with the three window-floor keys, without them: what a tool answers when its probe failed
    /// (<see cref="McpWindowNotice.IsUnavailable"/>). Only top-level keys are touched, and the order of the rest is kept.
    /// </summary>
    internal static string WithoutKeys(string json)
    {
        var node = JsonNode.Parse(json)!.AsObject();
        node.Remove("effective_start");
        node.Remove("window_truncated");
        node.Remove("truncation_note");
        node.Remove("effective_end");
        node.Remove("window_state");
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// A data answer already serialized by a payload builder shared with Lite (so it cannot take the notice as an argument), with the
    /// three keys appended at the top level. An <see cref="McpWindowNotice.IsUnavailable"/> notice leaves the payload as it was.
    /// </summary>
    internal static string Attach(string json, McpWindowNotice notice)
    {
        if (notice.IsUnavailable)
        {
            return json;
        }

        var node = JsonNode.Parse(json)!.AsObject();
        node["effective_start"] = notice.EffectiveStart;
        node["window_truncated"] = notice.WindowTruncated;
        node["truncation_note"] = notice.TruncationNote;
        if (notice.WindowState is { } state)
        {
            node["effective_end"] = notice.EffectiveEnd;
            node["window_state"] = state;
        }

        KeepTrailingKeysLast(node);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #12948: an empty <paramref name="answer"/> with the sentence of a <paramref name="verdict"/> that is not an all-clear at the end of its
    /// <c>message</c>, and that verdict's window keys in <c>hints</c>. An all-clear returns the answer as it was. A range of which
    /// nothing was watched or held gets the sentence alone (#13036). Lite's twin is <c>McpQueryTools.WithWatchSentence</c>.
    /// </summary>
    internal static string WithWatchSentence(string answer, WatchVerdict verdict, DateTime windowEnd)
    {
        if (verdict.IsAllClear || JsonNode.Parse(answer) is not JsonObject node)
        {
            return answer;
        }

        var notice = default(McpWindowNotice).Judged(verdict, windowEnd);
        node["message"] = string.IsNullOrEmpty(notice.EffectiveStart) ? verdict.Sentence : $"{node["message"]?.GetValue<string>().TrimEnd()} {verdict.Sentence}".TrimStart();
        node["hints"] = (JsonNode)AttachToHints(node["hints"] as JsonObject ?? new JsonObject(), notice);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// Two notes under one <c>truncation_note</c> key: a payload whose own note says another cut (get_analysis_findings' read cap) keeps it,
    /// and the window-floor sentence follows. Either alone when the other is null.
    /// </summary>
    internal static string? JoinNotes(string? own, string? floorNote) =>
        own is null ? floorNote : floorNote is null ? own : own + " " + floorNote;

    /// <summary>
    /// A hints payload a tool already built (not a bare notice), with the three window-floor keys added at its top level. A notice from a failed
    /// probe leaves the payload as it was (<see cref="McpWindowNotice.IsUnavailable"/>).
    /// </summary>
    internal static object AttachToHints(object payload, McpWindowNotice notice)
    {
        if (notice.IsUnavailable)
        {
            return payload;
        }

        var node = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        node["effective_start"] = notice.EffectiveStart;
        node["window_truncated"] = notice.WindowTruncated;
        node["truncation_note"] = notice.TruncationNote;
        if (notice.WindowState is { } state)
        {
            node["effective_end"] = notice.EffectiveEnd;
            node["window_state"] = state;
        }

        KeepTrailingKeysLast(node);
        return node;
    }

    /// <summary>
    /// Keys a payload promises as its LAST (the trend tools' <c>discontinuities</c> #6334, the analysis tools' <c>collection_caveats</c>
    /// #3691). The notice keys are appended after them, so each present one moves back to the end in its original order.
    /// </summary>
    internal static void KeepTrailingKeysLast(JsonObject node)
    {
        var trailing = node.Where(p => Array.IndexOf(TrailingKeys, p.Key) >= 0).Select(p => p.Key).ToList();
        foreach (var key in trailing)
        {
            var value = node[key];
            node.Remove(key);
            node[key] = value;
        }
    }

    /// <summary>The keys a payload ends on when it has them.</summary>
    private static readonly string[] TrailingKeys = [BaselineDiscontinuities.PayloadKey, "collection_caveats"];

    /// <summary>The table <paramref name="read"/> is named after in a notice: the one the web lists for it.</summary>
    internal static string TableFor(string read) => WebDataStartNote.TableByRead[read];

    /// <summary>
    /// The coverage probe source of <paramref name="read"/>: the one the WEB probes (<see cref="WebDataStartNote.TryGetReadSource"/>),
    /// so a tool and its web page never name different starts (#4966).
    /// </summary>
    internal static DataWindowFloor.Source SourceFor(string read) =>
        WebDataStartNote.TryGetReadSource(read, out var source) ? source : DataWindowFloor.Source.ForCollectorTable(TableFor(read));

    /// <summary>
    /// <see cref="ReadAsync"/> for one tool over [<paramref name="requestedStart"/>, <paramref name="windowEnd"/>], on
    /// <see cref="SourceFor"/>, naming <see cref="TableFor"/> in the notice.
    /// </summary>
    internal static async Task<McpWindowNotice> ReadForToolAsync(
        NpgsqlDataSource postgres, string tool, string serverName, DateTime requestedStart, DateTime windowEnd,
        bool emptyAnswer, ILogger? logger, CancellationToken cancellationToken) =>
        (await ReadForToolWithKeptStartAsync(postgres, tool, serverName, requestedStart, windowEnd, emptyAnswer, logger, cancellationToken)).Notice;

    /// <summary>
    /// #12933: <see cref="ReadForToolAsync"/> for a tool that also counts its collector's captures. The collection log outlives the rows,
    /// so when the kept rows start inside the window, <c>CapturesAfter</c> is the exclusive start for a count over the kept part.
    /// It is the window's end when no run in the kept part was good (#14583). Null: count the whole window.
    /// </summary>
    internal static async Task<(McpWindowNotice Notice, DateTime? CapturesAfter)> ReadForToolWithKeptStartAsync(
        NpgsqlDataSource postgres, string tool, string serverName, DateTime requestedStart, DateTime windowEnd,
        bool emptyAnswer, ILogger? logger, CancellationToken cancellationToken)
    {
        /* TableFor throws on a tool in neither map; that must cost only the notice, never the answer. */
        string table;
        try
        {
            table = TableFor(tool);
        }
        catch (KeyNotFoundException ex)
        {
            logger?.LogWarning(ex, "No window-notice table is listed for {Tool}; the answer goes without its window-floor notice.", tool);
            return (McpWindowNotice.Unavailable, null);
        }

        DateTime? keptFrom = null;
        var probed = false;
        var notice = await ReadAsync(
            async () =>
            {
                keptFrom = await Probe(postgres, SourceFor(tool), serverName, requestedStart, windowEnd, cancellationToken);
                probed = true;
                return keptFrom;
            },
            requestedStart, windowEnd, table, emptyAnswer: emptyAnswer, logger: logger, cancellationToken: cancellationToken,
            watched: WatchedBySource(postgres, SourceFor(tool), serverName, requestedStart, windowEnd, logger, cancellationToken));
        if (probed && keptFrom is null)
        {
            return (notice, windowEnd);
        }

        /* One microsecond back keeps the capture at that instant in a count whose start is exclusive. */
        return (notice, keptFrom > requestedStart ? keptFrom.Value.AddTicks(-TimeSpan.TicksPerMicrosecond) : null);
    }

    /// <summary>#12933: true when no part of the window is kept, so nothing found in it is no all-clear. A judge that could not read
    /// (#12948, <c>unknown</c>) does not show that the rows are gone.</summary>
    internal static bool HoldsNothing(McpWindowNotice notice) => notice is { WindowTruncated: true, EffectiveStart: null, WindowState: not "unknown" };

    /// <summary>#12933: the finding for a window whose rows are gone while its captures are still logged.</summary>
    internal static string NotHeldFinding(string rowsName, string unknown, long captures, string? sawAny = null) =>
        $"The store no longer holds the {rowsName} rows of this window, so {unknown}. The collection log counts "
        + $"{CountText.Plural(captures, "successful capture")} in it{(sawAny == null ? "" : ", and " + sawAny)}.";

    /// <summary>
    /// #12963: the "not held" finding of an empty answer when the collector stored rows in the window and the store keeps none of
    /// it, else null. <paramref name="readNotice"/> is asked only when the log shows such runs, so a server that never had rows
    /// keeps the caller's own answer. A run logged without a row count may have stored some. A caller that already read
    /// the run facts of the same window passes them as <paramref name="facts"/>, and the log is not read again.
    /// <para>The notice says <c>not_held</c>, so <see cref="McpHelpers.WatchedStatus"/> makes the answer <c>unavailable</c> (#12948).
    /// Return the answer without <see cref="DarlingServerOfflineNote"/>: it holds for an offline server too, and the offline
    /// sentence for an empty answer says that nothing was recorded.</para>
    /// </summary>
    internal static async Task<(string Finding, McpWindowNotice Notice)?> NotHeldAsync(
        NpgsqlDataSource postgres, int serverId, string collector, DateTime start, DateTime end,
        Func<Task<McpWindowNotice>> readNotice, string rowsName, string unknown, CancellationToken cancellationToken, CollectorRunFacts? facts = null)
    {
        long? runs = facts is null
            ? await ReadRunsWithRowsAsync(postgres, serverId, collector, start, end, cancellationToken)
            : facts.RowsCollectedInWindow == 0 ? null : facts.SuccessfulRunsInWindow;
        if (runs is not > 0)
        {
            return null;
        }

        var notice = await readNotice();
        return HoldsNothing(notice)
            ? (NotHeldFinding(rowsName, unknown, runs.Value), notice with { WindowState = "not_held" })
            : null;
    }

    private static async Task<long?> ReadRunsWithRowsAsync(
        NpgsqlDataSource postgres, int serverId, string collector, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(CollectorOutcomeStatements.RunsOfAWindowWithRowsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collector });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) as long?;
    }

    /// <summary>#12963: <see cref="NotHeldAsync"/> as a tool's whole <c>unavailable</c> answer with the window keys under <c>hints</c>, or null.</summary>
    internal static async Task<string?> NotHeldStatusAsync(
        NpgsqlDataSource postgres, string tool, (int ServerId, string ServerName, string DisplayName) resolved, string collector, DateTime start, DateTime end,
        string rowsName, string unknown, ILogger? logger, CancellationToken cancellationToken, CollectorRunFacts? facts = null)
    {
        var notHeld = await NotHeldAsync(
            postgres, resolved.ServerId, collector, start, end,
            () => ReadForToolAsync(postgres, tool, resolved.ServerName, start, end, emptyAnswer: true, logger, cancellationToken),
            rowsName, unknown, cancellationToken, facts);
        return notHeld is { } found ? McpHelpers.Status("unavailable", found.Finding, found.Notice.AsHints()) : null;
    }

    /// <summary>
    /// #8074: <see cref="ReadForToolAsync"/> for a tool whose source depends on the target: it probes <paramref name="collectorTable"/>
    /// instead of the read's listed source (the wait trend's engine counters).
    /// </summary>
    internal static Task<McpWindowNotice> ReadForCollectorTableAsync(
        NpgsqlDataSource postgres, string collectorTable, string serverName, DateTime requestedStart, DateTime windowEnd,
        bool emptyAnswer, ILogger? logger, CancellationToken cancellationToken) =>
        ReadAsync(
            () => Probe(postgres, DataWindowFloor.Source.ForCollectorTable(collectorTable), serverName, requestedStart, windowEnd, cancellationToken),
            requestedStart, windowEnd, collectorTable, emptyAnswer: emptyAnswer, logger: logger, cancellationToken: cancellationToken,
            watched: WatchedByTable(postgres, collectorTable, serverName, requestedStart, windowEnd, logger, cancellationToken));

    /// <summary>A data answer already serialized: without the three window-floor keys when the probe failed, else as is.</summary>
    internal static string Finish(string json, McpWindowNotice notice) =>
        notice.IsUnavailable ? WithoutKeys(json) : json;

    /// <summary>
    /// An empty answer written with <c>hints = notice.AsHints()</c>, without the <c>hints</c> key when the probe failed (a null
    /// there would otherwise be written as <c>"hints":null</c>).
    /// </summary>
    internal static string FinishEmpty(string json, McpWindowNotice notice)
    {
        if (!notice.IsUnavailable)
        {
            return json;
        }

        var node = JsonNode.Parse(json)!.AsObject();
        node.Remove("hints");
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #7167: <see cref="FinishEmpty"/>, then <see cref="DarlingServerOfflineNote.EmptyAsync"/>: an empty answer for a server with no
    /// recent SUCCESS collector run comes back <c>unavailable</c> with the offline sentence first.
    /// <paramref name="windowEndUtc"/> is the read's anchor (its <c>as_of</c>, or now).
    /// </summary>
    internal static async Task<string> FinishEmptyAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, DateTime windowEndUtc, string json, McpWindowNotice notice,
        CancellationToken cancellationToken, DateTime? windowStartUtc = null) =>
        await DarlingServerOfflineNote.EmptyAsync(postgres, serverId, displayName, windowEndUtc, FinishEmpty(json, notice), cancellationToken, windowStartUtc);

    /// <summary>A test's stand-in for the coverage probe, per async flow (null: the store is asked).</summary>
    private static readonly AsyncLocal<Func<Task<DateTime?>>?> s_testOnlyProbe = new();

    /// <summary>Test seam: while set, <see cref="Probe(NpgsqlDataSource, DataWindowFloor.Source, string, DateTime, DateTime, CancellationToken)"/> runs this instead of the store read.</summary>
    internal static Func<Task<DateTime?>>? TestOnlyProbe
    {
        get => s_testOnlyProbe.Value;
        set => s_testOnlyProbe.Value = value;
    }

    /// <summary>The coverage probe for one collector table and one server over [<paramref name="start"/>, <paramref name="end"/>].</summary>
    internal static Task<DateTime?> Probe(
        NpgsqlDataSource postgres, string table, string serverName, DateTime start, DateTime end, CancellationToken cancellationToken) =>
        Probe(postgres, DataWindowFloor.Source.ForCollectorTable(table), serverName, start, end, cancellationToken);

    /// <summary>The coverage probe over a source the caller built (the collection log, one collector's runs, a stitched read).</summary>
    internal static Task<DateTime?> Probe(
        NpgsqlDataSource postgres, DataWindowFloor.Source source, string serverName, DateTime start, DateTime end, CancellationToken cancellationToken) =>
        Probe(postgres, [source], serverName, start, end, cancellationToken);

    /// <summary>
    /// The fleet form of the coverage probe (#7010): with <paramref name="serverNames"/> null, the earliest coverage start among every
    /// registered server, for a read that is the store's own (alert history, the tag roll-up). Else among the servers named.
    /// </summary>
    internal static Task<DateTime?> ProbeScoped(
        NpgsqlDataSource postgres, IReadOnlyList<DataWindowFloor.Source> sources, IReadOnlyList<string>? serverNames, DateTime start, DateTime end,
        CancellationToken cancellationToken)
    {
        var stub = TestOnlyProbe;
        if (stub != null)
        {
            return stub();
        }

        return DataWindowFloor.GetAsync(postgres, sources, serverNames, start, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
    }

    /// <summary>
    /// The coverage probe over several sources a page is fed by (get_blocking's XE reports and DMV snapshots, #4966):
    /// <see cref="DataWindowFloor.GetAsync"/> answers the EARLIEST of them in one read.
    /// </summary>
    internal static Task<DateTime?> Probe(
        NpgsqlDataSource postgres, IReadOnlyList<DataWindowFloor.Source> sources, string serverName, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        var stub = TestOnlyProbe;
        if (stub != null)
        {
            return stub();
        }

        return DataWindowFloor.GetAsync(postgres, sources, [serverName], start, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
    }
}
