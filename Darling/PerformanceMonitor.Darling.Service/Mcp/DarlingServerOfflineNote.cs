/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #6130: the first sentence of an <c>unavailable</c> answer from a server with no recent collection, which outranks the
/// usual check-the-collector advice.
/// <para>One rule, shared with every headline surface: a server is offline when
/// <see cref="DarlingMcpDataTools.FreshnessStatus"/> says <c>Offline</c> for its newest SUCCESS collector run (#7167, #8464,
/// <see cref="FreshnessSql"/>), and Lite's <c>GetLastSuccessfulCollectionAsync</c> is the same rule. The exception is
/// <c>get_collection_health</c>'s <c>server_connection</c> and the stored failed-connect flag
/// (<see cref="ConnectDownSinceSql.Healed"/>): there any collector row proves the connect worked.</para>
/// </summary>
internal static class DarlingServerOfflineNote
{
    /// <summary>The probe for one server: its registration instant and its newest SUCCESS collector run
    /// (<see cref="CollectionRunSql.SuccessfulCollectorRun"/>), the row every "last collected" surface reads.</summary>
    internal const string FreshnessSql = $"""
        SELECT
            s.created_date,
            latest.collection_time AS last_collection,
            {CollectionAttemptSql.Attempted} AS attempted
        FROM servers s
        LEFT JOIN LATERAL
        (
            SELECT cl.collection_time
            FROM v_collection_log cl
            WHERE cl.server_id = s.server_id
            AND   {CollectionRunSql.SuccessfulCollectorRun}
            ORDER BY cl.collection_time DESC
            LIMIT 1
        ) AS latest ON TRUE
        WHERE s.server_id = $1
        """;

    /// <summary>
    /// The sentence that opens an <c>unavailable</c> answer for a server that is offline by the SUCCESS-run rule, or null when it is not offline
    /// or the read fails: a diagnostic on a path that already found nothing must not turn that into an error.
    /// </summary>
    internal static async Task<string?> LeadAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, DateTime nowUtc, CancellationToken cancellationToken,
        DateTime? windowEndUtc = null) =>
        (await LeadWithNewestAsync(postgres, serverId, displayName, nowUtc, windowEndUtc, cancellationToken)).Lead;

    /// <summary><see cref="LeadAsync"/>, with the newest SUCCESS collection it judged by (#7724), so a caller can say what was collected.</summary>
    private static async Task<(string? Lead, DateTime? Newest)> LeadWithNewestAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, DateTime nowUtc, DateTime? windowEndUtc,
        CancellationToken cancellationToken)
    {
        if (await ReadFreshnessAsync(postgres, serverId, cancellationToken) is not var (registered, last, attempted))
        {
            return (null, null);
        }

        /* #6155: a window that ends at or before the newest collection lies inside collected history, so an empty read there is a true
           negative even though the server has gone quiet since. Only a window that reaches into the silence is missing data. */
        if (windowEndUtc is { } windowEnd && last is { } newest && windowEnd <= newest)
        {
            return (null, last);
        }

        /* #7590: a failed connect stored by the window's end is Offline whatever the collection age, and the note says so instead of the age. */
        var (connectDownSince, lastConnectError) = await ReadConnectDownAsync(postgres, serverId, cancellationToken);
        /* #14514: a connect that first failed after the window's end says nothing about the window, so the collection age at that end decides. */
        if (connectDownSince > windowEndUtc)
        {
            (connectDownSince, lastConnectError) = (null, null);
        }

        return (LeadFor(displayName, last, registered, nowUtc, connectDownSince, lastConnectError, attempted), last);
    }

    /// <summary>The registry's failed-connect state for one server (#7590): since when and the last error, or nulls while the last connect succeeded,
    /// when a collector row newer than the flag has proved a later connect worked (<see cref="ConnectDownSinceSql.Healed"/>, #8464), or when the
    /// read fails (a diagnostic never turns a finding into an error).</summary>
    internal static async Task<(DateTime? Since, string? Error)> ReadConnectDownAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand("SELECT " + ConnectDownSinceSql.Healed + ", s.last_connect_error FROM servers s WHERE s.server_id = $1");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0)
                ? (reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1))
                : (null, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (null, null);
        }
    }

    /// <summary>
    /// The <see cref="FreshnessSql"/> probe for one server: its registration instant and its newest SUCCESS collector run. Null when the
    /// server is not registered or the read fails, so a caller's diagnostic never turns a finding into an error.
    /// </summary>
    internal static async Task<(DateTime? Registered, DateTime? Last, bool Attempted)?> ReadFreshnessAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(FreshnessSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            return (reader.IsDBNull(0) ? null : reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.GetBoolean(2));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>The pure half of <see cref="LeadAsync"/>, over an already-read freshness probe.</summary>
    internal static string? LeadFor(
        string displayName, DateTime? lastCollectionUtc, DateTime? registeredAtUtc, DateTime nowUtc,
        DateTime? connectDownSinceUtc = null, string? lastConnectError = null, bool attempted = false)
    {
        connectDownSinceUtc = ServerHealthClassifier.EffectiveConnectDownSince(lastCollectionUtc, connectDownSinceUtc);
        if (DarlingMcpDataTools.FreshnessStatus(lastCollectionUtc, registeredAtUtc, nowUtc, connectDownSinceUtc, attempted) != "Offline")
        {
            return null;
        }

        if (connectDownSinceUtc is { } downSince)
        {
            return $"{displayName} is offline: the service cannot connect to it. "
                + ServerHealthClassifier.UnreachableReason(downSince, lastConnectError).TrimEnd('.')
                + ". Nothing is arriving to read, whatever the collectors would otherwise report.";
        }

        if (lastCollectionUtc is { } last)
        {
            return $"{displayName} is offline: the store has had no successful collection from it since "
                + $"{last.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)} UTC, "
                + "so nothing is arriving to read, whatever the collectors would otherwise report.";
        }

        /* #8464: a server the collectors have reached and been refused by on every attempt is told from one whose history retention
           dropped, so the sentence sends the reader to the collectors' errors (get_collection_health) and not to retention. */
        return attempted
            ? $"{displayName} is offline: its collectors run and every collection fails, so the store holds no successful collection "
                + "from it and nothing is arriving to read; get_collection_health names the failing collectors and their errors."
            : $"{displayName} is offline: the store holds no successful collection from it within its retained history, "
                + "so nothing is arriving to read, whatever the collectors would otherwise report.";
    }

    /// <summary>When a server was added, for a range that ends before that and holds no run of it (#13734). A server removed and added again
    /// can have runs from before. $1 server_id, $2/$3 range.</summary>
    internal const string AddedAfterRangeSql = $"""
        SELECT s.created_date
        FROM collect.servers AS s
        WHERE s.server_id = $1
        AND   s.created_date >= $3
        AND   NOT EXISTS
        (
            SELECT 1
            FROM collect.collection_log AS c
            WHERE c.server_id = $1
            AND   c.collection_time > $2
            AND   c.collection_time <= $3
            AND   {CollectionCycleRow.NotCycleRowSql}
        )
        """;

    /// <summary>
    /// #13734: the <c>unavailable</c> answer for a range that ends before the server was added, in the words and hints the web page gives it
    /// (<see cref="WebDataStartNote"/>). Null when it was added earlier, the time is not known or the read failed: the caller keeps its own answer.
    /// </summary>
    internal static async Task<string?> AddedAfterRangeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, object? hints, CancellationToken cancellationToken)
    {
        DateTime added;
        try
        {
            await using var command = postgres.CreateCommand(AddedAfterRangeSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            DarlingMcpReadParameters.AddTimestamp(command, startUtc);
            DarlingMcpReadParameters.AddTimestamp(command, endUtc);
            if (await command.ExecuteScalarAsync(cancellationToken) is not DateTime found)
            {
                return null;
            }

            added = found;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        var line = WatchedRange.AddedAfterRange(added.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC");
        var all = JsonSerializer.SerializeToNode(hints, McpHelpers.JsonOptions) as JsonObject ?? new JsonObject();
        all["effective_start"] = null;
        all["effective_end"] = null;
        all["window_truncated"] = true;
        all["window_state"] = "not_watched";
        all["truncation_note"] = line;
        all[WebDataStartNote.RangeLineHint] = line;
        return McpHelpers.Status("unavailable", line, all);
    }

    /// <summary>
    /// #13756: <paramref name="answer"/>, or <see cref="AddedAfterRangeAsync"/>'s answer in its place when it says nothing was watched
    /// (<c>unavailable</c>, or <c>empty</c> with <c>window_state</c> <c>not_watched</c>) and the range ends before the server was added.
    /// The answer's hints and its other keys stay. Window keys it holds beside <c>status</c> are made to agree with the ones under <c>hints</c>.
    /// </summary>
    internal static async Task<string> OrAddedAfterRangeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string answer, CancellationToken cancellationToken)
    {
        JsonObject? node;
        try
        {
            node = JsonNode.Parse(answer) as JsonObject;
        }
        catch (JsonException)
        {
            return answer;
        }

        if (node is null)
        {
            return answer;
        }

        /* An empty answer without that state can be true: a first run reads back over a range from before the server was added (#13314). */
        var hints = node["hints"] as JsonObject;
        var status = WordOf(node, "status");
        var nothingWatched = status == "unavailable"
            || (status == "empty" && (WordOf(hints, "window_state") ?? WordOf(node, "window_state")) == "not_watched");
        if (!nothingWatched
            || await AddedAfterRangeAsync(postgres, serverId, startUtc, endUtc, hints, cancellationToken) is not { } added
            || JsonNode.Parse(added) is not JsonObject result)
        {
            return answer;
        }

        var windowKeysOnTop = node.ContainsKey("window_truncated");
        foreach (var (key, value) in node)
        {
            if (key is not ("status" or "message" or "hints"))
            {
                result[key] = value?.DeepClone();
            }
        }

        if (windowKeysOnTop)
        {
            foreach (var key in new[] { "effective_start", "effective_end", "window_truncated", "window_state", "truncation_note" })
            {
                result[key] = result["hints"]![key]?.DeepClone();
            }
        }

        return result.ToJsonString(McpHelpers.JsonOptions);
    }

    private static string? WordOf(JsonObject? node, string key) =>
        node?[key] is JsonValue value && value.TryGetValue<string>(out var word) ? word : null;

    /// <summary>
    /// <c>McpHelpers.Status("unavailable", message, hints)</c>, with <see cref="LeadAsync"/>'s sentence in front of the message when
    /// the server is offline.
    /// </summary>
    internal static Task<string> UnavailableAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, string message, object? hints, CancellationToken cancellationToken) =>
        WithLeadAsync(McpHelpers.Status("unavailable", message, hints), postgres, serverId, displayName, cancellationToken);

    /// <summary><see cref="UnavailableAsync(NpgsqlDataSource, int, string, string, object, CancellationToken)"/> for an answer with no hints.</summary>
    internal static Task<string> UnavailableAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, string message, CancellationToken cancellationToken) =>
        UnavailableAsync(postgres, serverId, displayName, message, null, cancellationToken);

    /// <summary>
    /// #6155: turns an <c>empty</c> <paramref name="answer"/> for an offline server into an <c>unavailable</c> one opening with
    /// <see cref="LeadAsync"/>'s sentence, because an all-clear built from missing data is not a true negative.
    /// With <paramref name="windowStartUtc"/> and a collection inside the window (#7724) it is
    /// <see cref="McpHelpers.OfflineEmptyAnswer"/>'s answer instead. Any other answer, a server that is not offline, and a window
    /// ending at or before the newest collection come back unchanged. But with <paramref name="snapshotCollector"/> and
    /// <paramref name="windowStartUtc"/> (#9339), an <c>empty</c> answer for a server that is not offline gains
    /// <see cref="CollectionGapNote"/> when the window holds skipped slots or that collector's failed runs.
    /// With <paramref name="windowStartUtc"/>, a range that ends before the server was added gets <see cref="OrAddedAfterRangeAsync"/>'s answer first.
    /// </summary>
    internal static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, DateTime windowEndUtc, string answer, CancellationToken cancellationToken,
        DateTime? windowStartUtc = null, string? snapshotCollector = null)
    {
        if (windowStartUtc is { } rangeStart)
        {
            answer = await OrAddedAfterRangeAsync(postgres, serverId, rangeStart, windowEndUtc, answer, cancellationToken);
        }

        if (!IsEmptyAnswer(answer))
        {
            return answer;
        }

        /* The caller's window end is the read's anchor (as_of, or now for a live read), so offline is judged as of it, not as of the
           clock: an as_of read of a past window must not answer as the server is today. */
        var (lead, newest) = await LeadWithNewestAsync(postgres, serverId, displayName, windowEndUtc, windowEndUtc, cancellationToken);
        if (lead is null)
        {
            /* #9339: a server that is online now can still have skipped or failed collection inside the window (a THREADPOOL episode
               starves the collector's own connection). A snapshot read that passes its collector says so, with the count and the span,
               so an empty answer does not read as "nothing was waiting". */
            if (snapshotCollector is not null && windowStartUtc is { } start)
            {
                var gaps = await DarlingCollectionGapReader.ReadAsync(postgres, serverId, snapshotCollector, start, windowEndUtc, cancellationToken);
                /* #12948: a run that is missing leaves no failed row to count, so the watched-range rule speaks too.
                   #13036: it can replace the message, so the counted gaps go on after it. */
                var watched = await CollectorWatchReader.JudgeAsync(postgres, serverId, null, snapshotCollector, start, windowEndUtc, cancellationToken: cancellationToken);
                return McpHelpers.WatchedStatus(CollectionGapNote.Apply(DarlingMcpWindowNotice.WithWatchSentence(answer, watched, windowEndUtc), snapshotCollector, gaps));
            }

            return McpHelpers.WatchedStatus(answer);
        }

        /* #7724: the window holds a collection (the server went quiet partway through it), so say what was collected through, not that nothing is known.
           A caller that does not pass its window start keeps the offline sentence. */
        /* #13030: the newest collection can be another collector's, so the verdict the replaced answer carries on its own one is kept. */
        var (unwatched, watchedTo) = McpHelpers.WatchOfAnswer(answer);
        if (unwatched is null && watchedTo is null && snapshotCollector is not null && windowStartUtc is { } from && newest >= from && newest < windowEndUtc)
        {
            var verdict = await CollectorWatchReader.JudgeAsync(postgres, serverId, null, snapshotCollector, from, windowEndUtc, cancellationToken: cancellationToken);
            var notice = default(McpWindowNotice).Judged(verdict, windowEndUtc);
            (unwatched, watchedTo) = McpHelpers.WatchOf(notice.WindowState, notice.TruncationNote, notice.EffectiveEnd);
        }

        return McpHelpers.OfflineEmptyAnswer(lead, newest, windowEndUtc, windowStartUtc, OfflineInsteadOfEmpty(lead), unwatched, watchedTo)
            ?? McpHelpers.WatchedStatus(answer);
    }

    /// <summary>
    /// #13180: for an <c>empty</c> answer that names what the window recorded, where <see cref="EmptyAsync"/>'s "nothing was recorded" would be false:
    /// the sentence on what is not known after the newest collection, and that collection. Both null unless the server is offline as of the window end.
    /// </summary>
    internal static async Task<(string? Sentence, DateTime? Newest)> NothingAfterAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        var (lead, newest) = await LeadWithNewestAsync(postgres, serverId, displayName, windowEndUtc, windowEndUtc, cancellationToken);
        return lead is null || newest is not { } at
            ? (lead, null)
            : ($"The server is offline, and nothing after its last collection at {at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)} UTC is known.", newest);
    }

    /// <summary>
    /// #7459: <see cref="EmptyAsync"/> for a read whose own answer to a window nobody looked at is already <c>unavailable</c>. On an offline server the
    /// reason is known, so the offline answer replaces it whichever of the two words the read chose. Judged as of the window end, so a window inside
    /// collected history keeps the read's own answer.
    /// </summary>
    internal static async Task<string> UnavailableOrEmptyAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, DateTime windowEndUtc, string answer, CancellationToken cancellationToken)
    {
        var lead = await LeadAsync(postgres, serverId, displayName, windowEndUtc, cancellationToken, windowEndUtc);
        return lead is null ? McpHelpers.WatchedStatus(answer) : OfflineInsteadOfEmpty(lead);
    }

    /// <summary>The <c>unavailable</c> answer that replaces an offline server's empty read.</summary>
    /* The hint tells the web page that the reason holds for every panel of the read, not for one collector's (#13143). */
    internal static string OfflineInsteadOfEmpty(string lead) =>
        McpHelpers.Status("unavailable", lead + " An empty result here is missing data, not a finding.", new { server_offline = true });

    /// <summary>
    /// #14514: what <see cref="DarlingOfflineAnswerFilter"/> puts in place of a one-server read's <c>empty</c> or <c>unavailable</c>
    /// <paramref name="answer"/>: <see cref="EmptyAsync"/>'s offline answer with the read's own hints and other keys kept, and
    /// <c>server_offline</c> in <c>hints</c>. An answer that already has the sentence only gains that hint. Null leaves the answer as it is.
    /// </summary>
    internal static async Task<JsonObject?> OfflineAnswerAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, JsonObject answer, DateTime? windowStartUtc, DateTime windowEndUtc,
        CancellationToken cancellationToken)
    {
        var message = WordOf(answer, "message") ?? string.Empty;
        if (!message.Contains($"{displayName} is offline: ", StringComparison.Ordinal))
        {
            var (lead, newest) = await LeadWithNewestAsync(postgres, serverId, displayName, windowEndUtc, windowEndUtc, cancellationToken);
            if (lead is null)
            {
                return null;
            }

            var partWatched = WordOf(answer, "status") == "empty" ? windowStartUtc : null;
            var (unwatched, watchedTo) = McpHelpers.WatchOfAnswer(answer.ToJsonString(McpHelpers.JsonOptions));
            if (McpHelpers.OfflineEmptyAnswer(lead, newest, windowEndUtc, partWatched, OfflineInsteadOfEmpty(lead), unwatched, watchedTo) is not { } offline
                || JsonNode.Parse(offline) is not JsonObject replacement)
            {
                return null;
            }

            foreach (var (key, value) in replacement)
            {
                if (key != "hints")
                {
                    answer[key] = value?.DeepClone();
                }
            }
        }
        else if (WordOf(answer, "status") != "unavailable")
        {
            return null;
        }

        if (answer["hints"] is not JsonObject hints)
        {
            answer["hints"] = hints = new JsonObject();
        }

        hints["server_offline"] = true;
        return answer;
    }

    /// <summary>True when <paramref name="answer"/> is a JSON object whose <c>status</c> is <c>empty</c>.</summary>
    internal static bool IsEmptyAnswer(string answer)
    {
        try
        {
            return JsonNode.Parse(answer) is JsonObject node
                && node["status"] is JsonValue status && status.TryGetValue<string>(out var word) && word == "empty";
        }
        catch (System.Text.Json.JsonException)
        {
            return false;
        }
    }

    /// <summary>
    /// <paramref name="answer"/>, when it is an <c>unavailable</c> envelope for an offline server, with <see cref="LeadAsync"/>'s sentence in front of its <c>message</c>.
    /// Any other answer, and any answer for a server that is not offline, comes back unchanged.
    /// With <paramref name="windowEndUtc"/> (#7724) offline is judged as of the window end, so an as_of read inside collected history keeps its own answer. Without it, as of now.
    /// </summary>
    internal static async Task<string> WithLeadAsync(
        string answer, NpgsqlDataSource postgres, int serverId, string displayName, CancellationToken cancellationToken,
        DateTime? windowEndUtc = null)
    {
        JsonObject? node;
        try
        {
            node = JsonNode.Parse(answer) as JsonObject;
        }
        catch (System.Text.Json.JsonException)
        {
            return answer;
        }

        if (node is null
            || node["status"] is not JsonValue status || !status.TryGetValue<string>(out var word) || word != "unavailable"
            || node["message"] is not JsonValue message || !message.TryGetValue<string>(out var text))
        {
            return answer;
        }

        var lead = await LeadAsync(postgres, serverId, displayName, windowEndUtc ?? DateTime.UtcNow, cancellationToken, windowEndUtc);
        if (lead is null)
        {
            return answer;
        }

        node["message"] = lead + " " + text;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }
}
