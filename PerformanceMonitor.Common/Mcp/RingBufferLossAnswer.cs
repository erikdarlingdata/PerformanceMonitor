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

namespace PerformanceMonitor.Common;

/// <summary>
/// #8146: how an MCP answer carries the ring-buffer loss of its window. A data answer gets a top-level <c>ring_buffer_loss</c> key,
/// an empty answer gets it inside <c>hints</c> beside the #4966 window keys, and a window that lost nothing gets no key (absent, never
/// null). Shared by Lite and Darling.
/// </summary>
public static class RingBufferLossAnswer
{
    public const string Key = "ring_buffer_loss";

    /// <summary>
    /// The clause an empty answer gives instead of its all-clear when the window lost events (REVIEW-TRAPS:39): collector runs that saw
    /// nothing prove nothing about events the ring buffer evicted before those runs read it. It follows "but ". Both apps use this text.
    /// </summary>
    private const string LostEventsClaim =
        "the ring buffer lost events before they were collected, so the window is incomplete and finding nothing does not mean nothing happened";

    /// <summary>The clause of a window whose loss could not be read (#14235). It follows "but ".</summary>
    private const string NotReadClaim =
        "whether events were lost could not be checked because that read failed, so the window may be incomplete and finding nothing does not mean nothing happened";

    /// <summary>
    /// The clause for <paramref name="loss"/>, which follows "but ". A window with only unknown runs counted no loss, so it says
    /// what those runs know: they met what looks like another capture session than the last good read (#13034). A run that read a cut-off
    /// ring buffer counted none either (#14176). The times are those runs' own.
    /// <paramref name="formatTime"/> writes a UTC instant in a screen's display zone. Null writes UTC, as the MCP texts do.
    /// </summary>
    public static string Claim(RingBufferLossNote.LossWindow loss, Func<DateTime, string>? formatTime = null)
    {
        formatTime ??= Stamp;
        if (loss.Evicted > 0 || loss.Dropped > 0)
        {
            return LostEventsClaim;
        }

        if (loss.IsOnlyNotRead)
        {
            return NotReadClaim;
        }

        const string causes = RingBufferLossNote.SessionChangeCauses + ", so events in between could not be counted and some may be missing";
        const string cutOff = "read a ring buffer that SQL Server cut off, so its newest events were hidden and some may be missing";
        var first = formatTime(loss.FirstLossUtc);
        var last = formatTime(loss.LastLossUtc);
        var when = first == last ? "at " + first : "between " + first + " and " + last;
        if (loss.TruncatedRuns > 0)
        {
            return loss.UnknownRuns > 0
                ? CountText.Plural(loss.UnknownRuns + loss.TruncatedRuns, "collector run") + " " + when + " could not account for every event: "
                    + CountText.Plural(loss.UnknownRuns, "run") + " found what looks like a different capture session than the good read before "
                    + RingBufferLossNote.SessionChangeCauses + ", and " + CountText.Plural(loss.TruncatedRuns, "run") + " " + cutOff
                : (loss.TruncatedRuns == 1 ? "the collector run " : CountText.Plural(loss.TruncatedRuns, "collector run") + " ") + when + " " + cutOff;
        }

        if (loss.UnknownRuns > 1)
        {
            return CountText.Plural(loss.UnknownRuns, "collector run") + " " + when + " each found what looks like a different capture session than the good read before " + causes;
        }

        var span = RingBufferLossNote.TryParse(loss.NewestNote, out var newest) && newest.WindowSeconds > 0
            ? ", " + RingBufferTruncationNote.FormatAge(newest.WindowSeconds) + " earlier"
            : "";
        return "the collector run at " + last + " found what looks like a different capture session than the last good read" + span + " " + causes;
    }

    /* With seconds and " UTC", the web page shows the time in the reader's own zone. */
    private static string Stamp(DateTime utc) => utc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC";

    /// <summary>An empty read's <paramref name="ownText"/> with the loss clause in place of its full stop (#13066).</summary>
    public static string EmptyText(string ownText, RingBufferLossNote.LossWindow loss, Func<DateTime, string>? formatTime = null) =>
        ownText.TrimEnd('.') + ", but " + Claim(loss, formatTime) + ".";

    /// <summary><see cref="Claim"/> as a sentence of its own.</summary>
    public static string ClaimSentence(RingBufferLossNote.LossWindow loss)
    {
        var claim = Claim(loss);
        return char.ToUpperInvariant(claim[0]) + claim[1..] + ".";
    }

    /// <summary>
    /// The note a database-filtered answer adds to its <c>ring_buffer_loss</c> (#8146): the XE session and its ring buffer are the
    /// server's, so the loss is counted over every database whatever the filter was. One text for Lite and Darling.
    /// </summary>
    public const string DatabaseFilterNote =
        "This answer is filtered by database, but the ring-buffer loss is not: the session's buffer holds events of every database, so these counts are for the whole session and the filter does not narrow them.";

    /// <summary>
    /// The serialized data answer with <c>ring_buffer_loss</c> appended at the top level, or the answer as is when nothing was lost.
    /// <paramref name="databaseFiltered"/> adds <see cref="DatabaseFilterNote"/> to the loss.
    /// </summary>
    public static string Attach(string json, RingBufferLossNote.LossWindow? loss, bool databaseFiltered = false)
    {
        if (loss is not { } window)
        {
            return json;
        }

        var node = JsonNode.Parse(json)!.AsObject();
        node[Key] = JsonSerializer.SerializeToNode(window.ToPayload(databaseFiltered), McpHelpers.JsonOptions);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The hints of an empty answer with <c>ring_buffer_loss</c> added. <paramref name="hints"/> is the window notice's hints
    /// (null when its probe failed); the loss stands on its own then. Returns <paramref name="hints"/> untouched when nothing was lost.
    /// </summary>
    public static object? WithLoss(object? hints, RingBufferLossNote.LossWindow? loss, bool databaseFiltered = false)
    {
        if (loss is not { } window)
        {
            return hints;
        }

        var node = hints is null
            ? new JsonObject()
            : JsonSerializer.SerializeToNode(hints, McpHelpers.JsonOptions)!.AsObject();
        node[Key] = JsonSerializer.SerializeToNode(window.ToPayload(databaseFiltered), McpHelpers.JsonOptions);
        return node;
    }

    /// <summary>
    /// The loss of two collectors read for one answer (get_blocking_stats reads the blocked-process reports and the deadlocks), summed:
    /// counts add, the span widens, and the note is the newer run's. A side whose read failed adds only
    /// <c>NotRead</c>. Null when neither lost anything.
    /// </summary>
    public static RingBufferLossNote.LossWindow? Combine(RingBufferLossNote.LossWindow? first, RingBufferLossNote.LossWindow? second)
    {
        if (first is not { } a)
        {
            return second;
        }

        if (second is not { } b)
        {
            return a;
        }

        if (a.IsOnlyNotRead)
        {
            return b with { NotRead = true };
        }

        if (b.IsOnlyNotRead)
        {
            return a with { NotRead = true };
        }

        var newer = b.LastLossUtc > a.LastLossUtc || (b.LastLossUtc == a.LastLossUtc && string.CompareOrdinal(b.NewestNote, a.NewestNote) > 0) ? b : a;
        return new RingBufferLossNote.LossWindow(
            a.Evicted + b.Evicted,
            a.Dropped + b.Dropped,
            a.UnknownRuns + b.UnknownRuns,
            a.FirstLossUtc < b.FirstLossUtc ? a.FirstLossUtc : b.FirstLossUtc,
            newer.LastLossUtc,
            newer.NewestNote)
        {
            TruncatedRuns = a.TruncatedRuns + b.TruncatedRuns,
            NotRead = a.NotRead || b.NotRead,
        };
    }

    /// <summary>
    /// An already-serialized status answer with <c>ring_buffer_loss</c> inside its <c>hints</c>. Only an <c>empty</c> answer (or an
    /// <c>unavailable</c> one that already carries hints) takes it. Lite writes its empty answers as strings, so this twins <see cref="WithLoss"/>.
    /// </summary>
    public static string AttachToHints(string answer, RingBufferLossNote.LossWindow? loss, bool databaseFiltered = false)
    {
        if (loss is not { } window || JsonNode.Parse(answer) is not JsonObject node)
        {
            return answer;
        }

        var status = node["status"] is JsonValue value && value.TryGetValue<string>(out var text) ? text : null;
        var hints = node["hints"] as JsonObject;
        if (status != "empty" && !(status == "unavailable" && hints is not null))
        {
            return answer;
        }

        hints ??= new JsonObject();
        node["hints"] = hints;
        hints[Key] = JsonSerializer.SerializeToNode(window.ToPayload(databaseFiltered), McpHelpers.JsonOptions);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// <see cref="AttachToHints"/> for an event read, whose message says the loss too (#13034): in place of the period of
    /// <paramref name="quiet"/>, the read's plain sentence, or after a message that already says why the window is no all-clear.
    /// </summary>
    public static string AttachToEvents(string answer, string quiet, RingBufferLossNote.LossWindow? loss, bool databaseFiltered = false)
    {
        var attached = AttachToHints(answer, loss, databaseFiltered);
        if (loss is not { } window || ReferenceEquals(attached, answer))
        {
            return attached;
        }

        var node = JsonNode.Parse(attached)!.AsObject();
        var message = node["message"]?.GetValue<string>() ?? "";
        node["message"] = message == quiet
            ? EmptyText(quiet, window)
            : message + " Also, " + Claim(window) + ".";
        return node.ToJsonString(McpHelpers.JsonOptions);
    }
}
