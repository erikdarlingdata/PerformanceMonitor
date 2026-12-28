/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Common;

/// <summary>
/// #9518: the count the blocked_process_report collector leaves on its run when <c>blocked process threshold (s)</c> is 0, and the
/// sentence a blocking read turns it into. At 0 SQL Server never raises the report. The label lives here so writer and readers move
/// together (as <see cref="DefaultTraceOffNote"/>).
/// <para>0 can be deliberate (DMV blocking snapshots), so the run stays a SUCCESS. The collector writes a COUNT, and reads derive the
/// answer from the newest run, so the hint goes away once the threshold is set.</para>
/// </summary>
public static class BlockedProcessThresholdOffNote
{
    /// <summary>The measurement label, a legal one (a snake_case count name).</summary>
    public const string Label = "blocked_process_threshold_off";

    /// <summary>The server setting that decides this state, named once so the sentence and the collector's query agree.</summary>
    public const string SettingName = "blocked process threshold (s)";

    /// <summary>The key the sentence rides under in an empty blocking answer's <c>hints</c>.</summary>
    public const string HintKey = "blocked_process_threshold_note";

    /// <summary>What an empty blocking answer adds when the reports are off and the DMV blocking snapshots covered the window. One text for Lite and Darling.</summary>
    public const string Hint =
        "Blocked process reports are off on this server because '" + SettingName + "' is 0. "
        + "Blocking is still answered from DMV snapshots. "
        + "To turn reports on, set the threshold with sp_configure, or in the DB parameter group on RDS.";

    /// <summary><see cref="Hint"/> on Google Cloud SQL, where nobody can change the setting (#13192).</summary>
    public const string CloudSqlHint =
        "Blocked process reports are off on this server because '" + SettingName + "' is 0, and Google Cloud SQL does not let it be changed. "
        + "Blocking is still answered from DMV snapshots.";

    /// <summary><see cref="Hint"/> for a range that has ended (#13750): the setting can be another one by now, so it names no step.
    /// Only the newest run of the range is known, so it speaks of the end of the range (#13879).</summary>
    public const string PastHint =
        "Blocked process reports were off at the end of this range because '" + SettingName + "' was 0 then. "
        + "Blocking is still answered from DMV snapshots.";

    /// <summary>The sentence for a range that ends at <paramref name="endUtc"/>.</summary>
    public static string HintFor(DateTime endUtc, bool isCloudSql) =>
        WatchedRange.EndsInThePast(endUtc, DateTime.UtcNow) ? PastHint : isCloudSql ? CloudSqlHint : Hint;

    /// <summary>
    /// An empty surface's <paramref name="text"/> with <see cref="HintFor"/> after it. Its first sentence names the setting, because a
    /// long panel message shows that one alone (<see cref="ShortText.FirstSentence"/>).
    /// </summary>
    public static string EmptyText(string text, DateTime endUtc, bool isCloudSql)
    {
        var hint = HintFor(endUtc, isCloudSql);
        return text.TrimEnd('.') + ", and " + char.ToLowerInvariant(hint[0]) + hint[1..];
    }

    /// <summary>
    /// What the count means, for the collection health note of the two desktop apps (<c>CollectorHealthClassifier.CountMeaning</c>).
    /// The web page words it the same way in plain-text.js COUNT_MEANINGS.
    /// </summary>
    public const string CountMeaning =
        "blocked process reports are off because '" + SettingName + "' is 0, so the session was not read";

    /// <summary>
    /// True when the note carries <c>blocked_process_threshold_off=N</c> with N above zero. Reads label=value pairs anywhere in
    /// the note, so a host note in front of the counts does not hide it.
    /// </summary>
    public static bool TryParse(string? note)
    {
        if (string.IsNullOrWhiteSpace(note))
        {
            return false;
        }

        var prefix = Label + "=";
        foreach (var token in note.Split(new[] { ' ', ';' }, StringSplitOptions.RemoveEmptyEntries))
        {
            if (!token.StartsWith(prefix, StringComparison.Ordinal))
            {
                continue;
            }

            var digits = token[prefix.Length..];
            if (digits.Length > 0
                && digits.All(char.IsAsciiDigit)
                && long.TryParse(digits, NumberStyles.None, CultureInfo.InvariantCulture, out var count)
                && count > 0)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The hints of an empty blocking answer with <see cref="HintFor"/> added under <see cref="HintKey"/>, beside whatever the
    /// answer already carries there. <paramref name="hints"/> may be null (a failed window probe). Returns it untouched when
    /// <paramref name="reportsOff"/> is false.
    /// </summary>
    public static object? WithHint(object? hints, bool reportsOff, DateTime endUtc, bool isCloudSql = false)
    {
        if (!reportsOff)
        {
            return hints;
        }

        var node = hints is null
            ? new JsonObject()
            : JsonSerializer.SerializeToNode(hints, McpHelpers.JsonOptions)!.AsObject();
        node[HintKey] = HintFor(endUtc, isCloudSql);
        return node;
    }
}
