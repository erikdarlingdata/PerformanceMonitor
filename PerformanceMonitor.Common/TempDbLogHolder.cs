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
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Common;

/// <summary>
/// One tempdb collection in a chart window for the tempdb log (#8881): who holds the oldest open tempdb transaction and
/// why the log cannot clear. It is the newest collection for the chart caption, and for <c>get_tempdb_trend</c> the
/// newest or the peak log-pressure sample (#10350). Lite, the Darling viewer and the web page word it via
/// <see cref="TempDbLogHolderLine.Build"/>. Lite and Viewer captions pass <c>includeLogin: true</c>; the web page's
/// <c>log_holder_note</c> omits the login (#10369). <see cref="SessionId"/> is null when no holder was captured: below
/// <see cref="MinLogUsedPercent"/> percent of log used, or an engine that cannot report one.
/// <see cref="LogTotalMb"/> and <see cref="LogReuseWaitDesc"/> are read only by <c>get_tempdb_trend</c>.
/// </summary>
internal sealed record TempDbLogHolder(
    DateTime AsOfUtc,
    int? SessionId,
    string? LoginName,
    string? ProgramName,
    DateTime? BeginTimeUtc,
    long? LogBytesUsed,
    string? HoldupReason,
    double? LogTotalMb = null,
    string? LogReuseWaitDesc = null,
    double? LogUsedPercent = null);

/// <summary>The one plain line the three tempdb screens show beside the chart when the newest point has a holder (#8881).</summary>
internal static class TempDbLogHolderLine
{
    /// <summary>The log used percent at which the tempdb collector starts reading the holder (#8881). Below it the holder columns are
    /// stored NULL because nothing was read, not because nothing was found. The collector's SQL and every line that explains a missing
    /// holder take the figure from here.</summary>
    public const int MinLogUsedPercent = 50;

    /// <summary>What to say when the log is under <see cref="MinLogUsedPercent"/> used and no holder is stored, so the reader does not
    /// take the empty holder for a look that found nothing. An alert bar set below the percent fires in this range.</summary>
    public static string NotReadBelowBarText => string.Create(CultureInfo.InvariantCulture, $"the holder is read at {MinLogUsedPercent}% log used and above");

    /// <summary>True when <paramref name="holder"/> carries a captured transaction holder (a session, begin time, or log bytes used).</summary>
    public static bool HasHolder(TempDbLogHolder? holder) =>
        holder is not null && (holder.SessionId is not null || holder.BeginTimeUtc is not null || holder.LogBytesUsed is not null);

    /// <summary>
    /// The holder sentence (session, login, program, open time, log used) plus the holdup reason unless NOTHING. Null
    /// with no holder. Age is measured to the collection's own time.
    /// The login is named only when <paramref name="includeLogin"/> is true (chart captions). MCP notes omit it
    /// (#10369): the login is its own field there, masked by <c>mcp.dataDetail</c>, and the note is free text kept at
    /// every detail level.
    /// </summary>
    public static string? Build(TempDbLogHolder? holder, bool includeLogin = false)
    {
        if (holder is null)
        {
            return null;
        }

        var sb = new StringBuilder();
        if (holder.SessionId is { } session)
        {
            sb.Append("Oldest tempdb log transaction: ");
            sb.Append(CultureInfo.InvariantCulture, $"session {session}");
            if (includeLogin)
            {
                sb.Append(", login ").Append(string.IsNullOrWhiteSpace(holder.LoginName) ? "unknown" : holder.LoginName);
            }

            sb.Append(", program ").Append(string.IsNullOrWhiteSpace(holder.ProgramName) ? "unknown" : holder.ProgramName);
        }
        else if (holder.BeginTimeUtc is not null || holder.LogBytesUsed is not null)
        {
            /* The collector keeps the oldest open tempdb transaction even when no session owns it: a system or orphaned transaction. */
            sb.Append("Oldest open tempdb transaction has no session (a system or orphaned transaction)");
        }
        else
        {
            return null;
        }

        if (holder.BeginTimeUtc is { } begin)
        {
            var age = holder.AsOfUtc > begin ? holder.AsOfUtc - begin : TimeSpan.Zero;
            sb.Append(", open ").Append(Age(age));
        }

        if (holder.LogBytesUsed is { } bytes)
        {
            sb.Append(", ").Append(Size(bytes)).Append(" of log used");
        }

        sb.Append('.');
        var reason = holder.HoldupReason?.Trim();
        if (!string.IsNullOrEmpty(reason) && !string.Equals(reason, "NOTHING", StringComparison.OrdinalIgnoreCase))
        {
            sb.Append(" Log truncation is held up by ").Append(reason).Append('.');
        }

        return sb.ToString();
    }

    /// <summary>The caption when the holder's read failed.</summary>
    public const string UnreadText = "Who holds the oldest open transaction is not known: its read failed.";

    /// <summary>The caption and its tooltip. A failed read says it is not known and never costs the chart (#13660).</summary>
    public static Task<(string? Short, string? Full)> CaptionOrUnreadAsync(
        Task<TempDbLogHolder?> read, Action<Exception> onFailure, CancellationToken cancellationToken) =>
        ExplainingRead.OrElseAsync<(string?, string?)>(
            async _ =>
            {
                var holder = await read.ConfigureAwait(false);
                return (BuildShort(holder), Build(holder, includeLogin: true));
            },
            (UnreadText, null), onFailure, cancellationToken);

    /// <summary>The caption's one line: <see cref="Build"/> without login, program and holdup reason, which the caller puts in a tooltip.</summary>
    public static string? BuildShort(TempDbLogHolder? holder)
    {
        if (holder is null || (holder.SessionId is null && holder.BeginTimeUtc is null && holder.LogBytesUsed is null))
        {
            return null;
        }

        var sb = new StringBuilder(holder.SessionId is { } session
            ? string.Create(CultureInfo.InvariantCulture, $"Oldest tempdb log transaction: session {session}")
            : "Oldest open tempdb transaction has no session");

        if (holder.BeginTimeUtc is { } begin)
        {
            sb.Append(", open ").Append(Age(holder.AsOfUtc > begin ? holder.AsOfUtc - begin : TimeSpan.Zero));
        }

        if (holder.LogBytesUsed is { } bytes)
        {
            sb.Append(", ").Append(Size(bytes)).Append(" of log used");
        }

        return sb.Append('.').ToString();
    }

    /// <summary>
    /// Past-tense, timestamped wording for a historical <c>peak_in_window</c> holder (#10350) when pressure has cleared by
    /// the newest collection, so it does not contradict a current <c>log_reuse_wait_desc = NOTHING</c>. The login is left
    /// out as in <see cref="Build"/> (#10369). <paramref name="openingWord"/> is "Peak" for the window's highest sample and
    /// "Worst" for the worst sample with a holder when a fuller sample with none is the peak.
    /// </summary>
    public static string? BuildHistorical(TempDbLogHolder? holder, bool includeLogin = false, string openingWord = "Peak")
    {
        if (holder is null)
        {
            return null;
        }

        var sb = new StringBuilder();
        var stamp = holder.AsOfUtc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        if (holder.SessionId is { } session)
        {
            sb.Append(CultureInfo.InvariantCulture, $"{openingWord} tempdb log holder at {stamp} UTC: session {session}");
            if (includeLogin)
            {
                sb.Append(", login ").Append(string.IsNullOrWhiteSpace(holder.LoginName) ? "unknown" : holder.LoginName);
            }

            sb.Append(", program ").Append(string.IsNullOrWhiteSpace(holder.ProgramName) ? "unknown" : holder.ProgramName);
        }
        else if (holder.BeginTimeUtc is not null || holder.LogBytesUsed is not null)
        {
            sb.Append(CultureInfo.InvariantCulture, $"{openingWord} tempdb log holder at {stamp} UTC: no session (a system or orphaned transaction)");
        }
        else
        {
            return null;
        }

        if (holder.BeginTimeUtc is { } begin)
        {
            var age = holder.AsOfUtc > begin ? holder.AsOfUtc - begin : TimeSpan.Zero;
            sb.Append(", open ").Append(Age(age));
        }

        if (holder.LogBytesUsed is { } bytes)
        {
            sb.Append(", ").Append(Size(bytes)).Append(" of log used");
        }

        var reason = holder.HoldupReason?.Trim();
        if (!string.IsNullOrEmpty(reason) && !string.Equals(reason, "NOTHING", StringComparison.OrdinalIgnoreCase))
        {
            sb.Append(" (log truncation holdup reason was ").Append(reason).Append(").");
        }
        else
        {
            sb.Append('.');
        }

        return sb.ToString();
    }

    private static string Age(TimeSpan age)
    {
        if (age.TotalDays >= 1)
        {
            return Plural((int)age.TotalDays, "day") + (age.Hours > 0 ? " " + Plural(age.Hours, "hour") : "");
        }

        if (age.TotalHours >= 1)
        {
            return Plural((int)age.TotalHours, "hour") + (age.Minutes > 0 ? " " + Plural(age.Minutes, "minute") : "");
        }

        return age.TotalMinutes >= 1 ? Plural((int)age.TotalMinutes, "minute") : Plural((int)age.TotalSeconds, "second");
    }

    private static string Plural(int count, string unit) =>
        string.Create(CultureInfo.InvariantCulture, $"{count} {unit}{(count == 1 ? "" : "s")}");

    private static string Size(long bytes)
    {
        const double MiB = 1024.0 * 1024.0;
        if (bytes >= 1024L * 1024 * 1024)
        {
            return string.Create(CultureInfo.InvariantCulture, $"{bytes / (MiB * 1024.0):0.#} GB");
        }

        return bytes >= 1024L * 1024
            ? string.Create(CultureInfo.InvariantCulture, $"{bytes / MiB:0} MB")
            : "under 1 MB";
    }
}

/// <summary>The tempdb chart's "Log Used" series (#8881): what the Lite and viewer charts plot from the log reading each bucket carries.</summary>
internal static class TempDbLogSeries
{
    /// <summary>
    /// The values to plot, one per chart point, or null when no point has a reading so the chart draws no "Log Used" series.
    /// A point with no reading is NaN, a gap in the plot, never 0, which would read as an empty log.
    /// </summary>
    public static double[]? Values(IReadOnlyList<double?> logUsedMb)
    {
        if (!logUsedMb.Any(v => v.HasValue))
        {
            return null;
        }

        return logUsedMb.Select(v => v ?? double.NaN).ToArray();
    }

    /// <summary>The largest real value in a series from <see cref="Values"/>, ignoring the gaps, so a NaN does not poison the chart's Y limit.</summary>
    public static double Max(double[] values) => values.Where(v => !double.IsNaN(v)).DefaultIfEmpty(0).Max();
}
