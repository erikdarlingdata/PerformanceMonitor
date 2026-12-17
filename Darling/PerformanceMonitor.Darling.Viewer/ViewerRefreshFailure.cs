/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Linq;
using System.Text;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The failure of the reads a load made (the Overview's lanes), raised by the loader that summarizes them. A store failure, so
/// <see cref="ViewerRefreshFailure.LogLine"/> names it by its own message and no method.</summary>
internal sealed class ViewerReadsFailedException(string message) : InvalidOperationException(message);

/// <summary>
/// #9365: the one place a failed refresh is reported. A tab used to write the driver's own message into the status bar
/// ("refresh failed: Exception while reading from stream") and nothing into the Viewer log, so a failure could not be told
/// from a slow store, a cancelled read or a lost connection afterwards. <see cref="Report"/> writes ONE warning line that
/// names the tab, the read that failed, how long it ran and the exception, and answers the short plain-words text the status
/// bar shows in its place.
/// </summary>
internal static class ViewerRefreshFailure
{
    /// <summary>The log source of the line.</summary>
    internal const string LogSource = "Refresh";

    /// <summary>The note a failed chart read leaves beside a grid that did load.</summary>
    internal const string GridIsCurrent = "The grid is current.";

    /// <summary>Writes the failure's one warning line and answers the status text for it.</summary>
    /// <param name="tab">The tab or surface that was refreshing, as the slow-load line names it.</param>
    /// <param name="read">The named read that failed (a <see cref="ViewerLoadTimer"/> phase), or null when the failure is not one read's.</param>
    /// <param name="elapsedMs">How long the read ran.</param>
    /// <param name="failure">The exception.</param>
    /// <param name="restNote">What is still current, said after the plain words (null says nothing).</param>
    /// <param name="retried">The read was tried a second time and failed again.</param>
    /// <param name="hasRange">The tab has a range picker, so a store resource failure can name a shorter range as the remedy (see <see cref="PlainText"/>).</param>
    internal static string Report(string tab, string? read, long elapsedMs, Exception failure, string? restNote = null, bool retried = false, bool hasRange = false)
    {
        ViewerLogger.Warn(LogSource, LogLine(tab, read, elapsedMs, failure, retried));
        return PlainText(tab, read, restNote, failure, hasRange);
    }

    /// <summary><see cref="Report"/> for a load on a <see cref="ViewerLoadTimer"/>: the read that failed and its own time come from the clock's tracked reads, and a failure no tracked read carries names no read and gives the clock's total.</summary>
    internal static string Report(string tab, ViewerLoadTimer timer, Exception failure, string? restNote = null, bool hasRange = false)
    {
        var failed = timer.FailedRead(failure);
        return Report(tab, failed?.Phase, failed?.Ms ?? timer.ElapsedMs, failure, restNote, hasRange: hasRange);
    }

    /// <summary>The log line: tab, read, time, then each exception in the chain by type and message. A failure that is not the store's, the
    /// driver's, a timeout or a cancellation ends with the Viewer method that threw it, so a client fault says where it came from, and its
    /// messages are joined onto the one line (an argument exception's message carries a second line of its own).</summary>
    internal static string LogLine(string tab, string? read, long elapsedMs, Exception failure, bool retried = false)
    {
        var clientFault = !IsStoreFailure(failure);
        var line = new StringBuilder();
        line.Append('[').Append(tab).Append("] refresh failed: ").Append(read ?? "no single read").Append(" ran ")
            .Append(elapsedMs).Append(" ms").Append(retried ? " (after one retry)" : "").Append(". ");
        line.Append(Chain(failure, joinLines: clientFault));
        if (clientFault && ThrowingMethod(failure) is { } thrower)
        {
            line.Append(" at ").Append(thrower);
        }

        return line.ToString();
    }

    /// <summary>Each exception in the chain by type and message, up to four deep. With <paramref name="joinLines"/>, each message's lines
    /// are joined onto one.</summary>
    private static string Chain(Exception failure, bool joinLines = false)
    {
        var chain = new StringBuilder();
        var depth = 0;
        for (var e = failure; e is not null && depth < 4; e = e.InnerException, depth++)
        {
            var message = joinLines ? string.Join(' ', e.Message.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries)) : e.Message;
            chain.Append(depth == 0 ? "" : " <- ").Append(e.GetType().Name).Append(": ").Append(message);
        }

        return chain.ToString();
    }

    /// <summary>
    /// #10088: a failed alert action (a dismiss, a mute save, a toast snooze) is reported the way a failed refresh is: one warning line
    /// in the Viewer log with the exception chain, and the plain-words text the status bar shows in its place, never the driver's own
    /// message. A read-only viewer's <see cref="ViewerReadOnlyException"/> already carries fixed words that say how to get a write login,
    /// so its text is kept.
    /// </summary>
    /// <param name="source">The log source of the line.</param>
    /// <param name="action">What was being done, for the log line.</param>
    /// <param name="plain">The status text, in words a reader can act on.</param>
    /// <param name="failure">The exception.</param>
    internal static string ActionFailed(string source, string action, string plain, Exception failure)
    {
        ViewerLogger.Warn(source, $"{action} failed: {Chain(failure)}");
        return failure is ViewerReadOnlyException ? failure.Message : $"{plain} The Viewer log has the cause.";
    }

    /// <summary>True when the failure, or any exception inside it, is a store, driver, transport, timeout or cancellation one: the
    /// exceptions a read raises whatever the client does, which the line names by their own type and message.</summary>
    internal static bool IsStoreFailure(Exception failure)
    {
        for (var e = failure; e is not null; e = e.InnerException)
        {
            if (e is AggregateException aggregate && aggregate.InnerExceptions.Any(IsStoreFailure))
            {
                return true;
            }

            if (e is OperationCanceledException or TimeoutException or System.Data.Common.DbException or System.IO.IOException
                or System.Net.Sockets.SocketException or ViewerReadsFailedException or ViewerStoreUnreachableException
                or ViewerSchemaSkewException or ViewerReadOnlyException or PerformanceMonitor.Darling.Storage.StoreTableHealthTimeoutException)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The method of the Viewer's own assembly nearest the throw, as <c>Type.Method</c>: the first such frame of the exception's
    /// stack, or of the stack of the exception inside it when the outer one carries none. An async method or a lambda is named by the method
    /// it was written in. Null when the exception was never thrown or no frame is the Viewer's.</summary>
    internal static string? ThrowingMethod(Exception failure)
    {
        var viewer = typeof(ViewerRefreshFailure).Assembly;
        for (var e = failure; e is not null; e = e.InnerException)
        {
            foreach (var frame in new StackTrace(e, fNeedFileInfo: false).GetFrames() ?? [])
            {
                if (frame.GetMethod() is { DeclaringType: { } type } method && type.Assembly == viewer)
                {
                    return WrittenIn(type, method);
                }
            }
        }

        return null;
    }

    /// <summary>The type and method a frame's code was written in: the compiler's state machine (<c>&lt;Name&gt;d__3</c>) and lambda
    /// (<c>&lt;Name&gt;b__3_0</c>) are named by <c>Name</c>, on the type that holds them.</summary>
    private static string WrittenIn(Type type, System.Reflection.MethodBase method)
    {
        var name = method.Name;
        if (!name.StartsWith('<') && type.Name.StartsWith('<') && !type.Name.StartsWith("<>", StringComparison.Ordinal))
        {
            name = type.Name;
        }

        if (name.StartsWith('<') && !name.StartsWith("<>", StringComparison.Ordinal) && name.IndexOf('>') is var end and > 1)
        {
            name = name[1..end];
        }

        var owner = type;
        while (owner.Name.StartsWith('<') && owner.DeclaringType is { } outer)
        {
            owner = outer;
        }

        return owner.Name + "." + name;
    }

    /// <summary>
    /// What did not load, in words a reader can act on, never the exception's own message. A named chart read says "The time-range
    /// chart did not load."; any other named read says "The &lt;read&gt; did not load."; with no read named the tab itself did not load.
    /// <paramref name="restNote"/> follows when the rest of the tab is current. The Viewer log holds the cause. A store resource failure names
    /// its cause, then the remedy where the tab has a range picker (<paramref name="hasRange"/>: <see cref="ShorterRange"/>), and
    /// <see cref="RangeFreeRemedy"/> on a tab with no range to shorten.
    /// </summary>
    internal static string PlainText(string tab, string? read, string? restNote = null, Exception? failure = null, bool hasRange = false)
    {
        var cause = failure is null ? null : StoreResourceCause(failure);
        var remedy = hasRange ? ShorterRange : RangeFreeRemedy;
        if (string.IsNullOrWhiteSpace(read))
        {
            return cause is null
                ? $"{tab} did not load. The Viewer log has the cause."
                : $"{tab} did not load because {cause}. {remedy}";
        }

        var what = read switch
        {
            "slicer read" => "The time-range chart",
            _ => "The " + (read.EndsWith(" read", StringComparison.Ordinal) ? read[..^" read".Length] : read),
        };
        var failed = cause is null ? $"{what} did not load." : $"{what} did not load because {cause}. {remedy}";
        return string.IsNullOrEmpty(restNote) ? failed : $"{failed} {restNote}";
    }

    /// <summary>
    /// #11952: the read ran past its time limit: the driver's command timeout (a <see cref="TimeoutException"/> in the chain) or the store's own
    /// statement time limit (57014). A cancellation anywhere above it is the caller's, never a timeout, as <see cref="StoreResourceCause"/> reads it.
    /// </summary>
    internal static bool IsReadTimeout(Exception failure)
    {
        var depth = 0;
        for (var e = failure; e is not null && depth < 4; e = e.InnerException, depth++)
        {
            if (e is OperationCanceledException)
            {
                return false;
            }

            if (e is TimeoutException || e is Npgsql.PostgresException { SqlState: Npgsql.PostgresErrorCodes.QueryCanceled })
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The remedy a store resource failure names on a tab with a range picker: the read grows with the window, so a narrower window reads less.</summary>
    internal const string ShorterRange = "Try a shorter range.";

    /// <summary>The sentence a store resource failure ends with on a tab with no range picker, where there is no range to shorten. The Viewer log holds the store's own words.</summary>
    internal const string RangeFreeRemedy = "The Viewer log has the details.";

    /// <summary>
    /// The store said it ran out of a resource for this read, in words a reader can act on, or null when the failure is anything else.
    /// 53400 is a configuration limit (the read passed <c>temp_file_limit</c>), 53100 a full disk, 53200 out of memory and 57014 a query the
    /// store stopped at its statement time limit. The exception chain is searched, so a wrapper around the store's own error still answers.
    /// A cancelled read is never the store's doing: the driver reports a read the caller cancelled as an <see cref="OperationCanceledException"/>
    /// that carries the store's own 57014 (query_canceled) inside it, so a cancellation anywhere above the store's error answers null.
    /// </summary>
    internal static string? StoreResourceCause(Exception failure)
    {
        var depth = 0;
        for (var e = failure; e is not null && depth < 4; e = e.InnerException, depth++)
        {
            if (e is OperationCanceledException)
            {
                return null;
            }

            if (e is Npgsql.PostgresException pg)
            {
                switch (pg.SqlState)
                {
                    case Npgsql.PostgresErrorCodes.ConfigurationLimitExceeded:
                        return "the store's temporary file limit was reached";
                    case Npgsql.PostgresErrorCodes.DiskFull:
                        return "the store ran out of disk space";
                    case Npgsql.PostgresErrorCodes.OutOfMemory:
                        return "the store ran out of memory";
                    case Npgsql.PostgresErrorCodes.QueryCanceled:
                        return "the store stopped the read at its statement time limit";
                }
            }
        }

        return null;
    }
}
