/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// RDS/Aurora stderr deadlock carry (#4735): a report a chunk ends inside is held for the next, so it is stored once,
/// whole.
/// <para><c>DownloadDBLogFilePortion</c> is consume-once, so a cut report is never offered again. The self-hosted
/// <c>pg_read_file</c> route re-reads the previous end, so it needs no carry.</para>
/// <para>Unfinished is <see cref="PgDeadlockLogParser.UnfinishedTailStart"/>: the text ends inside the last report,
/// before the line after its DETAIL block. Other log lines following mean it is complete.</para>
/// <para>Stored as is: still unfinished after one extra chunk, the last chunk of a rotated file, or larger than
/// <see cref="MaxCarryLength"/>.</para>
/// </summary>
internal static class RdsDeadlockCarry
{
    /// <summary>The most a held report may be, so an unfinished one cannot grow the carry without bound. The same bound
    /// the csvlog carry keeps for a partial record.</summary>
    internal const int MaxCarryLength = RdsCsvlogCarry.MaxCarryLength;

    /// <summary>What to store from a chunk and what to hold for the next.</summary>
    /// <param name="Text">The text to extract deadlocks from now.</param>
    /// <param name="Next">The report to hold for the next chunk, or empty.</param>
    /// <param name="StoredUnfinished">True when <paramref name="Text"/> ends in a report stored as it is because it could not be held any longer.</param>
    internal readonly record struct Portion(string Text, string Next, bool StoredUnfinished);

    /// <summary>One chunk through the carry. A pure step, testable without a store or RDS client.</summary>
    /// <param name="held">The report the previous chunk ended inside, or empty.</param>
    /// <param name="chunkText">The new chunk's text.</param>
    /// <param name="moreCanArrive">False for the last chunk of its file, so an unfinished report cannot finish.</param>
    internal static Portion Step(string held, string? chunkText, bool moreCanArrive)
        => Step(held, chunkText, moreCanArrive, PgDeadlockLogParser.UnfinishedTailStart);

    /// <summary>
    /// The same step for any kind of block the text can end inside (#7186): the stderr plan and log-event routes hold
    /// their own unfinished tail the same way, and differ only in where <paramref name="unfinishedTailStart"/> says it
    /// begins (-1 for none).
    /// </summary>
    internal static Portion Step(
        string held, string? chunkText, bool moreCanArrive, Func<string?, int> unfinishedTailStart)
    {
        var fresh = chunkText ?? string.Empty;

        if (fresh.Length == 0)
        {
            /* Nothing new arrived. While the file can still grow, a held report has not been given its extra chunk and
               stays held. On the last chunk of a rotated file nothing will ever finish it, so it is stored as it is,
               exactly as it would have been had that chunk carried text (#4735). */
            return moreCanArrive || held.Length == 0
                ? new Portion(string.Empty, held, false)
                : new Portion(held, string.Empty, true);
        }

        var text = held + fresh;
        var start = unfinishedTailStart(text);

        if (start < 0)
        {
            return new Portion(text, string.Empty, false);
        }

        /* Still unfinished when it started the text (it is the held one, and a full extra chunk did not finish it),
           when nothing more can arrive, or when it is too large to hold: stored as it is. */
        if ((held.Length > 0 && start == 0) || !moreCanArrive || text.Length - start > MaxCarryLength)
        {
            return new Portion(text, string.Empty, true);
        }

        return new Portion(text[..start], text[start..], false);
    }
}

/// <summary>
/// Bookkeeping per monitored server and instance for <see cref="RdsDeadlockCarry"/> and the stderr plan and log-event carries (#7186),
/// keyed by the instance half of <see cref="RdsLogSource.ResumeMarker.Key"/> with the file name inside, so a rotation
/// starts fresh. The held head is in memory. On the deadlock route the saved marker (#4708) does not move past a chunk
/// while a report is held, so a restart rereads it. The plan and log-event routes save every pass, so a restart loses
/// the one held. The carry moves only with the marker's commit. One book per ingestor, never shared.
/// </summary>
internal sealed class RdsDeadlockCarryBook
{
    private readonly Dictionary<string, (string Report, string? FileName)> _held = new(StringComparer.Ordinal);

    /// <summary>#5003: the ingestor, and so this book, is shared by every RDS target of a collector, and the targets'
    /// runs overlap. Each access to <see cref="_held"/> takes this lock; none of them awaits while it is held.</summary>
    private readonly object _lock = new();

    private bool TryGetHeld(string key, out (string Report, string? FileName) held)
    {
        lock (_lock)
        {
            return _held.TryGetValue(key, out held);
        }
    }

    /// <summary>The report held for this chunk's file (empty for none), the key and file name the eventual <see cref="Commit"/> needs, and the
    /// report held for another file of the instance (empty for none).
    /// <para>The last can never be finished: the read moved to a different file without the held file's last chunk because RDS stopped listing
    /// it. The caller stores it as it is, instead of <see cref="Commit"/> dropping it uncounted (#4735).</para></summary>
    public (string Held, string? CarryKey, string? FileName, string Abandoned) CarryFor(string? resumeKey)
    {
        var carryKey = RdsCsvlogCarryBook.InstanceKey(resumeKey);
        var fileName = RdsCsvlogCarryBook.ResumeFileName(resumeKey);

        if (!string.IsNullOrEmpty(carryKey) && TryGetHeld(carryKey, out var held))
        {
            return string.Equals(held.FileName, fileName, StringComparison.Ordinal)
                ? (held.Report, carryKey, fileName, string.Empty)
                : (string.Empty, carryKey, fileName, held.Report);
        }

        return (string.Empty, carryKey, fileName, string.Empty);
    }

    /// <summary>Holds <paramref name="next"/> for the next chunk of the same file, or clears the entry when it is empty.
    /// Called once, at the marker's own commit and only when it advanced.</summary>
    public void Commit(string? carryKey, string? fileName, string next)
    {
        if (string.IsNullOrEmpty(carryKey))
        {
            return;
        }

        lock (_lock)
        {
            if (next.Length == 0)
            {
                _held.Remove(carryKey);
            }
            else
            {
                _held[carryKey] = (next, fileName);
            }
        }
    }
}
