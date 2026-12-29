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
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The reads of a page that loads its panels separately (#13891). Leaving the page stops every read that runs and owes it, and the next
/// show runs each owed read once. A read that ended is not owed, so coming back does not repeat it. A page with sub-tabs answers per load,
/// so the same holds for each sub-tab (#13973).
/// <para>Keyed per load: a newer read of a key stops the older one and settles what the key owed.
/// Not thread-safe: every caller is on the UI thread. A server tab has one pass at a time and uses <see cref="RefreshCoordinator"/>.</para>
/// </summary>
/// <param name="isShown">Whether the panels of the load with this key are on screen now.</param>
internal sealed class ShownPageReads(Func<string, bool> isShown)
{
    /// <summary>A page whose panels are all on screen together.</summary>
    internal ShownPageReads(Func<bool> isShown) : this(_ => isShown())
    {
    }

    private readonly Dictionary<string, (CancellationTokenSource Stop, Func<Task> Again)> _running = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Func<Task>> _owed = new(StringComparer.Ordinal);

    /// <summary>
    /// Runs <paramref name="read"/> on a token that leaving the page cancels. A stopped read ends quietly, whatever it throws. A hidden page
    /// starts none and owes it. <paramref name="again"/> starts the same load with what the page shows then.
    /// </summary>
    internal async Task ReadAsync(string key, Func<CancellationToken, Task> read, Func<Task> again)
    {
        _owed.Remove(key);
        if (_running.Remove(key, out var older))
        {
            Cancel(older.Stop);
        }

        if (!isShown(key))
        {
            _owed[key] = again;
            return;
        }

        using var stop = new CancellationTokenSource();
        _running[key] = (stop, again);
        try
        {
            await read(stop.Token);
        }
        catch (Exception) when (stop.IsCancellationRequested)
        {
            /* A store or a driver can surface the stop as its own exception type. */
        }
        finally
        {
            if (_running.TryGetValue(key, out var newest) && ReferenceEquals(newest.Stop, stop))
            {
                _running.Remove(key);
            }
        }
    }

    /// <summary>The running read of <paramref name="key"/> ends without an answer to keep, so the next show runs it again.</summary>
    internal void Owe(string key)
    {
        if (_running.TryGetValue(key, out var running))
        {
            _owed[key] = running.Again;
        }
    }

    /// <summary>The page may have been left. Stops and owes each running read that is not on screen. True when it stopped one.</summary>
    internal bool StopIfHidden()
    {
        var stopped = _running.Where(read => !isShown(read.Key)).ToList();
        foreach (var (key, read) in stopped)
        {
            _running.Remove(key);
            _owed[key] = read.Again;
            Cancel(read.Stop);
        }

        return stopped.Count > 0;
    }

    /// <summary>Starts each owed read that is on screen now. One a newer load answered meanwhile is not owed.</summary>
    internal void RunOwed()
    {
        var owed = _owed.Where(read => isShown(read.Key)).ToList();
        foreach (var (key, _) in owed)
        {
            _owed.Remove(key);
        }

        foreach (var (_, again) in owed)
        {
            _ = again();
        }
    }

    /* Off the UI thread: SqlClient sends its cancel to the server from the token's callback. The token reads as cancelled at once. */
    private static void Cancel(CancellationTokenSource stop) => _ = stop.CancelAsync();
}
