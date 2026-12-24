/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #10946: whether the status timer's tick runs the Overview refresh, which costs several DuckDB reads per server.
/// A requested refresh (server added, manual collect, refresh button) always runs.
/// <para>A tick also runs after <see cref="Floor"/>, because card freshness and alerts change with time when no round
/// finishes (collection paused, database down, wedged pass).</para>
/// <para>The gate keeps the <c>LastCollectionTime</c> read BEFORE the refresh's queries, so a round finishing during a
/// refresh is picked up. A skipped tick leaves it alone.</para>
/// <para>Minimized ticks are skipped only when the alert engine is off, since the alert sweep runs inside the refresh
/// (<c>CheckPerformanceAlerts</c>). UI thread only.</para>
/// </summary>
internal sealed class OverviewRefreshGate
{
    /// <summary>The longest the timer's tick goes without a refresh. The freshness bands are in minutes, so a minute is fine enough.</summary>
    internal static readonly TimeSpan Floor = TimeSpan.FromSeconds(60);

    private readonly Func<DateTime> _utcNow;
    private bool _hasRefreshed;
    private DateTime? _roundAtLastRefresh;
    private DateTime _lastRefreshAtUtc;

    /// <param name="utcNow">The clock. Tests pass their own so the floor needs no sleep.</param>
    internal OverviewRefreshGate(Func<DateTime>? utcNow = null)
    {
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    /// <summary>True when the refresh should run.</summary>
    /// <param name="manual">The refresh was asked for, not the timer's tick.</param>
    /// <param name="windowMinimized">The main window is minimized or hidden to the tray.</param>
    /// <param name="alertsEnabled">The alert engine is on, so the refresh's alert sweep is wanted while minimized.</param>
    /// <param name="latestRound">The collection loop's last finished-round time, or null when none has finished.</param>
    internal bool ShouldRun(bool manual, bool windowMinimized, bool alertsEnabled, DateTime? latestRound)
    {
        if (manual || !_hasRefreshed)
        {
            return true;
        }

        if (windowMinimized && !alertsEnabled)
        {
            return false;
        }

        return latestRound != _roundAtLastRefresh || _utcNow() - _lastRefreshAtUtc >= Floor;
    }

    /// <summary>Records that a refresh started against <paramref name="latestRound"/>, and when. The floor counts from here.</summary>
    internal void NoteRefresh(DateTime? latestRound)
    {
        _hasRefreshed = true;
        _roundAtLastRefresh = latestRound;
        _lastRefreshAtUtc = _utcNow();
    }

    /// <summary>Forgets the last refresh, so the next tick runs. A refresh that failed calls it: the next tick retries the read.</summary>
    internal void Forget()
    {
        _hasRefreshed = false;
        _roundAtLastRefresh = null;
    }
}
