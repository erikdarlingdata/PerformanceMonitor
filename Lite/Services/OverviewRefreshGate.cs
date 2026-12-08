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
/// #10946: decides whether the status timer's 30-second tick runs the Overview refresh. The refresh costs about six
/// DuckDB reads per server, and collectors write once a minute, so most of the 30-second ticks follow no finished collector
/// round. A refresh a person or an edit asks for (a server added, a manual collect, the refresh button) always runs.
///
/// <para>Time floor: a tick also runs once <see cref="Floor"/> has passed since the last refresh, whatever the round says.
/// Every refresh bands the card against the clock (<c>ApplyCollectionFreshness</c>: Stale, Offline, <c>CpuIsStale</c>, the
/// sliding one-hour window) and runs the alert sweep, and those change with time when no round finishes: collection paused,
/// the local database down, every pass failing, a pass that wedged. Keyed on the round alone the gate would skip every tick
/// there and the card would read current for ever. With rounds finishing about once a minute the floor keeps the saving, one
/// refresh a minute instead of two, and bounds every lag at the floor.</para>
///
/// <para>The round is the collection loop's <c>LastCollectionTime</c>, which a pass sets when it finishes. The gate keeps the
/// value the last refresh READ BEFORE its queries ran, so a round that finishes during a refresh makes the next tick run.
/// A tick the gate skips leaves that value alone, so a round that finished while the window was minimized still triggers one
/// refresh on the first tick after.</para>
///
/// <para>Minimized: the tick is skipped only when the alert engine is off. The alert sweep runs inside the refresh
/// (<c>CheckPerformanceAlerts</c>), and a Lite minimized to the tray has to keep alerting, so with alerts on a minimized window
/// still refreshes once per finished round and no more. Called on the UI thread only.</para>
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
