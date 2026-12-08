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
/// DuckDB reads per server, and collectors write once a minute, so a tick that follows no finished collector round re-reads
/// what the last refresh already showed. A refresh a person or an edit asks for (a server added, a manual collect, the
/// refresh button) always runs.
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
    private bool _hasRefreshed;
    private DateTime? _roundAtLastRefresh;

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

        return latestRound != _roundAtLastRefresh;
    }

    /// <summary>Records that a refresh started against <paramref name="latestRound"/>.</summary>
    internal void NoteRefresh(DateTime? latestRound)
    {
        _hasRefreshed = true;
        _roundAtLastRefresh = latestRound;
    }

    /// <summary>Forgets the last refresh, so the next tick runs. A refresh that failed calls it: the next tick retries the read.</summary>
    internal void Forget()
    {
        _hasRefreshed = false;
        _roundAtLastRefresh = null;
    }
}
