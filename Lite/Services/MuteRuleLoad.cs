/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>Loads the mute rules at the start, and again before each alert sweep while no read has succeeded (#14632).</summary>
internal static class MuteRuleLoad
{
    /// <summary>
    /// Does nothing once a read has succeeded. A failed read is logged and counted (#3013), never thrown: it must not end the
    /// start or an alert sweep. The read runs off the calling thread, which is the UI thread.
    /// </summary>
    internal static async Task LoadIfOwedAsync(MuteRuleService muteRules)
    {
        if (muteRules.HasLoaded)
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            await Task.Run(muteRules.LoadAsync);
        }
        catch (Exception ex)
        {
            AppLogger.Warn(
                "MuteRules",
                $"Could not load mute rules after {readClock.ElapsedMilliseconds} ms. No stored rule is in force until a read "
                + $"succeeds, and the next alert sweep tries again: {ex.Message}");
            AlertReadFailureCounter.Shared.RecordReadFailure(null, "mute-rule reload", readClock.ElapsedMilliseconds);
        }
    }
}
