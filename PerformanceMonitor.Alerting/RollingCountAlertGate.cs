/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Edge-trigger gate for the rolling 1-hour blocking and deadlock counts (#1091): one event would otherwise re-fire every cooldown.
/// It fires only when the count climbs above the watermark of the last fired alert. The watermark:
/// <list type="bullet">
/// <item>decays to the current count as events age out,</item>
/// <item>resets to zero below the threshold, and</item>
/// <item>advances ONLY when an alert fires, so an event during a cooldown or suppression is reported at the next eligible check.</item>
/// </list>
/// Pure: the caller resolves <paramref name="cooldownElapsed"/> and <paramref name="suppressed"/> and persists
/// <see cref="Decision.Watermark"/>.
/// Lite and the shared <see cref="AlertEngine"/> run this same gate.
/// </summary>
public static class RollingCountAlertGate
{
    /// <param name="Fire">True when the caller should raise the alert this cycle (tray/email).</param>
    /// <param name="Active">True while the count is at/above the threshold. Drives the "Cleared" notification,
    /// independent of whether a notification fired this cycle.</param>
    /// <param name="Watermark">The watermark to persist for the next evaluation.</param>
    public readonly record struct Decision(bool Fire, bool Active, int Watermark);

    /// <summary>Evaluates the edge-trigger gate for one alert check.</summary>
    /// <param name="currentCount">Current rolling-window count (raw or database-filtered).</param>
    /// <param name="threshold">The alert is active at or above this count.</param>
    /// <param name="watermark">Watermark persisted from the previous evaluation (0 if none).</param>
    /// <param name="cooldownElapsed">True if the cooldown since the last fired alert has elapsed.</param>
    /// <param name="suppressed">True if popups/emails are suppressed for this server.</param>
    public static Decision Evaluate(
        int currentCount,
        int threshold,
        int watermark,
        bool cooldownElapsed,
        bool suppressed)
    {
        // Below threshold: the window has emptied (or never filled). Not active; reset the
        // watermark so the next event re-alerts from a clean slate.
        if (currentCount < threshold)
        {
            return new Decision(Fire: false, Active: false, Watermark: 0);
        }

        // Decay the watermark down to the current count as older events age out of the
        // window, so a subsequent rise is still recognised as a new event.
        if (watermark > currentCount)
        {
            watermark = currentCount;
        }

        bool hasNew = currentCount > watermark;
        bool fire = hasNew && cooldownElapsed && !suppressed;

        // Advance the watermark only when we actually fire; otherwise a new event arriving
        // during the cooldown would be consumed when the cooldown later elapses.
        if (fire)
        {
            watermark = currentCount;
        }

        return new Decision(Fire: fire, Active: true, Watermark: watermark);
    }
}
