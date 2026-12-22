/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Common;

/// <summary>
/// What a stored last-fired stamp means when it is AHEAD of the clock, after the wall clock steps backward (#4732).
/// <para>Left alone it holds the cooldown for the step plus the window, and a read-time <c>min(last, now)</c> does not help
/// while the stamp stays ahead. So the first check that finds it ahead WRITES now back: the next repeat is due one window
/// later, never at once, and a small step (an NTP correction) does not re-send an alert.</para>
/// <para>A stamp at or before now is untouched. Every stamp seeded from stored state (alert history, delivery record) goes
/// through <see cref="TryGet"/> (dictionary) or <see cref="Settle"/> (elsewhere) when read for a decision.</para>
/// </summary>
public static class LastFiredStamp
{
    /// <summary>
    /// The stamp to count elapsed time from: <paramref name="lastUtc"/>, or <paramref name="nowUtc"/> when
    /// <paramref name="lastUtc"/> is ahead of it. For a stamp kept outside a dictionary. The caller writes the returned value
    /// back when it differs.
    /// </summary>
    public static DateTime Settle(DateTime lastUtc, DateTime nowUtc) => lastUtc > nowUtc ? nowUtc : lastUtc;

    /// <summary>
    /// Reads the stamp for <paramref name="key"/>, writing <paramref name="nowUtc"/> back when the stored one is ahead of it.
    /// Returns false when there is no stamp.
    /// </summary>
    /// <param name="lastFiredUtc">The stamps, keyed the way the caller's cooldown is.</param>
    /// <param name="key">The cooldown's key.</param>
    /// <param name="nowUtc">The caller's clock reading for this check: the same one its comparison uses.</param>
    /// <param name="lastUtc">The stamp to count from, or the default when there is none.</param>
    public static bool TryGet<TKey>(
        IDictionary<TKey, DateTime> lastFiredUtc, TKey key, DateTime nowUtc, out DateTime lastUtc)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(lastFiredUtc);

        if (!lastFiredUtc.TryGetValue(key, out lastUtc))
        {
            return false;
        }

        if (lastUtc > nowUtc)
        {
            lastFiredUtc[key] = nowUtc;
            lastUtc = nowUtc;
        }

        return true;
    }
}
