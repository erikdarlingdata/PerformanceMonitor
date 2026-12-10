/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #10164: the overrun log line of one kind of fleet alert pass (the self-alert step, the engine pass). A fleet that
/// cannot finish a pass inside the 30 s cadence overruns on nearly every pass, and a Warning for each one buried the
/// Warnings that need a person (about 30 an hour in the field report). This lets one Warning through per
/// <see cref="MinGap"/>, carrying how many passes overran since the previous line and the longest overrun seen.
/// The overruns in between are only counted, for the next line. Used on the sweep loop's thread only.
/// </summary>
internal sealed class PassOverrunThrottle
{
    /// <summary>The least time between two Warnings of the same pass kind.</summary>
    internal static readonly TimeSpan MinGap = TimeSpan.FromHours(1);

    private DateTime? _lastWarningUtc;
    private int _passesSinceWarning;
    private TimeSpan _longestSinceWarning;
    private bool _countedThisPass;

    /// <summary>A new pass started, so its overrun counts once however many ticks skip while it runs.</summary>
    internal void PassStarted() => _countedThisPass = false;

    /// <summary>
    /// A tick found the running pass past its cadence. Returns true when a Warning is due, with the number of passes
    /// that overran since the previous Warning (this one included) and the longest overrun among them.
    /// </summary>
    internal bool RecordOverrun(TimeSpan runningFor, DateTime nowUtc, out int passes, out TimeSpan longest)
    {
        if (!_countedThisPass)
        {
            _countedThisPass = true;
            _passesSinceWarning++;
        }

        if (runningFor > _longestSinceWarning)
        {
            _longestSinceWarning = runningFor;
        }

        passes = _passesSinceWarning;
        longest = _longestSinceWarning;
        if (_lastWarningUtc is { } last && nowUtc - last < MinGap)
        {
            return false;
        }

        /* Passes are single-flight and this runs only while one overruns, so a count of 0 at a due Warning means the pass counted in an earlier window is still running. */
        passes = Math.Max(_passesSinceWarning, 1);
        _lastWarningUtc = nowUtc;
        _passesSinceWarning = 0;
        _longestSinceWarning = TimeSpan.Zero;
        return true;
    }
}
