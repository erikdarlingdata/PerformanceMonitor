/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Service;

/// <summary>The longest single checkpoint sync a <see cref="CheckpointSyncSampler"/> window saw.</summary>
/// <param name="SampledUtc">When the sample that saw it was taken, UTC. The checkpoint had finished by then, within
/// the sampling interval before it.</param>
/// <param name="SyncMs">Milliseconds of sync time that finished since the sample before it.</param>
internal readonly record struct CheckpointSyncMax(DateTime SampledUtc, long SyncMs);

/// <summary>
/// One checkpoint sync a <see cref="CheckpointSyncSampler"/> saw finish (#9549): the sync time that finished between two
/// consecutive samples of the cumulative counter. The Store Checkpointer Pressure self-alert asks whether a store read or a
/// collector store write suffered while it ran.
/// </summary>
/// <param name="PreviousSampleUtc">When the sample before it was taken, UTC. The checkpoint ended after this.</param>
/// <param name="SampledUtc">When the sample that saw it was taken, UTC. The checkpoint had ended by this.</param>
/// <param name="SyncMs">Milliseconds of sync time that finished between the two samples.</param>
internal readonly record struct CheckpointSync(DateTime PreviousSampleUtc, DateTime SampledUtc, long SyncMs)
{
    /// <summary>
    /// The earliest the sync can have started: it ended after <see cref="PreviousSampleUtc"/>, so it started no earlier than that
    /// minus its length. The span to <see cref="SampledUtc"/> holds the whole sync and up to a sampling interval that was not sync.
    /// </summary>
    public DateTime StartedUtc => PreviousSampleUtc.AddMilliseconds(-SyncMs);

    /// <summary>True when an operation that ran from <paramref name="startedUtc"/> to <paramref name="endedUtc"/> overlaps
    /// the span the sync ran in (both ends inclusive).</summary>
    public bool Overlaps(DateTime startedUtc, DateTime endedUtc) =>
        startedUtc <= SampledUtc && endedUtc >= StartedUtc;
}

/// <summary>
/// Finds each checkpoint sync inside a window, and the longest, from once-a-minute reads of the checkpointer's CUMULATIVE sync
/// time (#4823). The hourly rows give an hour's total and an average per checkpoint, which hides which minute one long sync ran
/// in. The Store Checkpointer Pressure self-alert fires when a store read or write suffered inside a sync that ran for at least
/// the read deadline (#9549).
///
/// <para>Only the sync delta is used, with no checkpoint count: PostgreSQL adds a checkpoint's whole sync time to
/// <c>sync_time</c> when it ENDS, while <c>num_timed</c> counts it when it STARTS (and skipped ones on 17), so pairing the two
/// misattributes. A minute's delta is one checkpoint's sync, or the sum of two that ended in the same minute, so it can only
/// over-report.</para>
///
/// <para><see cref="Observe"/> keeps the previous cumulative value. A value at or above it yields the difference, and the
/// largest is the window maximum. A value BELOW it is a restart or a statistics reset: it becomes the new baseline and states
/// no difference, never a negative or a clamped zero. The first sample only sets the baseline. <see cref="TakeWindowMax"/>
/// returns the maximum and clears it but keeps the baseline. A minute with no sync finished is a measured zero, so null means
/// only that no difference was taken.</para>
///
/// <para>Each difference above zero is also one <see cref="CheckpointSync"/>, moved by <see cref="TakeWindowMax"/> to
/// <see cref="TakenSyncs"/>. A window that is not taken keeps its syncs. The list holds at most
/// <see cref="MaxWindowSyncs"/>, the newest.</para>
///
/// <para>The worker's minute loop (<see cref="Observe"/>) and hourly evaluation (<see cref="TakeWindowMax"/>) share one
/// instance under one lock. In memory only: a restart starts a new baseline.</para>
/// </summary>
internal sealed class CheckpointSyncSampler
{
    private readonly object _gate = new();
    /// <summary>The most syncs one window keeps: one per minute for a day.</summary>
    internal const int MaxWindowSyncs = 1440;

    private long? _previousSyncMs;
    private DateTime _previousSampledUtc;
    private CheckpointSyncMax? _windowMax;
    private List<CheckpointSync> _windowSyncs = new();
    private IReadOnlyList<CheckpointSync> _takenSyncs = Array.Empty<CheckpointSync>();

    /// <summary>Records one read of the cumulative sync time, in milliseconds, taken at <paramref name="sampledUtc"/>.</summary>
    public void Observe(DateTime sampledUtc, long syncTimeMs)
    {
        lock (_gate)
        {
            var previous = _previousSyncMs;
            var previousSampledUtc = _previousSampledUtc;
            _previousSyncMs = syncTimeMs;
            _previousSampledUtc = sampledUtc;

            /* The first sample, or a counter that fell (a restart or a statistics reset): a new baseline, no difference. */
            if (previous is not long before || syncTimeMs < before)
            {
                return;
            }

            var finished = syncTimeMs - before;
            if (_windowMax is not CheckpointSyncMax held || finished > held.SyncMs)
            {
                _windowMax = new CheckpointSyncMax(sampledUtc, finished);
            }

            /* A minute in which no sync time finished is not a sync. */
            if (finished > 0)
            {
                if (_windowSyncs.Count == MaxWindowSyncs)
                {
                    _windowSyncs.RemoveAt(0);
                }

                _windowSyncs.Add(new CheckpointSync(previousSampledUtc, sampledUtc, finished));
            }
        }
    }

    /// <summary>Returns the window maximum, or null when no difference was taken in the window, and clears it. The
    /// window's syncs move to <see cref="TakenSyncs"/> in the same step, so the two describe one window.</summary>
    public CheckpointSyncMax? TakeWindowMax()
    {
        lock (_gate)
        {
            var taken = _windowMax;
            _windowMax = null;
            _takenSyncs = _windowSyncs;
            _windowSyncs = new List<CheckpointSync>();
            return taken;
        }
    }

    /// <summary>The syncs of the window <see cref="TakeWindowMax"/> last took, oldest first. Empty before the first
    /// take and for a window in which no sync finished.</summary>
    public IReadOnlyList<CheckpointSync> TakenSyncs()
    {
        lock (_gate)
        {
            return _takenSyncs;
        }
    }
}
