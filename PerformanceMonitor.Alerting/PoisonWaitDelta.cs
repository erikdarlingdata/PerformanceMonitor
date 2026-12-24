/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One poison wait type's delta since the previous collection. Shared by Lite and the Dashboard through a global
/// using alias.
/// <para>The shared <see cref="AlertEngine"/> reads <see cref="PoisonWaitAccumulation"/> instead (#3539). The deprecated
/// Dashboard's alert loop and <see cref="AlertContextBuilders.BuildPoisonWaitContext"/> still use this type.</para>
/// </summary>
public class PoisonWaitDelta
{
    public string WaitType { get; set; } = "";
    public long DeltaMs { get; set; }
    public long DeltaTasks { get; set; }
    public double AvgMsPerWait { get; set; }

    /// <summary>
    /// The wait_stats row's own collection_time, the collector's cadence and not the alert engine's. AlertEngine keys
    /// its re-fire decision on it: the cooldown and the collector's cadence are independent clocks, and re-reading the
    /// same still-uncollected row is the identical delta surfacing twice, not a new observation (unlike CPU, which is
    /// resampled every sweep).
    /// </summary>
    public DateTime CollectionTime { get; set; }
}
