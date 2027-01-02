/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Alerting;

/// <summary>Where an <see cref="AlertThresholdKey"/> can be overridden (#5910).</summary>
public enum AlertThresholdScope
{
    /// <summary>Per server only: the check compares one server-level value against the threshold.</summary>
    Server,

    /// <summary>
    /// Per server, and per database on that server: the check compares each database's own row against the
    /// threshold, so a database can carry its own value.
    /// </summary>
    ServerAndDatabase
}

/// <summary>
/// The registry of tunable alert thresholds (#5910): one key per tunable integer member of
/// <see cref="IAlertEngineSettings"/>, named exactly as that member. <see cref="AlertEngine"/> reads each through
/// <see cref="IAlertThresholdOverrides.Resolve"/>. Nothing enforces that a new tunable
/// member gets a key.
/// </summary>
public enum AlertThresholdKey
{
    CpuThresholdPercent,
    BlockingCountThreshold,
    BlockingWaitSecondsThreshold,
    DeadlockCountThreshold,
    RunnableQueueWarningPerScheduler,
    RunnableQueueCriticalPerScheduler,
    WaitPileupWarningRequests,
    WaitPileupCriticalRequests,
    WaitPileupWindowMinutes,
    ClientTimeoutsWarningPerMinute,
    ClientTimeoutsCriticalPerMinute,
    LongRunningQueryThresholdMinutes,
    TempDbSpaceThresholdPercent,
    TempDbLogSpaceThresholdPercent,
    LowDiskThresholdPercent,
    LowDiskThresholdGb,
    DiskCriticalFreePercent,
    DiskCriticalFreeGb,
    PvsThresholdPercent,
    PvsFloorGb,
    FileGrowthRiseMb,
    FileGrowthVolumePercent,
    FileGrowthLookbackMinutes,
    LongRunningJobMultiplier,
    LongRunningJobMaxMinutes,
    FailedJobLookbackMinutes
}

/// <summary>The scope of each <see cref="AlertThresholdKey"/> and the
/// one place the engine reads a key's global value (#5910).</summary>
public static class AlertThresholdKeys
{
    /// <summary>
    /// The scope each key can take. Database scope is given only where the engine compares the threshold against
    /// one database's row: the version store (PVS) alert and the file growth alert. Every other check compares a
    /// server-level figure or a value the read filters on before any database is seen.
    /// </summary>
    public static IReadOnlyDictionary<AlertThresholdKey, AlertThresholdScope> Scopes { get; } =
        new Dictionary<AlertThresholdKey, AlertThresholdScope>
        {
            [AlertThresholdKey.CpuThresholdPercent] = AlertThresholdScope.Server,
            [AlertThresholdKey.BlockingCountThreshold] = AlertThresholdScope.Server,
            [AlertThresholdKey.BlockingWaitSecondsThreshold] = AlertThresholdScope.Server,
            [AlertThresholdKey.DeadlockCountThreshold] = AlertThresholdScope.Server,
            [AlertThresholdKey.RunnableQueueWarningPerScheduler] = AlertThresholdScope.Server,
            [AlertThresholdKey.RunnableQueueCriticalPerScheduler] = AlertThresholdScope.Server,
            [AlertThresholdKey.WaitPileupWarningRequests] = AlertThresholdScope.Server,
            [AlertThresholdKey.WaitPileupCriticalRequests] = AlertThresholdScope.Server,
            [AlertThresholdKey.WaitPileupWindowMinutes] = AlertThresholdScope.Server,
            [AlertThresholdKey.ClientTimeoutsWarningPerMinute] = AlertThresholdScope.Server,
            [AlertThresholdKey.ClientTimeoutsCriticalPerMinute] = AlertThresholdScope.Server,
            [AlertThresholdKey.LongRunningQueryThresholdMinutes] = AlertThresholdScope.Server,
            [AlertThresholdKey.TempDbSpaceThresholdPercent] = AlertThresholdScope.Server,
            [AlertThresholdKey.TempDbLogSpaceThresholdPercent] = AlertThresholdScope.Server,
            [AlertThresholdKey.LowDiskThresholdPercent] = AlertThresholdScope.Server,
            [AlertThresholdKey.LowDiskThresholdGb] = AlertThresholdScope.Server,
            [AlertThresholdKey.DiskCriticalFreePercent] = AlertThresholdScope.Server,
            [AlertThresholdKey.DiskCriticalFreeGb] = AlertThresholdScope.Server,
            [AlertThresholdKey.PvsThresholdPercent] = AlertThresholdScope.ServerAndDatabase,
            [AlertThresholdKey.PvsFloorGb] = AlertThresholdScope.ServerAndDatabase,
            [AlertThresholdKey.FileGrowthRiseMb] = AlertThresholdScope.ServerAndDatabase,
            [AlertThresholdKey.FileGrowthVolumePercent] = AlertThresholdScope.ServerAndDatabase,
            [AlertThresholdKey.FileGrowthLookbackMinutes] = AlertThresholdScope.Server,
            [AlertThresholdKey.LongRunningJobMultiplier] = AlertThresholdScope.Server,
            [AlertThresholdKey.LongRunningJobMaxMinutes] = AlertThresholdScope.Server,
            [AlertThresholdKey.FailedJobLookbackMinutes] = AlertThresholdScope.Server,
        };

    /// <summary>The scope <paramref name="key"/> can take.</summary>
    public static AlertThresholdScope ScopeOf(AlertThresholdKey key) =>
        Scopes.TryGetValue(key, out var scope)
            ? scope
            : throw new ArgumentOutOfRangeException(nameof(key), key, "Not in the threshold registry.");

    /// <summary>
    /// The global value of <paramref name="key"/>. The engine reads a tunable member only through this switch, so a
    /// census test can hold that it never reads one around <see cref="IAlertThresholdOverrides.Resolve"/>.
    /// </summary>
    public static int GlobalValue(this IAlertEngineSettings settings, AlertThresholdKey key) => key switch
    {
        AlertThresholdKey.CpuThresholdPercent => settings.CpuThresholdPercent,
        AlertThresholdKey.BlockingCountThreshold => settings.BlockingCountThreshold,
        AlertThresholdKey.BlockingWaitSecondsThreshold => settings.BlockingWaitSecondsThreshold,
        AlertThresholdKey.DeadlockCountThreshold => settings.DeadlockCountThreshold,
        AlertThresholdKey.RunnableQueueWarningPerScheduler => settings.RunnableQueueWarningPerScheduler,
        AlertThresholdKey.RunnableQueueCriticalPerScheduler => settings.RunnableQueueCriticalPerScheduler,
        AlertThresholdKey.WaitPileupWarningRequests => settings.WaitPileupWarningRequests,
        AlertThresholdKey.WaitPileupCriticalRequests => settings.WaitPileupCriticalRequests,
        AlertThresholdKey.WaitPileupWindowMinutes => settings.WaitPileupWindowMinutes,
        AlertThresholdKey.ClientTimeoutsWarningPerMinute => settings.ClientTimeoutsWarningPerMinute,
        AlertThresholdKey.ClientTimeoutsCriticalPerMinute => settings.ClientTimeoutsCriticalPerMinute,
        AlertThresholdKey.LongRunningQueryThresholdMinutes => settings.LongRunningQueryThresholdMinutes,
        AlertThresholdKey.TempDbSpaceThresholdPercent => settings.TempDbSpaceThresholdPercent,
        AlertThresholdKey.TempDbLogSpaceThresholdPercent => settings.TempDbLogSpaceThresholdPercent,
        AlertThresholdKey.LowDiskThresholdPercent => settings.LowDiskThresholdPercent,
        AlertThresholdKey.LowDiskThresholdGb => settings.LowDiskThresholdGb,
        AlertThresholdKey.DiskCriticalFreePercent => settings.DiskCriticalFreePercent,
        AlertThresholdKey.DiskCriticalFreeGb => settings.DiskCriticalFreeGb,
        AlertThresholdKey.PvsThresholdPercent => settings.PvsThresholdPercent,
        AlertThresholdKey.PvsFloorGb => settings.PvsFloorGb,
        AlertThresholdKey.FileGrowthRiseMb => settings.FileGrowthRiseMb,
        AlertThresholdKey.FileGrowthVolumePercent => settings.FileGrowthVolumePercent,
        AlertThresholdKey.FileGrowthLookbackMinutes => settings.FileGrowthLookbackMinutes,
        AlertThresholdKey.LongRunningJobMultiplier => settings.LongRunningJobMultiplier,
        AlertThresholdKey.LongRunningJobMaxMinutes => settings.LongRunningJobMaxMinutes,
        AlertThresholdKey.FailedJobLookbackMinutes => settings.FailedJobLookbackMinutes,
        _ => throw new ArgumentOutOfRangeException(nameof(key), key, "Not in the threshold registry."),
    };
}
