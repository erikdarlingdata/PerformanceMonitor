/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The store statement history's pure parts (#5097): the epoch decision and the SQL text's shape. No store.</summary>
public sealed class StoreStatementHistoryTests
{
    private static readonly DateTime Previous = new(2026, 1, 1, 10, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public void NoPreviousCapture_Rebaselines() =>
        Assert.Equal(StoreStatementHistory.Epoch.Rebaseline, StoreStatementHistory.DecideEpoch(null, null, Previous));

    [Fact]
    public void TheSameStamp_IsTheSameEpoch() =>
        Assert.Equal(StoreStatementHistory.Epoch.SameEpoch, StoreStatementHistory.DecideEpoch(Previous, Previous.AddDays(-3), Previous.AddDays(-3)));

    [Fact]
    public void BothStampsAbsent_IsTheSameEpoch() =>
        Assert.Equal(StoreStatementHistory.Epoch.SameEpoch, StoreStatementHistory.DecideEpoch(Previous, null, null));

    [Fact]
    public void AStampAfterThePreviousCapture_IsAResetInsideTheInterval() =>
        Assert.Equal(StoreStatementHistory.Epoch.ResetInsideInterval, StoreStatementHistory.DecideEpoch(Previous, Previous.AddDays(-3), Previous.AddMinutes(20)));

    [Fact]
    public void AStampBeforeThePreviousCapture_ThatDiffers_Rebaselines() =>
        Assert.Equal(StoreStatementHistory.Epoch.Rebaseline, StoreStatementHistory.DecideEpoch(Previous, Previous.AddDays(-3), Previous.AddDays(-1)));

    [Fact]
    public void AStampThatVanished_Rebaselines() =>
        Assert.Equal(StoreStatementHistory.Epoch.Rebaseline, StoreStatementHistory.DecideEpoch(Previous, Previous.AddDays(-3), null));

    [Fact]
    public void TheRetentionDeletes_AreOnCaptureTime_AndTheBaselineIsNeverPurged()
    {
        Assert.Matches(@"WHERE capture_time < \$1", StoreStatementHistory.HistoryRetentionDeleteSql);
        Assert.Matches(@"WHERE capture_time < \$1", StoreStatementHistory.CaptureRetentionDeleteSql);
        Assert.Equal(90, StoreStatementHistory.RetentionDays);
        Assert.Equal(100, StoreStatementHistory.TopStatements);
    }




    [Fact]
    public void TheReadyCheck_AlsoRequiresTheExtensionLoadedAndTheTempPrivilege()
    {
        Assert.Contains("name = 'pg_stat_statements.max'", StoreStatementHistory.ReaderReadySql, StringComparison.Ordinal);
        Assert.Contains("has_database_privilege(current_database(), 'TEMP')", StoreStatementHistory.ReaderReadySql, StringComparison.Ordinal);
        Assert.Contains("a.queryid, a.role_name", StoreStatementHistory.SnapshotSql, StringComparison.Ordinal);
        Assert.Contains("$6::integer", StoreStatementHistory.SnapshotSql, StringComparison.Ordinal);
    }
}
