/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12097: <c>PG_WAL_DIRECTORY_GROWTH</c>. The analysis result is the growth <c>get_pg_disk_usage</c> reports between the oldest and the newest snapshot of the
/// window, and fires only past both bars. A snapshot the role could not read, or a window with one snapshot, has no growth to state.
/// </summary>
public sealed class PgWalDirectoryGrowthFindingTests
{
    private const long Gib = 1024L * 1024 * 1024;
    private static readonly DateTime s_now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgDiskUsageReader.PgDiskUsageRow Row(
        double hoursAgo, long? walBytes, bool walReadable = true, string archiveMode = "on", long? ready = 0, bool archiveReadable = true) =>
        new(s_now.AddHours(-hoursAgo), archiveMode, 10, 0, null, null, null, null, ready, archiveReadable,
            walBytes, 100, walReadable, null, null, true, null, null, true, false, null, true);

    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };

    [Fact]
    public void AGrowthPastBothBars_Fires_WithTheSizesTheSpanAndTheBacklog()
    {
        var decision = PgTargetWalDirectoryGrowthFinding.Decide([Row(20, 2 * Gib), Row(10, 4 * Gib), Row(0, 6 * Gib, ready: 240)]);

        Assert.NotNull(decision);
        var fact = PgTargetWalDirectoryGrowthFinding.ToFact(decision!, serverId: 7);
        Assert.Equal(PgTargetFactKeys.WalDirectoryGrowth, fact.Key);
        Assert.Equal(4 * Gib, fact.Value);
        Assert.Equal(7, fact.ServerId);
        Assert.Equal(2 * Gib, fact.Metadata[PgTargetAdvice.WalFirstBytesKey]);
        Assert.Equal(6 * Gib, fact.Metadata[PgTargetAdvice.WalLatestBytesKey]);
        Assert.Equal(20, fact.Metadata[PgTargetAdvice.WalSpanHoursKey]);
        Assert.Equal(240, fact.Metadata[PgTargetAdvice.WalArchiveReadyFilesKey]);
    }

    [Fact]
    public void AGrowthBelowEitherBar_DoesNotFire()
    {
        /* Under one GiB, however large it is against a tiny start. */
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([Row(5, 16 * 1024 * 1024), Row(0, 800L * 1024 * 1024)]));
        /* Over one GiB, but under half again a large directory's size: a checkpoint cycle's swing. */
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([Row(5, 10 * Gib), Row(0, 12 * Gib)]));
        /* A directory that shrank. */
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([Row(5, 8 * Gib), Row(0, 2 * Gib)]));
    }

    [Fact]
    public void ASingleSnapshot_AnUnreadableOne_OrAnUnreadSize_HasNoGrowth()
    {
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([]));
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([Row(0, 6 * Gib)]));
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([Row(5, null, walReadable: false), Row(0, 6 * Gib)]));
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([Row(5, 1 * Gib), Row(0, 6 * Gib, walReadable: false)]));
        Assert.Null(PgTargetWalDirectoryGrowthFinding.Decide([Row(5, 1 * Gib), Row(0, null)]));
    }

    [Fact]
    public void TheFactScoresPastTheOrdinaryLine_AndTheAdviceNamesTheReadsToMakeNext()
    {
        var withBacklog = PgTargetWalDirectoryGrowthFinding.ToFact(
            PgTargetWalDirectoryGrowthFinding.Decide([Row(20, 2 * Gib), Row(0, 6 * Gib, ready: 240)])!, 7);
        var archivingOff = PgTargetWalDirectoryGrowthFinding.ToFact(
            PgTargetWalDirectoryGrowthFinding.Decide([Row(20, 2 * Gib, archiveMode: "off"), Row(0, 6 * Gib, archiveMode: "off")])!, 7);

        Assert.Equal(PgTargetScorer.WalDirectoryGrowthSeverity, PgTargetScorer.ScoreBase(withBacklog));
        Assert.True(PgTargetScorer.WalDirectoryGrowthSeverity > 0.5);
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.WalDirectoryGrowth));
        Assert.Null(PgTargetFactKeys.ConfigPgSettingName(PgTargetFactKeys.WalDirectoryGrowth));

        var advice = PgTargetAdvice.Compose(withBacklog.Key, Lookup(withBacklog));
        Assert.NotNull(advice);
        Assert.Contains("grew by 4 GB", advice!.Headline);
        Assert.Contains("240 segments waiting", advice.Investigation);
        Assert.Contains("get_pg_disk_usage", advice.Remediation);
        Assert.Contains("Archiving is off", PgTargetAdvice.Compose(archivingOff.Key, Lookup(archivingOff))!.Investigation);

        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.WalDirectoryGrowth));
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.WalDirectoryGrowth)!, r => r.Tool == "get_pg_replication_slots");
    }
}
