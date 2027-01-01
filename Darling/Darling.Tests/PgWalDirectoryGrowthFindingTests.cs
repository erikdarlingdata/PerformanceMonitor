/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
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
            walBytes, 100, walReadable, null, null, true, null, null, true, false, null, true, null);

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

    /// <summary>#13477: a backlog nobody could list gives another archiver line than an empty one.</summary>
    [Fact]
    public void AnUnreadableArchiveStatus_IsNotAnArchiverThatKeepsUp()
    {
        string Text(bool readable, long? ready)
        {
            var decision = PgTargetWalDirectoryGrowthFinding.Decide([Row(20, 2 * Gib), Row(0, 6 * Gib, ready: ready, archiveReadable: readable)]);
            return PgTargetAdvice.Compose(PgTargetFactKeys.WalDirectoryGrowth, Lookup(PgTargetWalDirectoryGrowthFinding.ToFact(decision!, serverId: 7)))!.Investigation;
        }

        Assert.Contains("keeping up", Text(readable: true, ready: 0), StringComparison.Ordinal);
        Assert.DoesNotContain("keeping up", Text(readable: false, ready: null), StringComparison.Ordinal);
        Assert.Contains("archive_status", Text(readable: false, ready: null), StringComparison.Ordinal);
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

    /// <summary>#14442: the slot is named only when it holds at least half of the growth, beyond the first size, and still holds WAL at all.</summary>
    [Theory]
    [InlineData(0.2, 3, 2.8, false, PgTargetScorer.WalStatusExtended, true)]
    [InlineData(0.2, 3, 0.1, false, PgTargetScorer.WalStatusExtended, false)]
    [InlineData(0.2, 3, 2.8, true, PgTargetScorer.WalStatusExtended, false)]
    [InlineData(0.2, 3, 2.8, false, PgTargetScorer.WalStatusLost, false)]
    [InlineData(8, 14, 13, false, PgTargetScorer.WalStatusExtended, true)]
    [InlineData(8, 14, 4, false, PgTargetScorer.WalStatusExtended, false)]
    [InlineData(8, 14, 13, false, PgTargetScorer.WalStatusUnreserved, false)]
    [InlineData(8, 14, 13, false, PgTargetScorer.WalStatusExtended, true, true)]
    public void TheSlotThatHoldsTheGrowth_IsNamed_AndASmallGoneOrLostOneIsNot(
        double firstGib, double latestGib, double retainedGib, bool gone, int walStatus, bool named, bool active = false)
    {
        const string SlotName = "abandoned_cdc";
        var facts = Lookup(PgTargetWalDirectoryGrowthFinding.ToFact(
            PgTargetWalDirectoryGrowthFinding.Decide([Row(20, (long)(firstGib * Gib)), Row(0, (long)(latestGib * Gib))])!, 7));
        facts[PgTargetFactKeys.SlotRetention] = new Fact
        {
            Key = PgTargetFactKeys.SlotRetention,
            ObjectName = SlotName,
            Value = retainedGib * Gib,
            Metadata = new Dictionary<string, double>
            {
                [PgTargetScorer.SlotRetainedBytesKey] = retainedGib * Gib,
                [PgTargetScorer.SlotActiveKey] = active ? 1 : 0,
                [PgTargetScorer.SlotGoneKey] = gone ? 1 : 0,
                [PgTargetScorer.SlotWalStatusKey] = walStatus,
            },
        };

        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.WalDirectoryGrowth, facts)!;

        Assert.Equal(named, advice.Headline.Contains(SlotName, StringComparison.Ordinal));
        Assert.Equal(named, advice.Investigation.Contains(SlotName, StringComparison.Ordinal));
        var inRemediation = advice.Remediation.IndexOf(SlotName, StringComparison.Ordinal);
        Assert.Equal(named, inRemediation >= 0);
        Assert.Equal(named && !active, advice.Remediation.Contains("pg_drop_replication_slot", StringComparison.Ordinal));
        Assert.True(inRemediation < advice.Remediation.IndexOf("get_pg_disk_usage", StringComparison.Ordinal));
    }
}

/// <summary>
/// #12097: the stored snapshots the fact reads, through the same reader and window the collector uses. Over a migrated store, a snapshot older than the window is left out of the
/// baseline, and the growth is the newest snapshot minus the oldest inside it.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class PgWalDirectoryGrowthLiveTests
{
    [Fact]
    public async Task TheReaderWindow_BoundsTheBaseline_AndTheGrowthIsNewestMinusOldestInsideIt()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the WAL directory growth live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        const int serverId = 912097;
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, "walgrowth", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task InsertAsync(double hoursAgo, long walBytes) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_disk_usage (collection_id, collection_time, server_id, server_name, archive_mode, archive_ready_files, archive_status_readable, wal_dir_bytes, wal_dir_files, wal_readable)
VALUES ($1, $2, 912097, 'walgrowth', 'on', 12, true, $3, 100, true)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-hoursAgo)), walBytes);

        /* Five GiB two days ago is outside the 24 hour window: counting it as the baseline would turn 6 GiB at the end into a shrink. */
        await InsertAsync(48, 5 * Gib);
        await InsertAsync(20, 2 * Gib);
        await InsertAsync(10, 4 * Gib);
        await InsertAsync(0.5, 6 * Gib);

        var rows = await DarlingPgDiskUsageReader.ReadAsync(source, serverId, end.AddHours(-PgTargetWalDirectoryGrowthFinding.WindowHours), end, ct);

        var decision = PgTargetWalDirectoryGrowthFinding.Decide(rows);
        Assert.NotNull(decision);
        Assert.Equal(4 * Gib, decision!.GrowthBytes);
        var fact = PgTargetWalDirectoryGrowthFinding.ToFact(decision, serverId);
        Assert.Equal(12, fact.Metadata[PgTargetAdvice.WalArchiveReadyFilesKey]);
        Assert.Equal(19.5, fact.Metadata[PgTargetAdvice.WalSpanHoursKey]);
    }

    private const long Gib = 1024L * 1024 * 1024;
}
