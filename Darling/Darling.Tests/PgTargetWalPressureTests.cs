/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12136: <c>PG_WAL_BUFFERS_FULL</c> and <c>PG_BACKEND_FSYNC</c>, the two write-pressure counters the checkpoint fact does not
/// grade. The fact collector differences <c>pg_write_stats</c> over a planted four-hour window, the scorer grades the fact it
/// returns, and the advice composes from it. Each live test fails on the old code, which emitted neither key.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetWalPressureTests
{
    private const string BusyName = "darling-pg-wal-pressure-busy";
    private static readonly int BusyId = ServerIdHelper.GetDeterministicHashCode(BusyName);
    private const string ResetName = "darling-pg-wal-pressure-reset";
    private static readonly int ResetId = ServerIdHelper.GetDeterministicHashCode(ResetName);
    private const string ModernName = "darling-pg-wal-pressure-modern";
    private static readonly int ModernId = ServerIdHelper.GetDeterministicHashCode(ModernName);
    private const string TimedName = "darling-pg-wal-pressure-timed";
    private static readonly int TimedId = ServerIdHelper.GetDeterministicHashCode(TimedName);
    private const string RestartName = "darling-pg-wal-pressure-restart";
    private static readonly int RestartId = ServerIdHelper.GetDeterministicHashCode(RestartName);
    private const string ConfigName = "darling-pg-wal-pressure-config";
    private static readonly int ConfigId = ServerIdHelper.GetDeterministicHashCode(ConfigName);
    private const string CapName = "darling-pg-wal-pressure-cap";
    private static readonly int CapId = ServerIdHelper.GetDeterministicHashCode(CapName);
    private const string FlushName = "darling-pg-wal-pressure-flush";
    private static readonly int FlushId = ServerIdHelper.GetDeterministicHashCode(FlushName);

    [Fact]
    public async Task WalBuffersFull_RisingEveryMinute_IsAFinding_WithTheRateTheRecordsAndTimingOffNamed()
    {
        /* PostgreSQL 16, five wal_buffers_full a minute, 100 WAL syncs a minute with the times left at zero (track_wal_io_timing off),
           and 3 backend fsyncs a minute. */
        var facts = await CollectAsync(BusyId, BusyName, major: 16, fullPerMinute: 5, fsyncPerMinute: 3, syncPerMinute: 100, syncMsPerMinute: 0, eventAtMinute: int.MaxValue);

        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(1200, full.Metadata["wal_buffers_full"]);
        Assert.Equal(300.0, full.Value, precision: 6);               // 1,200 over four hours
        Assert.Equal(240, full.Metadata["full_intervals"]);
        Assert.True(full.Metadata["wal_records"] > 0);
        Assert.True(full.Metadata["full_per_million_records"] > 0);
        Assert.Equal(1, full.Metadata["wal_io_timing_off"]);
        Assert.False(full.Metadata.ContainsKey("avg_wal_sync_ms"));
        Assert.Equal(PgTargetSources.WriteSource, full.Source);

        /* 300 an hour is past the 60 an hour line and short of 3,600: a finding on the ramp. */
        var severity = PgTargetScorer.ScoreBase(full);
        Assert.InRange(severity, 0.5, 0.6);

        var fsync = Assert.Single(facts, f => f.Key == PgTargetFactKeys.BackendFsync);
        Assert.Equal(720, fsync.Value);
        Assert.Equal(1.0, PgTargetScorer.ScoreBase(fsync));
        Assert.Equal(1, fsync.Metadata["threshold_lineage"]);
    }

    [Fact]
    public async Task WalBuffersFull_AtTheAutoTuneCap_ScoresNothing_AndWithoutASnapshotValueIsNotEmitted()
    {
        /* The busy run's rate (300 an hour) with wal_buffers at 16 MB (2048 of 8kB), the auto-tune cap: not emitted, so nothing scores.
           The fsync fact beside it is unaffected. */
        var atCap = await CollectAsync(CapId, CapName, major: 16, fullPerMinute: 5, fsyncPerMinute: 3, syncPerMinute: 100, syncMsPerMinute: 0, eventAtMinute: int.MaxValue,
            config: [("wal_buffers", "2048", "8kB")]);
        Assert.DoesNotContain(atCap, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Contains(atCap, f => f.Key == PgTargetFactKeys.BackendFsync);

        /* A snapshot that holds other settings but no wal_buffers value: nothing to compare, so not emitted either. */
        var noValue = await CollectAsync(CapId, CapName, major: 16, fullPerMinute: 5, fsyncPerMinute: 0, syncPerMinute: 100, syncMsPerMinute: 0, eventAtMinute: int.MaxValue,
            config: [("track_wal_io_timing", "off", null)]);
        Assert.DoesNotContain(noValue, f => f.Key == PgTargetFactKeys.WalBuffersFull);
    }

    [Fact]
    public async Task WalBuffersFull_WithSyncTimes_StatesTheAverageSyncTime()
    {
        /* 50 syncs and 200 ms of sync time a minute: 4 ms a sync. */
        var facts = await CollectAsync(TimedId, TimedName, major: 16, fullPerMinute: 2, fsyncPerMinute: 0, syncPerMinute: 50, syncMsPerMinute: 200, eventAtMinute: int.MaxValue);

        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(4.0, full.Metadata["avg_wal_sync_ms"], precision: 6);
        Assert.False(full.Metadata.ContainsKey("wal_io_timing_off"));
        Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.BackendFsync);   // a flat counter emits nothing
    }

    /// <summary>#13615: 12,000 syncs, half of them at 4 ms while track_wal_io_timing was on and half untimed. Minutes from the window's start.
    /// In the last case another node answers from minute 124, between the two settings, and the step to it counts no sync (#13421).</summary>
    [Theory]
    [InlineData(120, 240, "-60 off,110 off,120 on,240 on", 6_000)]
    [InlineData(0, 120, "-60 on,120 on,130 off,240 off", 6_000)]
    [InlineData(60, 120, "-60 off,50 off,60 on,120 on,130 off,240 off", 3_000)]
    [InlineData(120, 240, "", 6_000)]
    [InlineData(0, 120, "-60 on,120 on,130 off,240 off", 6_000, 125)]
    public async Task WalBuffersFull_WhenTimingWasSwitched_AveragesTheTimedSyncs(int timedFrom, int timedTo, string history, int timedSyncs, int nodeFrom = int.MaxValue)
    {
        var facts = await CollectAsync(TimedId, TimedName, major: 16, fullPerMinute: 2, fsyncPerMinute: 0, syncPerMinute: 50, syncMsPerMinute: 200, eventAtMinute: nodeFrom,
            syncTimedFrom: timedFrom, syncTimedTo: timedTo, walTimingHistory: history);

        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(4.0, full.Metadata["avg_wal_sync_ms"], precision: 6);
        Assert.Equal(timedSyncs, full.Metadata["timed_wal_sync_count"]);
        Assert.Equal(50 * (nodeFrom == int.MaxValue ? 240 : 239), full.Metadata["wal_sync_count"]);
        Assert.Equal(nodeFrom != int.MaxValue, full.Metadata.ContainsKey("io_timing_change_1_other_node"));
        Assert.False(full.Metadata.ContainsKey("wal_io_timing_off"));
        var text = PgTargetAdvice.Compose(PgTargetFactKeys.WalBuffersFull, new Dictionary<string, Fact> { [PgTargetFactKeys.WalBuffersFull] = full })!.Investigation;
        Assert.Contains(timedSyncs.ToString("N0", System.Globalization.CultureInfo.InvariantCulture), text, StringComparison.Ordinal);
        Assert.Equal(history.Length > 0, full.Metadata.ContainsKey("io_timing_change_1_seen_unix"));
        if (history.Length > 0)
        {
            var seen = DateTimeOffset.FromUnixTimeSeconds((long)full.Metadata["io_timing_change_1_seen_unix"]);
            Assert.Contains(seen.ToString("HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture), text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Counters_AreLeftOutAcrossAReset_SoARewoundOrJumpedCounterIsNeverPressure()
    {
        /* A statistics reset 60 minutes in, with a +1,000 jump planted on that interval beside the real 5 a minute: the guard drops the
           interval, so only the other 239 count. */
        var facts = await CollectAsync(ResetId, ResetName, major: 16, fullPerMinute: 5, fsyncPerMinute: 2, syncPerMinute: 0, syncMsPerMinute: 0, eventAtMinute: 60);

        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(239 * 5, full.Metadata["wal_buffers_full"]);
        Assert.Equal(1, full.Metadata["wal_reset_count"]);
        var fsync = Assert.Single(facts, f => f.Key == PgTargetFactKeys.BackendFsync);
        Assert.Equal(239 * 2, fsync.Value);
        Assert.Equal(1, fsync.Metadata["bgwriter_reset_count"]);
    }

    [Fact]
    public async Task OnPostgres18_NoBackendFsyncFact_AndTheSyncTimeIsSaidToLiveInPgStatIo()
    {
        /* PostgreSQL 18 stores NULL for buffers_backend_fsync and the WAL times: the fact is absent, not zero, and the sync time is not invented. */
        var facts = await CollectAsync(ModernId, ModernName, major: 18, fullPerMinute: 5, fsyncPerMinute: null, syncPerMinute: null, syncMsPerMinute: null, eventAtMinute: int.MaxValue);

        Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.BackendFsync);
        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(1, full.Metadata["wal_io_timing_in_pg_stat_io"]);
        Assert.False(full.Metadata.ContainsKey("avg_wal_sync_ms"));
    }

    [Fact]
    public void WalBuffersFull_NeedsASustainedRise_AndBackendFsyncIsAnyRise()
    {
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(Full(perHour: 5000, intervals: 2)));
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(Full(perHour: 59, intervals: 50)));
        Assert.Equal(0.5, PgTargetScorer.ScoreBase(Full(perHour: 60, intervals: 3)), precision: 9);
        Assert.Equal(1.0, PgTargetScorer.ScoreBase(Full(perHour: 3600, intervals: 50)), precision: 9);

        /* At the 16 MB auto-tune cap, or with no snapshot value, the same busy rate is not graded. */
        var atCap = Full(perHour: 3600, intervals: 50);
        atCap.Metadata["wal_buffers_bytes"] = 16.0 * 1024 * 1024;
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(atCap));
        var noSnapshot = Full(perHour: 3600, intervals: 50);
        noSnapshot.Metadata.Remove("wal_buffers_bytes");
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(noSnapshot));

        Assert.Equal(1.0, PgTargetScorer.ScoreBase(new Fact { Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.BackendFsync, Value = 1 }));
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(new Fact { Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.BackendFsync, Value = 0 }));
    }

    [Fact]
    public void Advice_TellsTheTwoApartFromCheckpointPressure_AndStatesCostsAndTheTimingGap()
    {
        var full = Full(perHour: 300, intervals: 240);
        full.Metadata["wal_io_timing_off"] = 1;
        var block = PgTargetAdvice.Compose(PgTargetFactKeys.WalBuffersFull, new Dictionary<string, Fact> { [PgTargetFactKeys.WalBuffersFull] = full })!;
        Assert.Contains("not checkpoint pressure", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("track_wal_io_timing is off", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("8 MB now, under the 16 MB auto-tune cap", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("wal_buffers = '16MB'", block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("wal_buffers = -1, or", block.Remediation, StringComparison.Ordinal);   // shared_buffers is not known
        Assert.Contains("restart", block.Remediation, StringComparison.Ordinal);

        var timed = Full(perHour: 300, intervals: 240);
        timed.Metadata["avg_wal_sync_ms"] = 4.0;
        timed.Metadata["wal_sync_count"] = 12000;
        var timedBlock = PgTargetAdvice.Compose(PgTargetFactKeys.WalBuffersFull, new Dictionary<string, Fact> { [PgTargetFactKeys.WalBuffersFull] = timed })!;
        Assert.Contains("averaged 4 ms", timedBlock.Investigation, StringComparison.Ordinal);

        /* Few timed syncs: the average and its count stay, the conclusion about the disk goes. */
        foreach (var (timedSyncs, pointsAtTheDisk) in new[] { (99, false), (100, true) })
        {
            timed.Metadata["timed_wal_sync_count"] = timedSyncs;
            var few = PgTargetAdvice.Compose(PgTargetFactKeys.WalBuffersFull, new Dictionary<string, Fact> { [PgTargetFactKeys.WalBuffersFull] = timed })!.Investigation;
            Assert.Contains("averaged 4 ms", few, StringComparison.Ordinal);
            Assert.Contains($"{timedSyncs} of the 12,000", few, StringComparison.Ordinal);
            Assert.Equal(pointsAtTheDisk, few.Contains("WAL disk", StringComparison.Ordinal));
        }

        var fsync = new Fact
        {
            Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.BackendFsync, Value = 12,
            Metadata = { ["backend_fsync"] = 12, ["fsync_per_hour"] = 3, ["fsync_intervals"] = 4 },
        };
        var fsyncBlock = PgTargetAdvice.Compose(PgTargetFactKeys.BackendFsync, new Dictionary<string, Fact> { [PgTargetFactKeys.BackendFsync] = fsync })!;
        Assert.Contains("rare and serious", fsyncBlock.Investigation, StringComparison.Ordinal);
        Assert.Contains("not checkpoint pressure", fsyncBlock.Investigation, StringComparison.Ordinal);
        Assert.Contains("checkpoint_completion_target", fsyncBlock.Remediation, StringComparison.Ordinal);
        Assert.Contains("no restart", fsyncBlock.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Counters_AreLeftOutAcrossARestartAndAGapOverThePolicy()
    {
        /* A postmaster restart at minute 30 and a 72 minute collector outage (rows 100 to 170 never written, the gap policy is one hour),
           each with its own counter movement: the restart interval carries a +1,000 jump, the outage interval carries 72 minutes of
           real counts (360). Neither is pressure. 241 in-window rows make 240 intervals, 71 rows are missing, so 169 remain, and
           the outage interval and the restart interval are two of them: 167 count. */
        var facts = await CollectAsync(RestartId, RestartName, major: 16, fullPerMinute: 5, fsyncPerMinute: 2, syncPerMinute: 0, syncMsPerMinute: 0,
            eventAtMinute: int.MaxValue, restartAtMinute: 30, gapFromMinute: 100, gapToMinute: 170);

        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(167 * 5, full.Metadata["wal_buffers_full"]);
        Assert.Equal(1, full.Metadata["postmaster_restart_count"]);
        Assert.Equal(0, full.Metadata["wal_reset_count"]);
        var fsync = Assert.Single(facts, f => f.Key == PgTargetFactKeys.BackendFsync);
        Assert.Equal(167 * 2, fsync.Value);
        Assert.Equal(1, fsync.Metadata["postmaster_restart_count"]);
    }

    [Fact]
    public async Task ConfigSnapshot_GivesTheWalBuffersSize_AndASnapshotThatSaysTimingIsOffBeatsTheCounts()
    {
        /* A snapshot three days old (past the one-day bound, so the read falls back to every retained snapshot) with wal_buffers = 1024 of
           8kB (8 MB, under the auto-tune cap) and track_wal_io_timing = off, beside 50 syncs and 200 ms of sync time a minute. The nonzero
           times would give a 4 ms average if the heuristic decided, so the snapshot has to win. */
        var facts = await CollectAsync(ConfigId, ConfigName, major: 16, fullPerMinute: 2, fsyncPerMinute: 0, syncPerMinute: 50, syncMsPerMinute: 200, eventAtMinute: int.MaxValue,
            config: [("wal_buffers", "1024", "8kB"), ("track_wal_io_timing", "off", null)], configAge: TimeSpan.FromDays(3));

        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(8.0 * 1024 * 1024, full.Metadata["wal_buffers_bytes"]);
        Assert.Equal(1, full.Metadata["wal_io_timing_off"]);
        Assert.False(full.Metadata.ContainsKey("avg_wal_sync_ms"));
        Assert.Equal(50 * 240, full.Metadata["wal_sync_count"]);
        Assert.Equal(3 * 24 * 60, full.Metadata["snapshot_age_minutes"], precision: 6);

        var block = PgTargetAdvice.Compose(PgTargetFactKeys.WalBuffersFull, new Dictionary<string, Fact> { [PgTargetFactKeys.WalBuffersFull] = full })!;
        Assert.Contains("wal_buffers is 8 MB now", block.Remediation, StringComparison.Ordinal);

        /* The times were recorded, so the text cannot say that the server took none. */
        Assert.Equal(200 * 240, full.Metadata["uncounted_op_time_ms"], precision: 6);
        Assert.DoesNotContain("did not time its WAL syncs", block.Investigation, StringComparison.Ordinal);

        /* Switched on, with no whole interval after the first snapshot that says so: no average, and the text names the switch. */
        var late = Assert.Single(await CollectAsync(ConfigId, ConfigName, major: 16, fullPerMinute: 2, fsyncPerMinute: 0, syncPerMinute: 50, syncMsPerMinute: 200, eventAtMinute: int.MaxValue,
            walTimingHistory: "-60 off,239 off,240 on"), f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.False(late.Metadata.ContainsKey("avg_wal_sync_ms"));
        Assert.False(late.Metadata.ContainsKey("wal_io_timing_off"));
        Assert.Equal(200 * 240, late.Metadata["uncounted_op_time_ms"], precision: 6);
        var lateText = PgTargetAdvice.Compose(PgTargetFactKeys.WalBuffersFull, new Dictionary<string, Fact> { [PgTargetFactKeys.WalBuffersFull] = late })!.Investigation;
        var seen = DateTimeOffset.FromUnixTimeSeconds((long)late.Metadata["io_timing_change_1_seen_unix"]);
        Assert.Contains(seen.ToString("HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture), lateText, StringComparison.Ordinal);
        Assert.Contains("wal_buffers = '16MB'", block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("wal_buffers = -1, or", block.Remediation, StringComparison.Ordinal);   // shared_buffers is not known
        Assert.InRange(block.Remediation.IndexOf("On a managed service", StringComparison.Ordinal), 0, block.Remediation.IndexOf("ALTER SYSTEM SET wal_buffers", StringComparison.Ordinal));
        Assert.Contains("72.0 hours", block.Remediation, StringComparison.Ordinal);
    }

    /// <summary>#13336: -1 gives shared_buffers / 32, so it is advice only where that is larger than the current size.</summary>
    [Theory]
    [InlineData("16384", false)]    // 128 MB: the automatic size is 4 MB, the current one
    [InlineData("131072", true)]    // 1 GB: the automatic size is the 16 MB cap
    public async Task WalBuffersAdvice_OffersTheAutomaticSize_OnlyWhereItIsLarger(string sharedBuffers, bool offersAutomatic)
    {
        var facts = await CollectAsync(ConfigId, ConfigName, major: 16, fullPerMinute: 5, fsyncPerMinute: 0, syncPerMinute: 0, syncMsPerMinute: 0, eventAtMinute: int.MaxValue,
            config: [("wal_buffers", "512", "8kB"), ("shared_buffers", sharedBuffers, "8kB")]);
        var full = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalBuffersFull);
        var remediation = PgTargetAdvice.Compose(PgTargetFactKeys.WalBuffersFull, new Dictionary<string, Fact> { [PgTargetFactKeys.WalBuffersFull] = full })!.Remediation;

        Assert.Equal(offersAutomatic, remediation.Contains("SET wal_buffers = -1", StringComparison.Ordinal));
        Assert.Contains("16MB", remediation, StringComparison.Ordinal);
        Assert.Contains(PgTargetAdvice.ManagedSettings, remediation, StringComparison.Ordinal);
    }

    [Fact]
    public async Task BackendFsync_CarriesTheSnapshotSettings_AndTheAdviceGivesALineOnlyForOneThatDiffers()
    {
        /* checkpoint_completion_target 0.5 differs from the suggested 0.9. checkpoint_flush_after 32 of 8kB (256kB) and bgwriter_flush_after
           64 of 8kB (512kB) already match. */
        var facts = await CollectAsync(FlushId, FlushName, major: 16, fullPerMinute: 0, fsyncPerMinute: 2, syncPerMinute: 0, syncMsPerMinute: 0, eventAtMinute: int.MaxValue,
            config: [("checkpoint_completion_target", "0.5", null), ("checkpoint_flush_after", "32", "8kB"), ("bgwriter_flush_after", "64", "8kB")], configAge: TimeSpan.FromMinutes(30));

        var fsync = Assert.Single(facts, f => f.Key == PgTargetFactKeys.BackendFsync);
        Assert.Equal(0.5, fsync.Metadata["checkpoint_completion_target"], precision: 9);
        Assert.Equal(256.0 * 1024, fsync.Metadata["checkpoint_flush_after_bytes"]);
        Assert.Equal(512.0 * 1024, fsync.Metadata["bgwriter_flush_after_bytes"]);
        Assert.Equal(30, fsync.Metadata["snapshot_age_minutes"], precision: 6);

        var block = PgTargetAdvice.Compose(PgTargetFactKeys.BackendFsync, new Dictionary<string, Fact> { [PgTargetFactKeys.BackendFsync] = fsync })!;
        Assert.Contains("ALTER SYSTEM SET checkpoint_completion_target = 0.9 (now 0.5)", block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SYSTEM SET checkpoint_flush_after", block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SYSTEM SET bgwriter_flush_after", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("checkpoint_flush_after = 256kB", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("30 minutes before", block.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void BackendFsyncAdvice_NamesNoALTERSYSTEMWhenEverySettingAlreadyMatches_AndAllThreeWhenTheSnapshotIsAbsent()
    {
        var matching = new Fact
        {
            Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.BackendFsync, Value = 12,
            Metadata =
            {
                ["backend_fsync"] = 12, ["fsync_per_hour"] = 3, ["fsync_intervals"] = 4, ["snapshot_age_minutes"] = 5,
                ["checkpoint_completion_target"] = 0.9, ["checkpoint_flush_after_bytes"] = 256.0 * 1024, ["bgwriter_flush_after_bytes"] = 512.0 * 1024,
            },
        };
        var done = PgTargetAdvice.Compose(PgTargetFactKeys.BackendFsync, new Dictionary<string, Fact> { [PgTargetFactKeys.BackendFsync] = matching })!;
        Assert.DoesNotContain("ALTER SYSTEM", done.Remediation, StringComparison.Ordinal);
        Assert.Contains("already at the values", done.Remediation, StringComparison.Ordinal);
        Assert.Contains("shared_buffers", done.Remediation, StringComparison.Ordinal);
        Assert.Contains("fsync latency", done.Remediation, StringComparison.Ordinal);

        var unknown = new Fact { Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.BackendFsync, Value = 12, Metadata = { ["backend_fsync"] = 12 } };
        var all = PgTargetAdvice.Compose(PgTargetFactKeys.BackendFsync, new Dictionary<string, Fact> { [PgTargetFactKeys.BackendFsync] = unknown })!;
        Assert.Contains("ALTER SYSTEM SET checkpoint_completion_target = 0.9", all.Remediation, StringComparison.Ordinal);
        Assert.Contains("ALTER SYSTEM SET checkpoint_flush_after = '256kB'", all.Remediation, StringComparison.Ordinal);
        Assert.Contains("ALTER SYSTEM SET bgwriter_flush_after = '512kB'", all.Remediation, StringComparison.Ordinal);
        Assert.Contains("check SHOW first", all.Remediation, StringComparison.Ordinal);
    }

    private static Fact Full(double perHour, int intervals) =>
        new()
        {
            Source = PgTargetSources.WriteSource, Key = PgTargetFactKeys.WalBuffersFull, Value = perHour,
            Metadata = { ["wal_buffers_full"] = perHour * 4, ["full_per_hour"] = perHour, ["full_intervals"] = intervals, ["wal_records"] = 1_000_000, ["wal_buffers_bytes"] = 8.0 * 1024 * 1024 },
        };

    private static async Task<List<Fact>> CollectAsync(
        int serverId, string serverName, int major, long? fullPerMinute, long? fsyncPerMinute, long? syncPerMinute, double? syncMsPerMinute, int eventAtMinute,
        int restartAtMinute = int.MaxValue, int gapFromMinute = int.MaxValue, int gapToMinute = int.MaxValue,
        (string Name, string Setting, string? Unit)[]? config = null, TimeSpan configAge = default,
        int syncTimedFrom = -1, int syncTimedTo = 240, string walTimingHistory = "")
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the WAL pressure e2e.");

        /* The wal-buffers fact is graded and emitted only below the 16 MB auto-tune cap, so a run that names no config gets an 8 MB
           wal_buffers (1024 of 8kB) in its snapshot. A run that names a config supplies its own. */
        config ??= [("wal_buffers", "1024", "8kB")];

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, serverName, MonitoredEngineKind.Postgres, major, ct);

            var windowEnd = DateTime.UtcNow;
            windowEnd = new DateTime(windowEnd.Year, windowEnd.Month, windowEnd.Day, windowEnd.Hour, windowEnd.Minute, 0, DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);

            for (var minute = 0; minute <= 4 * 60 + 1; minute++)
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, serverId, serverName, windowStart.AddMinutes(minute - 1), ct);
            await PlantSeriesAsync(connection, serverId, serverName, windowStart.AddMinutes(-1), 4 * 60 + 1, fullPerMinute, fsyncPerMinute, syncPerMinute, syncMsPerMinute, eventAtMinute, restartAtMinute, gapFromMinute, gapToMinute, syncTimedFrom + 1, syncTimedTo + 1, ct);
            foreach (var (name, setting, unit) in config ?? [])
                await PlantConfigAsync(connection, serverId, serverName, windowEnd - configAge, name, setting, unit, ct);
            foreach (var snapshot in walTimingHistory.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(s => s.Split(' ')))
                await PlantConfigAsync(connection, serverId, serverName, windowStart.AddMinutes(int.Parse(snapshot[0], System.Globalization.CultureInfo.InvariantCulture)), "track_wal_io_timing", snapshot[1], null, ct);

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(new AnalysisContext
            {
                ServerId = serverId, ServerName = serverName, TimeRangeStart = windowStart, TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
                Coverage = new WindowCoverage { NominalMs = 4 * 3_600_000, ObservedMs = 4 * 3_600_000, SampleCount = 240 },
            });

            bodySucceeded = true;
            return facts.ToList();
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>One-minute cumulative rows. NULL per-minute arguments plant NULL columns (the shape a major without the column stores).
    /// At <paramref name="eventAtMinute"/> both reset stamps move and the full and fsync counters jump by 1,000.</summary>
    internal static async Task PlantSeriesAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime start, int minutes,
        long? fullPerMinute, long? fsyncPerMinute, long? syncPerMinute, double? syncMsPerMinute, int eventAtMinute,
        int restartAtMinute, int gapFromMinute, int gapToMinute, int syncTimedFromRow, int syncTimedToRow, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_write_stats
    (collection_id, collection_time, server_id, server_name,
     num_timed, num_requested, num_done, checkpoint_write_time_ms, checkpoint_sync_time_ms, buffers_written_checkpoint, checkpointer_stats_reset,
     buffers_clean, maxwritten_clean, buffers_alloc, buffers_backend, buffers_backend_fsync, bgwriter_stats_reset,
     wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync, wal_write_time_ms, wal_sync_time_ms, wal_stats_reset,
     postmaster_start_time)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4,
       500 + n, 1000, 1500 + n, 0, 0, 0, NULL,
       0, 0, 0, NULL,
       CASE WHEN $7::bigint IS NULL THEN NULL ELSE n * $7::bigint + CASE WHEN (n >= $10 OR n >= $11) THEN 1000 ELSE 0 END END,
       CASE WHEN n >= $10 THEN timestamp '2020-01-02' ELSE timestamp '2020-01-01' END,
       n * 1000, 0, 1000000000000 + n * 8192000,
       CASE WHEN $6::bigint IS NULL THEN NULL ELSE n * $6::bigint + CASE WHEN (n >= $10 OR n >= $11) THEN 1000 ELSE 0 END END,
       CASE WHEN $8::bigint IS NULL THEN NULL ELSE n * $8::bigint END,
       CASE WHEN $8::bigint IS NULL THEN NULL ELSE n * $8::bigint END,
       CASE WHEN $9::double precision IS NULL THEN NULL ELSE 0 END,
       CASE WHEN $9::double precision IS NULL THEN NULL ELSE GREATEST(LEAST(n, $15) - $14, 0) * $9::double precision END,
       CASE WHEN n >= $10 THEN timestamp '2020-01-02' ELSE timestamp '2020-01-01' END,
       CASE WHEN n >= $11 THEN timestamp '2020-01-02' ELSE timestamp '2020-01-01' END
FROM generate_series(0, $5) AS n
WHERE n NOT BETWEEN $12 AND $13", connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(CollectionIdGenerator.Next() + 4_000_000L);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(minutes);
        command.Parameters.Add(new NpgsqlParameter { Value = fullPerMinute.HasValue ? fullPerMinute.Value : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { Value = fsyncPerMinute.HasValue ? fsyncPerMinute.Value : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { Value = syncPerMinute.HasValue ? syncPerMinute.Value : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { Value = syncMsPerMinute.HasValue ? syncMsPerMinute.Value : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Double });
        command.Parameters.AddWithValue(eventAtMinute);
        command.Parameters.AddWithValue(restartAtMinute);
        command.Parameters.AddWithValue(gapFromMinute);
        command.Parameters.AddWithValue(gapToMinute);
        command.Parameters.AddWithValue(syncTimedFromRow);
        command.Parameters.AddWithValue(syncTimedToRow);
        await command.ExecuteNonQueryAsync(ct);
    }

    internal static async Task PlantConfigAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime collectionTime, string name, string setting, string? unit, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
     source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Write Ahead Log', 'sighup', 'integer', 'configuration file', NULL, $6, NULL, 0, false, NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(collectionTime);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(name);
        command.Parameters.AddWithValue(setting);
        command.Parameters.Add(new NpgsqlParameter { Value = unit is null ? DBNull.Value : unit, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = $"{BusyId}, {ResetId}, {ModernId}, {TimedId}, {RestartId}, {ConfigId}, {FlushId}, {CapId}";
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_write_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_server_config WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
