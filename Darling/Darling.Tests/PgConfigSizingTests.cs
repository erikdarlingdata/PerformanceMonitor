using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>The suggested PostgreSQL settings: each rule at the edges of its range, and the inputs it refuses to guess.</summary>
public sealed class PgConfigSizingTests
{
    private const double GbBytes = 1024.0 * 1024 * 1024;

    private static Fact F(string key, double value, params (string Key, double Value)[] metadata)
    {
        var fact = new Fact { Key = key, Value = value, ServerId = 1 };
        foreach (var (k, v) in metadata) fact.Metadata[k] = v;
        return fact;
    }

    private static Fact Memory(double gb) =>
        F(PgTargetFactKeys.HostMemoryPressure, 0, (PgTargetScorer.MemoryTotalMinBytesKey, gb * GbBytes));

    private static Fact Overcommit(double ratio, double gb = 64, double peak = 10) =>
        F(PgTargetFactKeys.ConfigMemoryOvercommit, ratio,
            (PgTargetScorer.MemoryOvercommitRatioKey, ratio),
            (PgTargetScorer.MemoryTotalMinBytesKey, gb * GbBytes),
            (PgTargetScorer.MemoryPeakBackendsKey, peak),
            (PgTargetScorer.MemoryParallelWorkersPerGatherKey, 1),
            (PgTargetScorer.MemorySharedBuffersBytesKey, 16 * GbBytes),
            (PgTargetScorer.MemoryAutovacuumMaxWorkersKey, 3));

    private static PgSizingSuggestion? Suggest(string key, params Fact[] facts)
    {
        var map = new Dictionary<string, Fact>();
        foreach (var fact in facts) map[fact.Key] = fact;
        return PgConfigSizing.Suggest(map).GetValueOrDefault(key);
    }

    /* Memory rules on a 64 GB host. Values are MB; a null expectation means no suggestion. */
    [Theory]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 9830, "16 GB")]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 9831, null)]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 26214, null)]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 26215, "16 GB")]
    [InlineData(PgTargetFactKeys.ConfigEffectiveCacheSize, 32767, "48 GB")]
    [InlineData(PgTargetFactKeys.ConfigEffectiveCacheSize, 32768, null)]
    [InlineData(PgTargetFactKeys.ConfigEffectiveCacheSize, 58982, null)]
    [InlineData(PgTargetFactKeys.ConfigEffectiveCacheSize, 58983, "48 GB")]
    [InlineData(PgTargetFactKeys.ConfigMaintWorkMem, 511, "2 GB")]
    [InlineData(PgTargetFactKeys.ConfigMaintWorkMem, 512, null)]
    public void MemoryRules_SuggestOnlyOutsideTheRange(string key, double currentMb, string? expected)
    {
        var got = Suggest(key, F(key, currentMb), Memory(64), Overcommit(0.5));
        Assert.Equal(expected, got!.Text);
        Assert.Equal(expected is not null, got.OutOfRange);
    }

    [Theory]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers)]
    [InlineData(PgTargetFactKeys.ConfigEffectiveCacheSize)]
    [InlineData(PgTargetFactKeys.ConfigMaintWorkMem)]
    public void NoHostMemory_NamesWhatIsMissing(string key)
    {
        var got = Suggest(key, F(key, 1))!;
        Assert.Null(got.Text);
        Assert.Equal("host memory", got.Missing);
    }

    [Fact]
    public void AGoogleServer_IsNotToldToInstallSystemStats()
    {
        const string key = PgTargetFactKeys.ConfigSharedBuffers;
        var got = Suggest(key, F(key, 1), F(PgTargetFactKeys.ServerMajorVersion, 17, (PgTargetScorer.IsGoogleKey, 1)))!;
        Assert.Contains("Google Cloud", got.Why, StringComparison.Ordinal);
        Assert.DoesNotContain("system_stats", got.Why, StringComparison.Ordinal);
    }

    [Fact]
    public void TrackIoTimingAdvice_NamesEveryProvidersWay()
    {
        const string key = PgTargetFactKeys.ConfigTrackIoTiming;
        var advice = PgTargetAdvice.Compose(key, new Dictionary<string, Fact> { [key] = F(key, 0) })!;
        Assert.Contains("database flag", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("server parameter", advice.Remediation, StringComparison.Ordinal);
    }

    /* Google documents at most 70 percent for this flag, and starts a server at about 40 percent. */
    [Theory]
    [InlineData(1.7, 0.45, false)]
    [InlineData(1.7, 0.10, true)]
    [InlineData(3.75, 0.40, false)]
    [InlineData(3.75, 0.80, true)]
    [InlineData(26, 0.10, true)]
    public void OnCloudSql_TheCacheSizeStaysInGooglesRange(double hostGb, double currentShare, bool suggests)
    {
        var got = Suggest(PgTargetFactKeys.ConfigEffectiveCacheSize, F(PgTargetFactKeys.ConfigEffectiveCacheSize, hostGb * 1024 * currentShare), Memory(hostGb),
            F(PgTargetFactKeys.ServerMajorVersion, 17, (PgTargetScorer.IsGoogleKey, 1)))!;
        Assert.Equal(suggests, got.OutOfRange);
        if (suggests) Assert.InRange(got.Value!.Value, hostGb * 1024 * 0.55, hostGb * 1024 * 0.70);
    }

    /* Google starts a 10 GB instance at 4 GB, which is also PostgreSQL's compiled default, so the finding fires on an accepted value. */
    [Theory]
    [InlineData(10, false)]
    [InlineData(64, true)]
    public void TheCacheSizeCard_AsksForAChange_OnlyWhenTheSizeIsOutOfRange(double hostGb, bool asks)
    {
        var facts = new[]
        {
            F(PgTargetFactKeys.ConfigEffectiveCacheSize, 4096), Memory(hostGb),
            F(PgTargetFactKeys.ServerMajorVersion, 17, (PgTargetScorer.IsGoogleKey, 1)),
        }.ToDictionary(f => f.Key);
        var card = PgTargetAdvice.Compose(PgTargetFactKeys.ConfigEffectiveCacheSize, facts)!;
        Assert.Equal(asks, card.Remediation.Contains("Set effective_cache_size to", StringComparison.Ordinal));
        Assert.Equal(asks, card.Remediation.Contains("Change it", StringComparison.Ordinal));
    }

    /* A size rounded to a whole gigabyte on a small host lands outside the rule's own range: 75 percent of 2 GB would read as 2 GB. */
    [Theory]
    [InlineData(1.7)]
    [InlineData(2.0)]
    [InlineData(2.2)]
    [InlineData(3.75)]
    [InlineData(7.5)]
    public void OnASmallHost_TheSuggestedCacheSizeIsInTheRulesOwnRange(double hostGb)
    {
        var got = Suggest(PgTargetFactKeys.ConfigEffectiveCacheSize, F(PgTargetFactKeys.ConfigEffectiveCacheSize, 128), Memory(hostGb))!;
        Assert.InRange(got.Value!.Value, hostGb * 1024 * 0.70, hostGb * 1024 * 0.80);
    }

    [Fact]
    public void TheSmallestTotalInTheWindowSizesTheValue()
    {
        var memory = Memory(32);
        memory.Metadata[PgTargetScorer.MemoryTotalMaxBytesKey] = 128 * GbBytes;
        Assert.Equal("24 GB", Suggest(PgTargetFactKeys.ConfigEffectiveCacheSize, F(PgTargetFactKeys.ConfigEffectiveCacheSize, 4096), memory)!.Text);
    }

    [Fact]
    public void AManyWorkerServer_HoldsMaintenanceWorkMemAtOneGigabyte()
    {
        var terms = Overcommit(0.5);
        terms.Metadata[PgTargetScorer.MemoryAutovacuumMaxWorkersKey] = 4;
        Assert.Equal("1 GB", Suggest(PgTargetFactKeys.ConfigMaintWorkMem, F(PgTargetFactKeys.ConfigMaintWorkMem, 64), Memory(64), terms)!.Text);
    }

    [Fact]
    public void ASettingAuroraOwns_GetsNoSuggestion()
    {
        var shared = F(PgTargetFactKeys.ConfigSharedBuffers, 128, ("not_applicable_on_aurora", 1));
        Assert.Null(Suggest(PgTargetFactKeys.ConfigSharedBuffers, shared, Memory(64), Overcommit(0.5)));
    }

    /* 0.9 of 64 GB is committed: 6.4 GB is free before the overcommit line. */
    [Theory]
    [InlineData(0.5, "16 GB")]
    [InlineData(0.9, "6 GB")]
    [InlineData(1.0, null)]
    public void SharedBuffers_StopsShortOfTheOvercommitLine(double ratio, string? expected) =>
        Assert.Equal(expected, Suggest(PgTargetFactKeys.ConfigSharedBuffers, F(PgTargetFactKeys.ConfigSharedBuffers, 128), Memory(64), Overcommit(ratio))!.Text);

    [Fact]
    public void ABlockedSharedBuffersRaise_ReadsReview_WithNoValue()
    {
        var row = PgConfigAuditRows.Build([F(PgTargetFactKeys.ConfigSharedBuffers, 1024), Memory(64), Overcommit(1.0)], isAurora: false)
            .Single(r => r.FactKey == PgTargetFactKeys.ConfigSharedBuffers);
        Assert.Equal("review", row.Status);
        Assert.Null(row.SuggestedValue);
        Assert.Contains("max_connections", row.Recommendation, StringComparison.Ordinal);
    }

    /* #13183: at a peak of 10 of 500 sessions the graded sum does not count max_connections, so lowering it clears nothing. */
    [Theory]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 1.0, 10, false)]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 1.0, 500, true)]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 0.0, 10, true)]
    [InlineData(PgTargetFactKeys.ConfigMaintWorkMem, 1.0, 10, false)]
    [InlineData(PgTargetFactKeys.ConfigMaintWorkMem, 0.0, 10, true)]
    public void ABlockedRaise_NamesMaxConnections_OnlyWhenTheGradedSumCountsIt(string key, double basis, double peak, bool named)
    {
        var terms = Overcommit(1.0, peak: peak);
        terms.Metadata[PgTargetScorer.MemoryOvercommitBasisKey] = basis;
        terms.Metadata[PgTargetScorer.MemoryMaxConnectionsKey] = 500;

        var why = Suggest(key, F(key, 64), Memory(64), terms)!.Why;

        Assert.Contains("Lower work_mem", why, StringComparison.Ordinal);
        Assert.Equal(named, why.Contains("max_connections", StringComparison.Ordinal));
    }

    /* 0.95 of 64 GB is committed: 3.2 GB is free, about 1.1 GB for each of three workers. With autovacuum_work_mem set, no worker
       takes maintenance_work_mem. */
    [Theory]
    [InlineData(0.5, false, "2 GB")]
    [InlineData(0.95, false, "1 GB")]
    [InlineData(1.0, false, null)]
    [InlineData(1.0, true, "2 GB")]
    public void MaintenanceWorkMem_StopsShortOfTheOvercommitLine(double ratio, bool ownWorkerSetting, string? expected)
    {
        var terms = Overcommit(ratio);
        if (ownWorkerSetting) terms.Metadata[PgTargetScorer.MemoryAutovacuumWorkMemBytesKey] = GbBytes;
        var row = Row(PgTargetFactKeys.ConfigMaintWorkMem, F(PgTargetFactKeys.ConfigMaintWorkMem, 64), Memory(64), terms);
        Assert.Equal("review", row.Status);
        Assert.Equal(expected, row.SuggestedValue);
        Assert.Equal(expected is null, row.Recommendation.Contains("max_connections", StringComparison.Ordinal));
    }

    [Fact]
    public void ASizedMaintenanceWorkMem_ReplacesTheAdviceToRaiseTheOtherSetting()
    {
        var row = Row(PgTargetFactKeys.ConfigMaintWorkMem, F(PgTargetFactKeys.ConfigMaintWorkMem, 64), Memory(64), Overcommit(0.5));
        Assert.Contains("maintenance_work_mem to 2 GB", row.Recommendation, StringComparison.Ordinal);
        Assert.DoesNotContain("Raise autovacuum_work_mem", row.Recommendation, StringComparison.Ordinal);
    }

    /* #13335: 1 GB is the most PostgreSQL 16 uses for dead tuples, so 400 million do not fit whatever the setting. */
    [Theory]
    [InlineData(16, 5_250, 64)]
    [InlineData(16, 400_000_000, 1024)]
    [InlineData(16, 100_000_000, 256)]
    [InlineData(17, 5_250, 64)]
    public void ASizedMaintenanceWorkMem_KeepsItsValueBesideABacklogItCannotHelp(int major, double deadTuples, double autovacuumMb)
    {
        var knob = F(PgTargetFactKeys.ConfigMaintWorkMem, 64, ("bytes", 64 * 1024 * 1024),
            (PgTargetScorer.MaintWorkMemServerMajorKey, major), (PgTargetScorer.MaintWorkMemAutovacuumBytesKey, autovacuumMb * 1024 * 1024));
        var backlog = F(PgTargetFactKeys.AutovacuumBacklog, 5, (PgTargetScorer.BacklogDeadTuplesKey, deadTuples));
        backlog.Severity = 0.6;

        var row = Row(PgTargetFactKeys.ConfigMaintWorkMem, knob, backlog, Memory(64), Overcommit(0.5));

        Assert.Equal("2 GB", row.SuggestedValue);
        Assert.Contains("maintenance_work_mem to 2 GB", row.Recommendation, StringComparison.Ordinal);
        Assert.DoesNotContain("Nothing to change", row.Recommendation, StringComparison.Ordinal);
        Assert.DoesNotContain("Do not raise", row.Recommendation, StringComparison.Ordinal);
        Assert.DoesNotContain("rather than maintenance_work_mem", row.Recommendation, StringComparison.Ordinal);
    }

    [Fact]
    public void TheCheckpointCard_CarriesTheSizedMaxWalSize()
    {
        var knob = F(PgTargetFactKeys.ConfigMaxWalSize, 1024, ("checkpoint_timeout_s", 300), ("checkpoint_completion_target", 0.9));
        var pressure = F(PgTargetFactKeys.CheckpointPressure, 0.9, ("requested_share", 0.9), ("wal_tracked", 1), ("wal_bytes", 1e9), ("wal_bytes_per_sec", 4 * 1024 * 1024));
        var card = FactAdvice.Compose(PgTargetFactKeys.CheckpointPressure, new[] { knob, pressure }.ToDictionary(f => f.Key))!;
        Assert.Contains("max_wal_size to 3 GB", card.Remediation, StringComparison.Ordinal);
    }

    /* #13287: over 300 s at completion 0.9, times 1.2, 0.48 MB/s needs under 1 GB and 4 MB/s needs 3 GB. */
    [Theory]
    [InlineData(0.48, 0.0, "ok", false)]
    [InlineData(4.0, 0.0, "review", true)]
    [InlineData(null, 0.0, "review", false)]
    [InlineData(0.0, 0.0, "review", false)]
    [InlineData(0.48, 0.9, "review", false)]
    public void TheDefaultMaxWalSize_NeedsNoReviewOnlyWhenItHoldsTheMeasuredWal(double? mbPerSecond, double share, string status, bool saysRaise)
    {
        var knob = F(PgTargetFactKeys.ConfigMaxWalSize, 1024, ("checkpoint_timeout_s", 300), ("checkpoint_completion_target", 0.9));
        knob.BaseSeverity = knob.Severity = 0.4;
        var pressure = F(PgTargetFactKeys.CheckpointPressure, share, ("requested_share", share), ("wal_tracked", mbPerSecond is null ? 0 : 1));
        pressure.BaseSeverity = pressure.Severity = share > 0.5 ? 0.6 : 0;
        if (mbPerSecond is { } rate)
        {
            pressure.Metadata["wal_bytes"] = rate * 1024 * 1024 * 3600;
            pressure.Metadata["wal_bytes_per_sec"] = rate * 1024 * 1024;
        }

        var row = Row(PgTargetFactKeys.ConfigMaxWalSize, knob, pressure);
        Assert.Equal(status, row.Status);
        Assert.Null(row.SuggestedValue);
        Assert.Equal(saysRaise, row.Recommendation.Contains("raise", StringComparison.OrdinalIgnoreCase));

        /* The fired card says the same about the setting, and names another source of the checkpoints. */
        if (share > 0.5)
        {
            var facts = new[] { knob, pressure }.ToDictionary(f => f.Key);
            var card = FactAdvice.Compose(PgTargetFactKeys.CheckpointPressure, facts)!;
            Assert.DoesNotContain("raise", card.Remediation, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("CHECKPOINT statement", card.Remediation, StringComparison.Ordinal);
            Assert.DoesNotContain("forced by WAL", card.Headline, StringComparison.Ordinal);
        }
    }

    /// <summary>#13477: max_wal_size under the size for the measured WAL does not show what requested the checkpoints.</summary>
    [Theory]
    [InlineData(PgTargetFactKeys.CheckpointPressure)]
    [InlineData(PgTargetFactKeys.ConfigMaxWalSize)]
    public void AMaxWalSizeUnderTheMeasuredWal_IsNotGivenAsTheCauseOfTheCheckpoints(string key)
    {
        const double rate = 4.0 * 1024 * 1024;
        var knob = F(PgTargetFactKeys.ConfigMaxWalSize, 1024, ("checkpoint_timeout_s", 300), ("checkpoint_completion_target", 0.9));
        knob.BaseSeverity = knob.Severity = 0.4;
        var pressure = F(PgTargetFactKeys.CheckpointPressure, 0.9, ("wal_tracked", 1), ("wal_bytes", rate * 3600), ("wal_bytes_per_sec", rate),
            ("checkpoints_requested", 18), ("checkpoints_timed", 2), ("checkpoints_total", 20), ("checkpoint_timeout_s", 300), ("expected_timed_checkpoints", 12));
        pressure.BaseSeverity = pressure.Severity = 0.6;
        Assert.False(PgConfigSizing.MaxWalSizeHoldsMeasuredWal(knob, pressure));

        var card = FactAdvice.Compose(key, new[] { knob, pressure }.ToDictionary(f => f.Key))!;

        Assert.Contains("CHECKPOINT statement", card.Investigation, StringComparison.Ordinal);
        Assert.Contains("base backup", card.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("WAL-driven", card.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("forced by WAL", card.Headline, StringComparison.Ordinal);
    }

    [Fact]
    public void TheWorkMemAuditRow_NamesNoDrillDown_AndTheSpillCardDoes()
    {
        var spill = F(PgTargetFactKeys.TempSpill, 1);
        spill.BaseSeverity = 1;
        var knob = F(PgTargetFactKeys.ConfigWorkMem, 4);
        Assert.DoesNotContain("drill-down", Row(PgTargetFactKeys.ConfigWorkMem, knob, spill).Recommendation, StringComparison.Ordinal);
        var card = FactAdvice.Compose(PgTargetFactKeys.TempSpill, new[] { knob, spill }.ToDictionary(f => f.Key))!;
        Assert.Contains("drill-down", card.Remediation, StringComparison.Ordinal);
    }

    private static PgConfigRecommendation Row(string key, params Fact[] facts) =>
        PgConfigAuditRows.Build(facts, isAurora: false).Single(r => r.FactKey == key);

    [Theory]
    [InlineData(1.9, 20000, "1.1")]
    [InlineData(2.0, 20000, null)]
    [InlineData(1.9, 9999, null)]
    public void RandomPageCost_NeedsFastReadsAndEnoughOfThem(double latencyMs, double reads, string? expected)
    {
        var latency = F(PgTargetFactKeys.IoReadLatencyMs, latencyMs,
            (PgTargetScorer.IoLatencyMeasuredKey, 1), (PgTargetScorer.IoOpsKey, reads));
        Assert.Equal(expected, Suggest(PgTargetFactKeys.ConfigRandomPageCost, F(PgTargetFactKeys.ConfigRandomPageCost, 4), latency)!.Text);
    }

    [Theory]
    [InlineData(10000, "1.1")]
    [InlineData(9999, null)]
    public void RandomPageCost_CountsOnlyTheReadsTheLatencyRestsOn(double timedReads, string? expected)
    {
        var latency = F(PgTargetFactKeys.IoReadLatencyMs, 1.9,
            (PgTargetScorer.IoLatencyMeasuredKey, 1), (PgTargetScorer.IoOpsKey, 20000), ("timed_ops", timedReads));
        Assert.Equal(expected, Suggest(PgTargetFactKeys.ConfigRandomPageCost, F(PgTargetFactKeys.ConfigRandomPageCost, 4), latency)!.Text);
    }

    [Theory]
    [InlineData(2.0, "1.1")]
    [InlineData(1.9, null)]
    public void RandomPageCost_OnAuroraNeedsNoLatency(double current, string? expected)
    {
        var registry = F(PgTargetFactKeys.ServerMajorVersion, 16, ("is_aurora", 1));
        Assert.Equal(expected, Suggest(PgTargetFactKeys.ConfigRandomPageCost, F(PgTargetFactKeys.ConfigRandomPageCost, current), registry)!.Text);
    }

    /* 4 MB/s over a 300 s timeout at completion 0.9, times 1.2, is 2.7 GB. */
    [Theory]
    [InlineData(0.51, 1024, "3 GB")]
    [InlineData(0.50, 1024, null)]
    [InlineData(0.51, 3072, null)]
    public void MaxWalSize_FollowsTheWalRateWhenMostCheckpointsAreForced(double share, double currentMb, string? expected)
    {
        var knob = F(PgTargetFactKeys.ConfigMaxWalSize, currentMb, ("checkpoint_timeout_s", 300), ("checkpoint_completion_target", 0.9));
        var pressure = F(PgTargetFactKeys.CheckpointPressure, share, ("requested_share", share), ("wal_bytes_per_sec", 4 * 1024 * 1024));
        Assert.Equal(expected, Suggest(PgTargetFactKeys.ConfigMaxWalSize, knob, pressure)!.Text);
    }

    [Theory]
    [InlineData(16, 0.5, "lz4")]
    [InlineData(14, 0.5, "on")]
    [InlineData(16, 0.4, null)]
    public void WalCompression_NeedsAHighFullPageShare(int major, double share, string? expected)
    {
        var pressure = F(PgTargetFactKeys.CheckpointPressure, 1, ("wal_bytes", 8192 * 1000.0), ("wal_fpi", share * 1000));
        var got = Suggest(PgTargetFactKeys.ConfigWalCompression, F(PgTargetFactKeys.ConfigWalCompression, 0), pressure, F(PgTargetFactKeys.ServerMajorVersion, major));
        Assert.Equal(expected, got!.Text);
    }

    /* Cap on 64 GB with 16 GB shared_buffers: 32 GB over (peak x 2). */
    [Theory]
    [InlineData(1, 10, "8 MB")]
    [InlineData(1, 3000, "5 MB")]
    [InlineData(1, 5000, null)]
    [InlineData(0, 10, null)]
    public void WorkMem_DoublesUpToTheCapOnlyOnASpill(double spillSeverity, double peak, string? expected)
    {
        var spill = F(PgTargetFactKeys.TempSpill, 1);
        spill.BaseSeverity = spillSeverity;
        var got = Suggest(PgTargetFactKeys.ConfigWorkMem, F(PgTargetFactKeys.ConfigWorkMem, 4), spill, Memory(64), Overcommit(0.5, peak: peak));
        Assert.Equal(expected, got!.Text);
    }

    /// <summary>16 GB with 4 GB shared_buffers, four autovacuum workers at 2 GB each and 200 connections (#13476).</summary>
    [Theory]
    [InlineData(PgTargetScorer.MemoryAutovacuumWorkMemBytesKey, 4, 2)]
    [InlineData(PgTargetScorer.MemoryMaintWorkMemBytesKey, 4, 2)]
    [InlineData(PgTargetScorer.MemoryMaintWorkMemBytesKey, 3, 1)]
    public void WorkMem_NeverPassesTheMemoryCheck(string perWorkerKey, double workers, double perWorkerGb)
    {
        var spill = F(PgTargetFactKeys.TempSpill, 1);
        spill.BaseSeverity = 1;
        var terms = Overcommit(0.5, gb: 16, peak: 200);
        terms.Metadata[PgTargetScorer.MemorySharedBuffersBytesKey] = 4 * GbBytes;
        terms.Metadata[PgTargetScorer.MemoryParallelWorkersPerGatherKey] = 0;
        terms.Metadata[PgTargetScorer.MemoryAutovacuumMaxWorkersKey] = workers;
        terms.Metadata[perWorkerKey] = perWorkerGb * GbBytes;
        terms.Metadata[PgTargetScorer.MemoryWalBuffersBytesKey] = GbBytes / 64;

        var got = Suggest(PgTargetFactKeys.ConfigWorkMem, F(PgTargetFactKeys.ConfigWorkMem, 16), spill, Memory(16), terms)!;

        var workMemMb = got.Text is { } text ? double.Parse(text.Split(' ')[0], System.Globalization.CultureInfo.InvariantCulture) : 16;
        var total = 4 + workers * perWorkerGb + 1 / 64.0 + 200 * workMemMb / 1024;
        Assert.True(total < 16, $"{got.Text}: {total} GB");
        /* The smaller case still has room, so the value goes up. */
        Assert.Equal(workers == 3, got.Text is not null);
    }
}
