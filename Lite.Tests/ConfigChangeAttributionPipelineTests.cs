/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #3653 A10 (Q2): the <c>CONFIG_CHANGED</c> finding through the REAL Lite pipeline against a DuckDB store —
/// the step-2.5 wiring in <see cref="AnalysisService"/> that the pure pins in
/// <see cref="ConfigChangeAttributionTests"/> cannot see. Three arms, one store shape each:
/// a <c>server_config</c> snapshot pair whose newer capture sits INSIDE the 4 h window yields exactly one
/// finding rooted at the key, at the Information severity, with the setting and its values frozen into
/// its StoryText; the same pair with the newer capture OUTSIDE the window yields none (the window rule is
/// the diff's, not a "latest snapshot" read); and a change one hour old discloses that its after half is
/// a partial. Every arm plants a benign wait series through the window so the pass's coverage witness
/// finds the window observed — otherwise the dead-collector envelope returns before step 2.5 runs.
///
/// <para>The Darling twin's wiring is byte-for-byte the same statement over <c>server_config</c> instead of
/// <c>v_server_config</c> and the same call sequence; it has no in-process store to run against here, and
/// its end-to-end test runs against the dev PostgreSQL in CI's Darling PostgreSQL job.</para>
///
/// <para>#3740 adds the trace-anchor arms: a stored msg 15457 line for the same option in the span between
/// the two captures anchors the compare on the trace's time ("changed at", <c>anchor_source</c> = default
/// trace, the after half complete where the observation anchor's would have been clamped); a line for a
/// DIFFERENT option leaves the observation anchor untouched. Both plant the server at <b>UTC+10</b> and store
/// the line's <c>event_time</c> in the server's local frame, as the collector does, so a read that forgot to
/// de-skew would put the line ten hours in the future — outside the span — and the positive arm would fail on
/// selection, not merely on the rendered hour.</para>
///
/// <para>Slice two (#3653 A10) adds the other two families through the same wiring: a <c>database_config</c>
/// pair whose newer capture is in the window yields the finding with the database in its seam and its
/// option in the prose; a <c>trace_flags</c> pair with a flag appearing yields it naming the flag; a
/// database_config pair that differs ONLY in <c>log_reuse_wait_desc</c> yields nothing; and a server setting
/// and a trace flag captured two seconds apart — one connect — are ONE finding naming both, with no
/// "earlier event" counted. The server arms above are unchanged.</para>
/// </summary>
public sealed class ConfigChangeAttributionPipelineTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string StaleWait = "CC3653_STALE_WAIT";
    private const string BenignWait = "CC3653_BENIGN_WAIT";
    private const string Maxdop = "max degree of parallelism";

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly int _serverId;
    private long _nextId = -3_653_000;
    private DuckDBConnection? _seedConn;

    public ConfigChangeAttributionPipelineTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _tempDir = Path.Combine(Path.GetTempPath(), "ConfigChangeAttributionPipelineTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);

        var server = new ServerConnection { ServerName = "TestServer", DisplayName = "TestServer" };
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    /// <summary>
    /// MAXDOP 0 captured 30 h ago, MAXDOP 8 captured 3 h ago: the diff's change time is inside the 4 h
    /// window, so the pass emits the finding — one, rooted at the key, at 0.25, category <c>config</c>,
    /// with the frozen prose naming the setting and both values. The compare ran (both halves are inside
    /// the planted series) and its verdict counts are on the finding's metadata.
    /// </summary>
    [Fact]
    public async Task AChangeObservedInsideTheWindow_YieldsOneInformationFinding_NamingTheSetting()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantServerConfigAsync(now.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(now.AddHours(-3), Maxdop, 8);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        Assert.Null(service.WindowEmptyMessage);
        Assert.Null(service.InsufficientDataMessage);

        var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.Equal(ConfigChangeAttribution.InformationSeverity, finding.Severity, precision: 9);
        Assert.Equal("config", finding.Category);
        Assert.Equal(ConfigChangeAttribution.FactKey, finding.StoryPath);

        var advice = FactAdvice.TryReadStoryText(finding.StoryText);
        Assert.NotNull(advice);
        Assert.Contains($"`{Maxdop}` 0 → 8", advice!.Headline, StringComparison.Ordinal);
        Assert.Contains("first observed by the configuration snapshot at", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("27 h since the previous snapshot", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("not an accusation", advice.Remediation, StringComparison.Ordinal);

        /* No trace line in the store: the observation anchor, and the fact says so (#3740). */
        Assert.NotNull(finding.RootFactMetadata);
        Assert.Equal(ConfigChangeAttribution.AnchorSourceObservation, finding.RootFactMetadata![ConfigChangeAttribution.MetaAnchorClock]);
        Assert.Equal(finding.RootFactMetadata[ConfigChangeAttribution.MetaChangeTimeUnix], finding.RootFactMetadata[ConfigChangeAttribution.MetaObservedAtUnix]);

        /* The compare ran over observed halves: the verdict counts are on the row, and it is not "unavailable". */
        Assert.Equal(0, finding.RootFactMetadata[ConfigChangeAttribution.MetaCompareUnavailable]);
        Assert.True(finding.RootFactMetadata.ContainsKey(ConfigChangeAttribution.MetaComparedKeys));
        Assert.Equal(1, finding.RootFactMetadata[ConfigChangeAttribution.MetaChangedSettings]);
        Assert.Equal(8, finding.RootFactMetadata[ConfigChangeAttribution.NewInUseKey(Maxdop)]);
        Assert.Equal(3.0, finding.RootFactMetadata[ConfigChangeAttribution.MetaAfterHoursObserved], precision: 1);
        Assert.Equal(1, finding.RootFactMetadata[ConfigChangeAttribution.MetaAfterWindowClamped]);
    }

    /// <summary>
    /// The control: the SAME two snapshots with the newer one 10 h old. The latest snapshot still says
    /// MAXDOP 8 (the CONFIG_MAXDOP fact reads it), but the change was first observed before the window
    /// started, so there is nothing to attribute this pass. No CONFIG_CHANGED finding; the pass otherwise
    /// runs (no envelope message).
    /// </summary>
    [Fact]
    public async Task AChangeObservedBeforeTheWindow_YieldsNoFinding()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantServerConfigAsync(now.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(now.AddHours(-10), Maxdop, 8);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        Assert.Null(service.WindowEmptyMessage);
        Assert.DoesNotContain(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
    }

    /// <summary>
    /// A single snapshot is not a change (the diff needs two), so a fresh server's first capture inside the
    /// window emits nothing — the case the COALESCE bound in the snapshot read exists for.
    /// </summary>
    [Fact]
    public async Task ASingleSnapshotInsideTheWindow_IsNotAChange()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantServerConfigAsync(now.AddHours(-1), Maxdop, 8);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        Assert.DoesNotContain(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
    }

    /// <summary>
    /// The after-window disclosure: a change first observed one hour ago has one hour of "after", and the
    /// frozen prose says the after half is still filling in rather than reporting a four-hour compare it
    /// did not have. The metadata carries the clamp and the observed hours.
    /// </summary>
    [Fact]
    public async Task AChangeOneHourOld_DisclosesThePartialAfterHalf()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantServerConfigAsync(now.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(now.AddHours(-1), Maxdop, 8);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        var advice = FactAdvice.TryReadStoryText(finding.StoryText)!;
        Assert.Contains("the 1 h after it that exist so far", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("still filling in, and later passes complete it", advice.Investigation, StringComparison.Ordinal);
        Assert.Equal(1, finding.RootFactMetadata![ConfigChangeAttribution.MetaAfterWindowClamped]);
        Assert.Equal(1.0, finding.RootFactMetadata[ConfigChangeAttribution.MetaAfterHoursObserved], precision: 1);
    }

    /* ── the trace anchor (#3740) ── */

    /// <summary>The planted server's offset: UTC+10, the direction that would SUPPRESS the anchor if the
    /// read forgot to de-skew (a local stamp read as UTC sits ten hours in the future, past the capture).</summary>
    private const int ServerOffsetMinutes = 600;

    /// <summary>
    /// MAXDOP 0 captured 30 h ago, MAXDOP 8 captured 3 h ago, and a stored msg 15457 line for MAXDOP 0 → 8
    /// stamped 5 h ago (UTC; stored at the server's local wall clock, +10 h): the finding anchors on the
    /// trace's time. The prose says "changed at" that UTC hour and names the trace; the metadata says
    /// <c>anchor_source</c> = default trace with the trace time as the change time and the capture as the
    /// observation; and the after half is COMPLETE (4 h, not clamped) because 5 h ago + 4 h is in the past —
    /// where the observation anchor, 3 h ago, would have reported 3 h clamped. That last pair is what the
    /// anchor is FOR: the compare answers the question about the change, not about the snapshot.
    /// </summary>
    [Fact]
    public async Task AMatchingTraceLineInTheSpan_AnchorsTheCompareOnTheTraceTime_AndSaysChangedAt()
    {
        var now = DateTime.UtcNow;
        var changedAtUtc = now.AddHours(-5);
        await PlantWaitSeriesAsync(now);
        await PlantServerOffsetAsync(now);
        await PlantServerConfigAsync(now.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(now.AddHours(-3), Maxdop, 8);
        await PlantReconfigureLineAsync(changedAtUtc, Maxdop, 0, 8);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        var advice = FactAdvice.TryReadStoryText(finding.StoryText)!;
        Assert.Contains($"changed at {changedAtUtc:yyyy-MM-dd HH:mm} UTC (default trace: the sp_configure line, msg 15457)", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("first observed it 2 h later", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("compared the 4 h before the change with the 4 h after it", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("first observed by the configuration snapshot", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("since the previous snapshot", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("still filling in", advice.Investigation, StringComparison.Ordinal);

        var m = finding.RootFactMetadata!;
        Assert.Equal(ConfigChangeAttribution.AnchorSourceDefaultTrace, m[ConfigChangeAttribution.MetaAnchorClock]);
        Assert.Equal(new DateTimeOffset(DateTime.SpecifyKind(changedAtUtc, DateTimeKind.Utc)).ToUnixTimeSeconds(), m[ConfigChangeAttribution.MetaChangeTimeUnix], precision: 0);
        Assert.Equal(2.0, m[ConfigChangeAttribution.MetaObservedLagHours], precision: 1);
        Assert.Equal(0, m[ConfigChangeAttribution.MetaObservationGapHours]);
        Assert.True(m.ContainsKey(ConfigChangeAttribution.TraceChangeTimeUnixKey(Maxdop)));
        Assert.Equal(4.0, m[ConfigChangeAttribution.MetaAfterHoursObserved], precision: 1);
        Assert.Equal(0, m[ConfigChangeAttribution.MetaAfterWindowClamped]);
        Assert.Equal(0, m[ConfigChangeAttribution.MetaCompareUnavailable]);
    }

    /// <summary>
    /// The control: the SAME store shape, but the stored 15457 line names a DIFFERENT option (cost threshold
    /// for parallelism). The MAXDOP change is not dated by it, so the finding keeps the observation anchor
    /// exactly as #3720 shipped it — "first observed", the 27 h span, the clamped 3 h after half — and says
    /// so in <c>anchor_source</c>.
    /// </summary>
    [Fact]
    public async Task ATraceLineForADifferentOption_LeavesTheObservationAnchor()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantServerOffsetAsync(now);
        await PlantServerConfigAsync(now.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(now.AddHours(-3), Maxdop, 8);
        await PlantReconfigureLineAsync(now.AddHours(-5), "cost threshold for parallelism", 5, 50);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        var advice = FactAdvice.TryReadStoryText(finding.StoryText)!;
        Assert.Contains("first observed by the configuration snapshot at", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("27 h since the previous snapshot", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("default trace", advice.Investigation, StringComparison.Ordinal);

        var m = finding.RootFactMetadata!;
        Assert.Equal(ConfigChangeAttribution.AnchorSourceObservation, m[ConfigChangeAttribution.MetaAnchorClock]);
        Assert.False(m.ContainsKey(ConfigChangeAttribution.TraceChangeTimeUnixKey(Maxdop)));
        Assert.Equal(27.0, m[ConfigChangeAttribution.MetaObservationGapHours], precision: 1);
        Assert.Equal(3.0, m[ConfigChangeAttribution.MetaAfterHoursObserved], precision: 1);
        Assert.Equal(1, m[ConfigChangeAttribution.MetaAfterWindowClamped]);
    }

    /* ── slice two: the database-config and trace-flag families ── */

    private const string Db = "AdventureWorks";

    /// <summary>
    /// A database's recovery model captured FULL 30 h ago and SIMPLE 3 h ago: one finding, rooted at the key,
    /// with the database in the finding's own seam, <c>change_family</c> = database, and the frozen prose
    /// naming the database, the option and both values under the family's headline.
    /// </summary>
    [Fact]
    public async Task ADatabaseOptionObservedInsideTheWindow_YieldsOneFinding_NamingTheDatabase()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantDatabaseConfigAsync(now.AddHours(-30), Db, recoveryModel: "FULL", logReuseWait: "NOTHING");
        await PlantDatabaseConfigAsync(now.AddHours(-3), Db, recoveryModel: "SIMPLE", logReuseWait: "LOG_BACKUP");

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        Assert.Null(service.WindowEmptyMessage);
        var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.Equal(Db, finding.DatabaseName);
        Assert.Equal(ConfigChangeAttribution.InformationSeverity, finding.Severity, precision: 9);

        var advice = FactAdvice.TryReadStoryText(finding.StoryText)!;
        Assert.StartsWith($"Database configuration changed: the recovery model of `{Db}` changed from FULL to SIMPLE", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("first observed by the configuration snapshot at", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("27 h since the previous snapshot", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("log_reuse_wait_desc", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("the database configuration history lists the change", advice.Remediation, StringComparison.Ordinal);

        var m = finding.RootFactMetadata!;
        Assert.Equal((double)(int)ConfigChangeAttribution.ChangeFamily.DatabaseConfig, m[ConfigChangeAttribution.MetaChangeFamily]);
        Assert.Equal(1, m[ConfigChangeAttribution.MetaChangedSettings]);
        Assert.Equal(ConfigChangeAttribution.AnchorSourceObservation, m[ConfigChangeAttribution.MetaAnchorClock]);
        Assert.Equal(0, m[ConfigChangeAttribution.MetaCompareUnavailable]);
        Assert.Equal(3.0, m[ConfigChangeAttribution.MetaAfterHoursObserved], precision: 1);
    }

    /// <summary>A pair that differs only in <c>log_reuse_wait_desc</c> is a log-truncation wait, not a configuration change: no finding.</summary>
    [Fact]
    public async Task ALogReuseWaitFlip_IsNotAConfigurationChange()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantDatabaseConfigAsync(now.AddHours(-30), Db, recoveryModel: "FULL", logReuseWait: "NOTHING");
        await PlantDatabaseConfigAsync(now.AddHours(-3), Db, recoveryModel: "FULL", logReuseWait: "LOG_BACKUP");

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        Assert.Null(service.WindowEmptyMessage);
        Assert.DoesNotContain(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
    }

    /// <summary>
    /// Trace flag 3226 on at both captures and 4199 appearing on the newer one, 3 h ago: one finding naming the
    /// flag as enabled with its scope, <c>change_family</c> = trace flags, no database, observation anchor.
    /// </summary>
    [Fact]
    public async Task ATraceFlagEnabledInsideTheWindow_YieldsOneFinding_NamingTheFlag()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantTraceFlagAsync(now.AddHours(-30), 3226);
        await PlantTraceFlagAsync(now.AddHours(-3), 3226);
        await PlantTraceFlagAsync(now.AddHours(-3), 4199);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.Null(finding.DatabaseName);
        var advice = FactAdvice.TryReadStoryText(finding.StoryText)!;
        Assert.StartsWith("Trace flag changed: trace flag 4199 enabled (GLOBAL)", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("the trace flag history lists the change", advice.Remediation, StringComparison.Ordinal);

        var m = finding.RootFactMetadata!;
        Assert.Equal((double)(int)ConfigChangeAttribution.ChangeFamily.TraceFlags, m[ConfigChangeAttribution.MetaChangeFamily]);
        Assert.Equal(1, m[ConfigChangeAttribution.NewInUseKey("trace flag 4199")]);
        Assert.Equal(ConfigChangeAttribution.AnchorSourceObservation, m[ConfigChangeAttribution.MetaAnchorClock]);
        Assert.Equal(27.0, m[ConfigChangeAttribution.MetaObservationGapHours], precision: 1);
    }

    /// <summary>
    /// MAXDOP 0 → 8 captured 3 h ago and trace flag 4199 appearing two seconds after it — the two collectors of
    /// one connect — are ONE finding: <c>change_family</c> = server + trace flags, both changes in the prose
    /// under the folded headline, and NO earlier event counted, because there was none. The server setting
    /// still has its trace anchor considered (no line here, so the observation stands).
    /// </summary>
    [Fact]
    public async Task AServerSettingAndATraceFlagObservedAtOneConnect_AreOneFinding()
    {
        var now = DateTime.UtcNow;
        await PlantWaitSeriesAsync(now);
        await PlantServerConfigAsync(now.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(now.AddHours(-3), Maxdop, 8);
        await PlantTraceFlagAsync(now.AddHours(-30).AddSeconds(2), 3226);
        await PlantTraceFlagAsync(now.AddHours(-3).AddSeconds(2), 3226);
        await PlantTraceFlagAsync(now.AddHours(-3).AddSeconds(2), 4199);

        var service = new AnalysisService(_duckDb);
        var findings = await service.AnalyzeAsync(_serverId, "TestServer");

        var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        var advice = FactAdvice.TryReadStoryText(finding.StoryText)!;
        Assert.StartsWith("Configuration changed: 2 configuration changes observed together", advice.Headline, StringComparison.Ordinal);
        Assert.Contains($"`{Maxdop}` 0 → 8, trace flag 4199 enabled (GLOBAL): first observed", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("earlier configuration change", advice.Investigation, StringComparison.Ordinal);

        var m = finding.RootFactMetadata!;
        Assert.Equal(5, m[ConfigChangeAttribution.MetaChangeFamily]);
        Assert.Equal(2, m[ConfigChangeAttribution.MetaChangedSettings]);
        Assert.Equal(0, m[ConfigChangeAttribution.MetaEarlierEventsInWindow]);
        Assert.Equal(8, m[ConfigChangeAttribution.NewInUseKey(Maxdop)]);
        Assert.Equal(1, m[ConfigChangeAttribution.NewInUseKey("trace flag 4199")]);
        Assert.Equal(ConfigChangeAttribution.AnchorSourceObservation, m[ConfigChangeAttribution.MetaAnchorClock]);
    }

    /* ── the attribution's two windows on a waited pass (#11734) ── */

    private const string FirstCollector = "CollectObservedCoverageAsync";
    private const string LastCollector = "CollectPlanAdvisoryFactsAsync";

    /// <summary>How long a wait may take before the test fails instead of hanging. No test passes or fails by how fast a step is.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    /// <summary>The end of the anchored pass: the start of the last whole hour before one read of the clock, so nothing is stored after it.</summary>
    private static readonly DateTime PassEnd = HourAgo(DateTime.UtcNow.Ticks);

    private static DateTime HourAgo(long nowTicks) =>
        new DateTime(nowTicks - (nowTicks % TimeSpan.TicksPerHour), DateTimeKind.Utc).AddHours(-1);

    /// <summary>The three fact passes of one pass over a planted change: its own, and the two windows its attribution compares.</summary>
    private enum PassWindow { Pass, Before, After }

    /// <summary>
    /// Names the window a context reads by its start. The pass reads the 4 h ending at <see cref="PassEnd"/>; a change first observed
    /// 3 h before it is compared over the 4 h before the change and the 3 h after it, so the three starts differ.
    /// </summary>
    private static PassWindow WindowOf(AnalysisContext context) =>
        context.TimeRangeStart == PassEnd.AddHours(-7) ? PassWindow.Before
        : context.TimeRangeStart == PassEnd.AddHours(-3) ? PassWindow.After
        : PassWindow.Pass;

    /// <summary>
    /// The store every test of this section reads: an observed series through the pass window, a real wait type that is heavier after the
    /// change than before it (so the compare has a key to band), and MAXDOP 0 then 8 with the newer snapshot 3 h before the pass ends.
    /// </summary>
    private async Task PlantObservedChangeAsync()
    {
        await PlantWaitSeriesAsync(PassEnd);
        for (var minutesAgo = 420; minutesAgo >= 0; minutesAgo -= 15)
            await PlantWaitAsync(PassEnd.AddMinutes(-minutesAgo), "PAGEIOLATCH_SH", minutesAgo >= 180 ? 100_000L : 600_000L);
        await PlantServerConfigAsync(PassEnd.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(PassEnd.AddHours(-3), Maxdop, 8);
    }

    /// <summary>
    /// The store of a pass whose window no collection landed in: history for the 24 h gate, the same MAXDOP change, and no wait row
    /// inside the pass window. The pass returns its unobserved-window answer before step 2.5.
    /// </summary>
    private async Task PlantUnobservedChangeAsync()
    {
        await PlantWaitAsync(PassEnd.AddHours(-40), StaleWait, 60_000L);
        await PlantWaitAsync(PassEnd.AddHours(-10), BenignWait, 100L);
        await PlantServerConfigAsync(PassEnd.AddHours(-30), Maxdop, 0);
        await PlantServerConfigAsync(PassEnd.AddHours(-3), Maxdop, 8);
    }

    /// <summary>Every figure of the card, so two cards that print alike are the same card.</summary>
    private static string Describe(AnalysisFinding card)
    {
        var metadata = string.Join(", ", card.RootFactMetadata!
            .OrderBy(m => m.Key, StringComparer.Ordinal)
            .Select(m => string.Create(CultureInfo.InvariantCulture, $"{m.Key}={m.Value:R}")));
        return string.Create(CultureInfo.InvariantCulture,
            $"{card.Category} | {card.StoryPath} | severity {card.Severity:R} | confidence {card.Confidence:R} | root {card.RootFactValue:R} | facts {card.FactCount} | {card.StoryText} | {metadata}");
    }

    /// <summary>Waits for the work a test started on a thread of its own, so a test that failed while it held a step does not leave that work reading a store the fixture is disposing.</summary>
    private static async Task EndAsync(Task running)
    {
        try { await running.WaitAsync(HangGuard); } catch { /* the assertion that failed first is the test's result */ }
    }

    /// <summary>
    /// #11734: the pass someone waits on (<c>analyze_server</c>) reads the attribution's two windows at the same time. The before window is
    /// held at its first collector, and the after window reaches its last one while it is held: read one after the other, the after window
    /// would not start until the before window was done. The card is appended once the held window goes on.
    /// </summary>
    [Fact]
    public async Task AnOnDemandPass_ReadsTheAttributionsTwoWindowsAtTheSameTime()
    {
        await PlantObservedChangeAsync();
        var token = TestContext.Current.CancellationToken;
        var service = new AnalysisService(_duckDb);

        using var beforeHeld = new ManualResetEventSlim();
        using var open = new ManualResetEventSlim();
        var lastOfAfter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        service.CollectorForTests.CollectorFinishedForTests = (context, name) =>
        {
            var window = WindowOf(context);
            if (window == PassWindow.Before && name == FirstCollector)
            {
                beforeHeld.Set();
                if (!open.Wait(HangGuard)) throw new TimeoutException("the test never let the before window go on");
            }

            if (window == PassWindow.After && name == LastCollector) lastOfAfter.TrySetResult();
        };

        var pass = Task.Run(() => service.AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, onDemand: true), token);
        try
        {
            await lastOfAfter.Task.WaitAsync(HangGuard, token);
            Assert.True(beforeHeld.Wait(HangGuard, token), "the before window never started");
            Assert.False(pass.IsCompleted);

            open.Set();
            var findings = await pass.WaitAsync(HangGuard, token);
            var card = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
            Assert.Equal(0, card.RootFactMetadata![ConfigChangeAttribution.MetaCompareUnavailable]);
        }
        finally
        {
            open.Set();
            await EndAsync(pass);
        }
    }

    /// <summary>
    /// #11734: the scheduled pass has nobody waiting, so its attribution reads the before window to its end and then the after window,
    /// and the second window's plan check never waits on the first's (that wait exists only where the windows overlap).
    /// </summary>
    [Fact]
    public async Task AScheduledPass_ReadsTheAttributionsTwoWindowsOneAfterTheOther()
    {
        await PlantObservedChangeAsync();
        var service = new AnalysisService(_duckDb);

        var seen = new ConcurrentQueue<PassWindow>();
        var overlappedPlanChecks = 0;
        service.CollectorForTests.CollectorFinishedForTests = (context, _) =>
        {
            if (WindowOf(context) != PassWindow.Pass) seen.Enqueue(WindowOf(context));
        };
        service.CollectorForTests.SecondWindowWaitsForFirstPlanCheckForTests = () => Interlocked.Increment(ref overlappedPlanChecks);

        var findings = await service.AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, scheduledPass: true);

        Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        var order = seen.ToArray();
        Assert.Contains(PassWindow.Before, order);
        Assert.Contains(PassWindow.After, order);
        Assert.Equal(order.OrderBy(w => w).ToArray(), order);
        Assert.Equal(0, Volatile.Read(ref overlappedPlanChecks));
    }

    /// <summary>
    /// #11734: reading the two windows at the same time, and starting the attribution beside the fact pass, change how long the pass waits
    /// and nothing in the card: the one an on-demand pass appends is the one a scheduled pass appends over the same store, in every figure
    /// and every word.
    /// </summary>
    [Fact]
    public async Task TheCardAnOnDemandPassAppends_IsTheCardAScheduledPassAppends()
    {
        await PlantObservedChangeAsync();

        var scheduled = await new AnalysisService(_duckDb).AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, scheduledPass: true);
        var onDemand = await new AnalysisService(_duckDb).AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, onDemand: true);

        var scheduledCard = Assert.Single(scheduled, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        var onDemandCard = Assert.Single(onDemand, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.Equal(0, scheduledCard.RootFactMetadata![ConfigChangeAttribution.MetaCompareUnavailable]);
        Assert.True(scheduledCard.RootFactMetadata.ContainsKey(ConfigChangeAttribution.MetaComparedKeys));
        Assert.Equal(Describe(scheduledCard), Describe(onDemandCard));
    }

    /// <summary>
    /// #11985: an on-demand pass reads the plan regression rows of its own window and of the attribution's two windows in one read. The findings it
    /// returns, the attribution's card among them, are the findings it returns when the three windows are read in two reads. A store with no archive
    /// answers by key, which ends the shared read, so the pass is not left waiting for a read that took nothing.
    /// </summary>
    [Fact]
    public async Task TheFindingsAnOnDemandPassReturns_AreTheSameWhetherItsPlanRegressionReadIsSharedOrNot()
    {
        await PlantObservedChangeAsync();
        var token = TestContext.Current.CancellationToken;

        var shared = await new AnalysisService(_duckDb).AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, onDemand: true).WaitAsync(HangGuard, token);
        var apart = await new AnalysisService(_duckDb) { SharesPlanRegressionReadWithAttribution = false }
            .AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, onDemand: true).WaitAsync(HangGuard, token);

        static string Line(AnalysisFinding f) => string.Create(CultureInfo.InvariantCulture,
            $"{f.Category} | {f.StoryPath} | severity {f.Severity:R} | confidence {f.Confidence:R} | root {f.RootFactKey} {f.RootFactValue:R} | {f.StoryText}");
        var sharedCard = Assert.Single(shared, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        var apartCard = Assert.Single(apart, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.Equal(Describe(apartCard), Describe(sharedCard));
        Assert.Equal(apart.Select(Line).OrderBy(l => l, StringComparer.Ordinal), shared.Select(Line).OrderBy(l => l, StringComparer.Ordinal));
    }

    /// <summary>
    /// #11734: the pass someone waits on starts the attribution beside its fact pass. The fact pass is held after its first collector, and
    /// the attribution's before window reads its own first collector while the fact pass is held: started after scoring, the way a
    /// scheduled pass starts it, no read of the attribution could happen until the held pass went on.
    /// </summary>
    [Fact]
    public async Task AnOnDemandPass_StartsTheAttributionBesideTheFactPass()
    {
        await PlantObservedChangeAsync();
        var token = TestContext.Current.CancellationToken;
        var service = new AnalysisService(_duckDb);

        using var passHeld = new ManualResetEventSlim();
        using var open = new ManualResetEventSlim();
        var attributionReading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        service.CollectorForTests.CollectorFinishedForTests = (context, name) =>
        {
            var window = WindowOf(context);
            if (window == PassWindow.Pass && name == FirstCollector)
            {
                passHeld.Set();
                if (!open.Wait(HangGuard)) throw new TimeoutException("the test never let the fact pass go on");
            }

            if (window == PassWindow.Before && name == FirstCollector) attributionReading.TrySetResult();
        };

        var pass = Task.Run(() => service.AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, onDemand: true), token);
        try
        {
            Assert.True(passHeld.Wait(HangGuard, token), "the fact pass never started");
            await attributionReading.Task.WaitAsync(HangGuard, token);
            Assert.False(pass.IsCompleted);

            open.Set();
            var findings = await pass.WaitAsync(HangGuard, token);
            var card = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
            Assert.Equal(0, card.RootFactMetadata![ConfigChangeAttribution.MetaCompareUnavailable]);
        }
        finally
        {
            open.Set();
            await EndAsync(pass);
        }
    }

    /// <summary>
    /// #11734: the scheduled pass keeps the serial attribution. Over an observed window the attribution begins once the pass has scored
    /// its facts, and over a window no collection landed in, where the pass returns before step 2.5, it never begins at all: an
    /// attribution started beside the fact pass would have begun in both.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AScheduledPass_StartsTheAttributionAfterScoring_AndNotAtAll_WhenItReturnsBeforeThen(bool windowObserved)
    {
        if (windowObserved) await PlantObservedChangeAsync(); else await PlantUnobservedChangeAsync();
        var service = new AnalysisService(_duckDb);

        var scoredWhenStarted = new ConcurrentQueue<bool>();
        service.ConfigChangeAttributionStartedForTests = () => scoredWhenStarted.Enqueue(service.LastFactCount is not null);

        var findings = await service.AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, scheduledPass: true);

        if (windowObserved)
        {
            Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
            Assert.Equal(new[] { true }, scoredWhenStarted.ToArray());
        }
        else
        {
            Assert.NotNull(service.WindowEmptyMessage);
            Assert.Empty(scoredWhenStarted);
        }
    }

    /// <summary>
    /// #11734: a pass that leaves before it appends the card ends the attribution it started beside its fact pass, and does not return
    /// until that has ended. The attribution's first collector holds until its own token is cancelled, so the pass can return only after
    /// the cancellation reached it and the hold ended. Both exits are taken with the fact pass held and the attribution reading: a
    /// window no collection landed in (the pass returns before step 2.5, and nothing but the pass's own cleanup can cancel the work)
    /// and the pass's own cancellation.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APassThatLeavesBeforeTheCard_EndsTheAttributionItStartedBesideTheFactPass(bool passCancelled)
    {
        if (passCancelled) await PlantObservedChangeAsync(); else await PlantUnobservedChangeAsync();
        var token = TestContext.Current.CancellationToken;
        using var passToken = CancellationTokenSource.CreateLinkedTokenSource(token);
        var service = new AnalysisService(_duckDb);

        using var passHeld = new ManualResetEventSlim();
        using var open = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var attributionHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelReachedAttribution = 0;
        var attributionHoldEnded = 0;
        service.CollectorForTests.CollectorFinishedForTests = (context, name) =>
        {
            var window = WindowOf(context);
            if (window == PassWindow.Pass && name == FirstCollector)
            {
                passHeld.Set();
                if (!open.Wait(HangGuard)) throw new TimeoutException("the test never let the fact pass go on");
            }
            else if (window == PassWindow.Before && name == FirstCollector)
            {
                attributionHeld.TrySetResult();
                if (WaitHandle.WaitAny(new[] { context.CancellationToken.WaitHandle, release.WaitHandle }, HangGuard) == 0)
                    Volatile.Write(ref cancelReachedAttribution, 1);
                Volatile.Write(ref attributionHoldEnded, 1);
            }
        };

        var pass = Task.Run(() => service.AnalyzeAsync(_serverId, "TestServer", cancellationToken: passToken.Token, asOfUtc: PassEnd, onDemand: true), token);
        try
        {
            Assert.True(passHeld.Wait(HangGuard, token), "the fact pass never started");
            await attributionHeld.Task.WaitAsync(HangGuard, token);
            if (passCancelled) await passToken.CancelAsync();

            open.Set();
            var findings = await pass.WaitAsync(HangGuard, token);

            Assert.Empty(findings);
            if (!passCancelled) Assert.NotNull(service.WindowEmptyMessage);
            Assert.Equal(1, Volatile.Read(ref cancelReachedAttribution));
            Assert.Equal(1, Volatile.Read(ref attributionHoldEnded));
            Assert.False(service.IsAnalyzing);
        }
        finally
        {
            open.Set();
            release.Set();
            await EndAsync(pass);
        }
    }

    /// <summary>
    /// #11734: a fault in the attribution beside the fact pass costs the pass its card and nothing else. The pass reaches its findings,
    /// carries the facts the serial pass would, and appends no CONFIG_CHANGED card.
    /// </summary>
    [Fact]
    public async Task AFaultInTheAttributionBesideTheFactPass_LeavesThePassItsAnswer_WithoutTheCard()
    {
        await PlantObservedChangeAsync();
        var service = new AnalysisService(_duckDb);
        service.ConfigChangeAttributionStartedForTests = () => throw new InvalidOperationException("the attribution fails before its first read");

        var phases = new AnalysisPhaseSplit();
        var findings = await service.AnalyzeAsync(_serverId, "TestServer", asOfUtc: PassEnd, phases: phases, onDemand: true);

        Assert.True(phases.ReachedFindings);
        Assert.NotNull(service.LastFactCount);
        Assert.DoesNotContain(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.False(service.IsAnalyzing);
    }

    /* ── plants ── */

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    /// <summary>
    /// 30 h of history so the real 24 h data-span gate passes, then a benign reading every fifteen minutes
    /// from 8 h ago to now, so the pass window AND both halves of a compare around a change up to 4 h old
    /// are observed by the coverage witness.
    /// </summary>
    private async Task PlantWaitSeriesAsync(DateTime now)
    {
        await PlantWaitAsync(now.AddHours(-30), StaleWait, 60_000L);
        for (var minutesAgo = 480; minutesAgo >= 0; minutesAgo -= 15)
            await PlantWaitAsync(now.AddMinutes(-minutesAgo), BenignWait, 100L);
    }

    private async Task PlantWaitAsync(DateTime at, string waitType, long deltaWaitMs)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type,
     waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
     delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, 'TestServer', $4, 50, $5, 0, 50, $5, 0)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(at);
        P(_serverId);
        P(waitType);
        P(deltaWaitMs);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>The server's collected offset (<c>server_properties.utc_offset_minutes</c>, v42), which the
    /// trace-anchor read uses to shift its span into the server's frame and de-skew the rows back.</summary>
    private async Task PlantServerOffsetAsync(DateTime now)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name,
     edition, product_version, product_level, engine_edition,
     cpu_count, hyperthread_ratio, physical_memory_mb, utc_offset_minutes)
VALUES ($1, $2, $3, 'TestServer', 'Developer Edition', '16.0.4265.3', 'RTM', 3, 8, 1, 16384, $4)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(now.AddHours(-30));
        P(_serverId);
        P(ServerOffsetMinutes);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// One stored msg 15457 line as the collector writes it: an ErrorLog event (class 22), <c>error_number</c>
    /// 15457, severity 10, the TextData the raw error-log line (timestamp, spid, then the message — measured on
    /// SQL Server 2022), and <c>event_time</c> in the SERVER's local wall clock (<c>fn_trace_gettable</c>'s
    /// StartTime, stored raw): the UTC instant plus the planted offset.
    /// </summary>
    private async Task PlantReconfigureLineAsync(DateTime changedAtUtc, string option, long oldValue, long newValue)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name,
     event_time, event_name, event_class, spid, database_id, database_name, error_number, severity, text_data)
VALUES ($1, $2, $3, 'TestServer', $4, 'ErrorLog', 22, 95, 1, 'master', 15457, 10, $5)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(changedAtUtc.AddMinutes(1));
        P(_serverId);
        P(changedAtUtc.AddMinutes(ServerOffsetMinutes));
        P($"{changedAtUtc.AddMinutes(ServerOffsetMinutes):yyyy-MM-dd HH:mm:ss.ff} spid95      Configuration option '{option}' changed from {oldValue} to {newValue}. Run the RECONFIGURE statement to install.");
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>One wide sys.databases capture row (slice two): the collector's shape with the two columns the
    /// arms move set and the rest at plausible defaults, so every other of the 27 compares equal between captures.</summary>
    private async Task PlantDatabaseConfigAsync(DateTime captureTime, string databaseName, string recoveryModel, string logReuseWait)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO database_config
    (config_id, capture_time, server_id, server_name, database_name,
     state_desc, compatibility_level, collation_name, recovery_model, is_read_only,
     is_auto_close_on, is_auto_shrink_on, is_auto_create_stats_on, is_auto_update_stats_on,
     is_auto_update_stats_async_on, is_read_committed_snapshot_on, snapshot_isolation_state,
     is_parameterization_forced, is_query_store_on, is_encrypted, is_trustworthy_on, is_db_chaining_on,
     is_broker_enabled, is_cdc_enabled, is_mixed_page_allocation_on, log_reuse_wait_desc, page_verify_option,
     target_recovery_time_seconds, delayed_durability, is_accelerated_database_recovery_on,
     is_memory_optimized_enabled, is_optimized_locking_on)
VALUES ($1, $2, $3, 'TestServer', $4,
        'ONLINE', 160, 'SQL_Latin1_General_CP1_CI_AS', $5, false,
        false, false, true, true,
        false, true, 'OFF',
        false, true, false, false, false,
        false, false, false, $6, 'CHECKSUM',
        60, 'DISABLED', false,
        false, false)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(captureTime);
        P(_serverId);
        P(databaseName);
        P(recoveryModel);
        P(logReuseWait);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>One enabled-flag row of a trace_flags capture (slice two): the collector writes one per flag
    /// DBCC TRACESTATUS(-1) lists, global scope, and none at all when nothing is enabled.</summary>
    private async Task PlantTraceFlagAsync(DateTime captureTime, int traceFlag)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO trace_flags
    (config_id, capture_time, server_id, server_name, trace_flag, status, is_global, is_session)
VALUES ($1, $2, $3, 'TestServer', $4, true, true, false)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(captureTime);
        P(_serverId);
        P(traceFlag);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>One sys.configurations capture row: the collector's shape, value_configured == value_in_use (dynamic).</summary>
    private async Task PlantServerConfigAsync(DateTime captureTime, string name, long value)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO server_config
    (config_id, capture_time, server_id, server_name, configuration_name,
     value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, 'TestServer', $4, $5, $5, true, true)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(captureTime);
        P(_serverId);
        P(name);
        P(value);
        await cmd.ExecuteNonQueryAsync();
    }
}
