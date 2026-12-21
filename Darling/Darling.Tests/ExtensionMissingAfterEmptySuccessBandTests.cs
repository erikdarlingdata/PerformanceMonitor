/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9101. A collector whose window holds successes that stored nothing, followed only by
/// <c>EXTENSION_MISSING</c> runs, bands <c>EXTENSION_MISSING</c> on every Darling surface: the per-server
/// health row, the fleet roll-up row, and the Viewer's twins of both. Each test builds a run history, reduces
/// it to the counts and newest instants the health reads select, and reads the band off the four row models.
/// </summary>
public sealed class ExtensionMissingAfterEmptySuccessBandTests
{
    private const string Collector = "pg_plan_capture";
    private const string PgCpu = "pg_cpu_utilization";
    private const string PgWaitInsights = "pg_wait_insights";
    private const string AbandonedStatus = "ABANDONED";
    private const string YieldedStatus = "YIELDED";
    private const string SkippedStatus = "SKIPPED";
    private const string SessionMissingStatus = CollectorRuntimePrecondition.CaptureSessionMissingStatus;
    private const string EmptyStatus = "";

    /* Where a run is added to an old-error window: after its last error, and between its errors. */
    private const int AfterTheLastError = 30;
    private const int BetweenTheErrors = 65;

    private sealed record Run(DateTime At, string Status, int Rows);

    /// <summary>Hourly runs of one status from <paramref name="fromHoursAgo"/> down to <paramref name="toHoursAgo"/>.</summary>
    private static IEnumerable<Run> Hourly(DateTime now, int fromHoursAgo, int toHoursAgo, string status, int rows = 0)
    {
        for (var hoursAgo = fromHoursAgo; hoursAgo >= toHoursAgo; hoursAgo--)
        {
            yield return new Run(now.AddHours(-hoursAgo).AddMinutes(-3), status, rows);
        }
    }

    /// <summary>Zero-row successes for three days, the newest three days old, then nothing but EXTENSION_MISSING.</summary>
    private static List<Run> EmptySuccessesThenExtensionMissing(DateTime now, int lastSuccessHoursAgo = 72, int successRows = 0) =>
        Hourly(now, lastSuccessHoursAgo + 72, lastSuccessHoursAgo, "SUCCESS", successRows)
            .Concat(Hourly(now, lastSuccessHoursAgo - 1, 0, CollectorRuntimePrecondition.ExtensionMissingStatus))
            .ToList();

    /// <summary>The aggregates the health reads take over a window of the run log. The success clock counts a SKIPPED run with the SUCCESS ones, as the one-server reads and the fleet roll-up do.</summary>
    private sealed record Window(
        long Total, long Successes, long Errors, long ExtensionMissing,
        DateTime? LastSuccess, DateTime? LastRun, DateTime? LastNonSkip, DateTime? LastProductive, DateTime? LastStreakBreak,
        long Refusals = 0, long Abandoned = 0)
    {
        public static Window Of(IReadOnlyCollection<Run> runs) => new(
            runs.Count,
            runs.Count(r => r.Status == "SUCCESS"),
            runs.Count(r => r.Status == "ERROR"),
            runs.Count(r => r.Status == CollectorRuntimePrecondition.ExtensionMissingStatus),
            Newest(runs.Where(r => r.Status == "SUCCESS" || r.Status == SkippedStatus)),
            Newest(runs),
            Newest(runs.Where(r => !CollectorRuntimePrecondition.IsNamedSkip(r.Status))),
            Newest(runs.Where(r => r.Rows > 0)),
            Newest(runs.Where(r => !(r.Status == "SUCCESS" && r.Rows == 0))),
            runs.Count(r => r.Status == CollectorRuntimePrecondition.DegradedStatus),
            runs.Count(r => r.Status == AbandonedStatus));

        private static DateTime? Newest(IEnumerable<Run> runs) =>
            runs.Select(r => (DateTime?)r.At).DefaultIfEmpty(null).Max();
    }

    /// <summary>The band each Darling surface gives the window, keyed by the surface's name.</summary>
    private static Dictionary<string, string> Bands(IReadOnlyCollection<Run> runs, string collector = Collector)
    {
        var w = Window.Of(runs);

        var service = new CollectorHealth
        {
            CollectorName = collector,
            TotalRuns = w.Total,
            SuccessCount = w.Successes,
            ErrorCount = w.Errors,
            PermissionDeniedCount = w.Refusals,
            AbandonedCount = w.Abandoned,
            ExtensionMissingCount = w.ExtensionMissing,
            LastSuccessTime = w.LastSuccess,
            LastRunTime = w.LastRun,
            LastNonSkipTime = w.LastNonSkip,
            LastProductiveTime = w.LastProductive,
        };

        var viewer = new CollectorHealthRow
        {
            CollectorName = collector,
            TotalRuns = w.Total,
            SuccessCount = w.Successes,
            ErrorCount = w.Errors,
            PermissionDeniedCount = w.Refusals,
            AbandonedCount = w.Abandoned,
            ExtensionMissingCount = w.ExtensionMissing,
            LastSuccessTime = w.LastSuccess,
            LastRunTime = w.LastRun,
            LastNonSkipTime = w.LastNonSkip,
            LastProductiveTime = w.LastProductive,
        };

        using var fleetRow = FleetRow(w, collector);
        using var viewerFleetRow = FleetRow(w, collector);

        return new Dictionary<string, string>
        {
            ["get_collection_health row"] = service.HealthStatus,
            ["fleet roll-up row"] = DarlingFleetReader.MapFleetHealthRow(fleetRow).HealthStatus,
            ["Viewer collection health row"] = viewer.HealthStatus,
            ["Viewer fleet row"] = ViewerDataService.MapFleetByServerRow(viewerFleetRow).HealthStatus,
            ["fleet liveness outcome"] = LivenessOutcome(w, collector),
        };
    }

    /// <summary>One row in the fourteen-column shape both fleet reads produce (server_id first).</summary>
    private static DataTableReader FleetRow(Window w, string collector)
    {
        var table = new DataTable();
        table.Columns.Add("server_id", typeof(int));
        table.Columns.Add("collector_name", typeof(string));
        foreach (var name in new[] { "total_runs", "success_count", "error_count" })
        {
            table.Columns.Add(name, typeof(long));
        }

        table.Columns.Add("last_success_time", typeof(DateTime));
        table.Columns.Add("permission_denied_count", typeof(long));
        table.Columns.Add("last_run_time", typeof(DateTime));
        table.Columns.Add("abandoned_count", typeof(long));
        table.Columns.Add("extension_missing_count", typeof(long));
        table.Columns.Add("last_non_skip_time", typeof(DateTime));
        table.Columns.Add("last_productive_time", typeof(DateTime));
        table.Columns.Add("last_zero_row_streak_break_time", typeof(DateTime));
        table.Columns.Add("latest_run_note", typeof(string));

        table.Rows.Add(
            1, collector, w.Total, w.Successes, w.Errors, Cell(w.LastSuccess), w.Refusals, Cell(w.LastRun), w.Abandoned, w.ExtensionMissing,
            Cell(w.LastNonSkip), Cell(w.LastProductive), Cell(w.LastStreakBreak), DBNull.Value);
        var reader = table.CreateDataReader();
        Assert.True(reader.Read());
        return reader;
    }

    /// <summary>The fleet liveness read's outcome, mapped onto the band it stands for: needs_setup is EXTENSION_MISSING.</summary>
    private static string LivenessOutcome(Window w, string collector, int? frequencyMinutes = null)
    {
        var now = DateTime.UtcNow;
        var run = new CollectorFleetLiveness.RunFacts(
            1, w.LastSuccess, null, w.Total, w.Errors, null, null,
            w.Successes, w.Errors, w.ExtensionMissing, w.LastRun, w.LastNonSkip, w.LastProductive);
        var servers = new List<CollectorFleetLiveness.ServerFacts>
        {
            new(1, "pg-1", null, 0, MonitoredEngineKind.AuroraPostgres, AwsRdsKind.None, FrequencyMinutes: frequencyMinutes),
        };

        var json = CollectorFleetLiveness.Build(collector, 24, now.AddHours(-24), now, servers, [run]);

        using var doc = JsonDocument.Parse(json);
        var row = Assert.Single(doc.RootElement.GetProperty("servers").EnumerateArray());
        return row.GetProperty("outcome").GetString() == "needs_setup"
            ? CollectorHealthClassifier.ExtensionMissing
            : "not needs_setup";
    }

    private static object Cell(DateTime? value) => value.HasValue ? value.Value : DBNull.Value;

    private static void AssertEverySurface(string expected, IReadOnlyCollection<Run> runs, string collector = Collector)
    {
        foreach (var (surface, band) in Bands(runs, collector))
        {
            /* The liveness read only separates a setup state from everything else. */
            var want = surface == "fleet liveness outcome" && expected != CollectorHealthClassifier.ExtensionMissing
                ? "not needs_setup"
                : expected;
            Assert.True(want == band, $"{surface}: expected {want}, got {band}");
        }
    }

    /// <summary>
    /// #11926: a schedule override above 160 minutes moves the stale cutoff (240 minutes gives six hours). The fleet liveness form is given
    /// the same resolved cadence the one-server row reads, so a last success five hours ago, inside that cutoff, is the regression WARNING on both,
    /// not needs_setup on the fleet form. Without the resolved cadence the shipped one gives a shorter cutoff and the fleet form reads needs_setup.
    /// </summary>
    [Fact]
    public void PgCpuUtilization_WithAScheduleOverride_FleetLivenessAnswersAsTheOneServerBandDoes()
    {
        const int overrideMinutes = 240;
        var runs = EmptySuccessesThenExtensionMissing(DateTime.UtcNow, lastSuccessHoursAgo: 5, successRows: 5);
        var w = Window.Of(runs);

        var oneServer = new CollectorHealth
        {
            CollectorName = PgCpu,
            TotalRuns = w.Total,
            SuccessCount = w.Successes,
            ErrorCount = w.Errors,
            ExtensionMissingCount = w.ExtensionMissing,
            LastSuccessTime = w.LastSuccess,
            LastRunTime = w.LastRun,
            LastNonSkipTime = w.LastNonSkip,
            LastProductiveTime = w.LastProductive,
            EffectiveFrequencyMinutes = overrideMinutes,
        };

        Assert.Equal(CollectorHealthClassifier.Warning, oneServer.HealthStatus);
        Assert.Equal("not needs_setup", LivenessOutcome(w, PgCpu, overrideMinutes));

        /* A fleet form that is not given the cadence still reads the shipped one, and the cutoffs split: this is what the override fixes. */
        Assert.Equal(CollectorHealthClassifier.ExtensionMissing, LivenessOutcome(w, PgCpu));
    }

    [Fact]
    public void EmptySuccessesOlderThanADay_FollowedOnlyByExtensionMissing_BandExtensionMissing()
    {
        var runs = EmptySuccessesThenExtensionMissing(DateTime.UtcNow);

        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, runs);
    }

    [Fact]
    public void EmptySuccessesFromTheLastHours_FollowedOnlyByExtensionMissing_BandExtensionMissing()
    {
        var runs = EmptySuccessesThenExtensionMissing(DateTime.UtcNow, lastSuccessHoursAgo: 3);

        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, runs);
    }

    [Fact]
    public void ACollectorThatStoredRows_ThenLostItsExtension_KeepsItsBand_ExceptPerformanceInsightsOff()
    {
        var now = DateTime.UtcNow;

        /* The successes stored rows: three days after the last one the success clock bands FAILING, and three
           hours after it the regression floor bands WARNING. */
        AssertEverySurface(CollectorHealthClassifier.Failing, EmptySuccessesThenExtensionMissing(now, successRows: 5));
        AssertEverySurface(
            CollectorHealthClassifier.Warning,
            EmptySuccessesThenExtensionMissing(now, lastSuccessHoursAgo: 3, successRows: 5));

        /* #11926: pg_cpu_utilization with Performance Insights switched off is the operator's setting, so once its last
           success is stale the stored rows no longer keep the band, and a fresh one keeps the regression WARNING. */
        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, EmptySuccessesThenExtensionMissing(now, successRows: 5), PgCpu);
        AssertEverySurface(
            CollectorHealthClassifier.Warning,
            EmptySuccessesThenExtensionMissing(now, lastSuccessHoursAgo: 3, successRows: 5),
            PgCpu);

        /* #12431: pg_wait_insights records the same skip when Performance Insights is off, so it bands alike on every surface. */
        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, EmptySuccessesThenExtensionMissing(now, successRows: 5), PgWaitInsights);
        AssertEverySurface(
            CollectorHealthClassifier.Warning,
            EmptySuccessesThenExtensionMissing(now, lastSuccessHoursAgo: 3, successRows: 5),
            PgWaitInsights);

        /* The same two histories with nothing stored are the setup step, not a failure. */
        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, EmptySuccessesThenExtensionMissing(now));
        AssertEverySurface(
            CollectorHealthClassifier.ExtensionMissing,
            EmptySuccessesThenExtensionMissing(now, lastSuccessHoursAgo: 3));
    }

    [Fact]
    public void AnEmptySuccessAfterTheExtensionMissingRuns_IsStillASuccess()
    {
        var now = DateTime.UtcNow;
        var runs = EmptySuccessesThenExtensionMissing(now);
        var recovered = runs.Append(new Run(now.AddMinutes(-1), "SUCCESS", 0)).ToList();

        AssertEverySurface(CollectorHealthClassifier.Healthy, recovered);

        /* Without that newest success the window is the skip alone. */
        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, runs);
    }

    [Fact]
    public void AnErrorInTheWindow_KeepsTheSuccessClock()
    {
        var now = DateTime.UtcNow;
        var runs = EmptySuccessesThenExtensionMissing(now);
        var withError = runs.Append(new Run(now.AddHours(-100), "ERROR", 0)).ToList();

        AssertEverySurface(CollectorHealthClassifier.Failing, withError);

        /* Without the error the window is the skip alone. */
        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, runs);
    }

    /// <summary>Successes that stored rows, then errors, then nothing but EXTENSION_MISSING: the errors end before the newest run.</summary>
    private static List<Run> SuccessesThenErrorsThenExtensionMissing(DateTime now) =>
        Hourly(now, 144, 72, "SUCCESS", 5)
            .Concat(Hourly(now, 71, 60, "ERROR"))
            .Concat(Hourly(now, 59, 0, CollectorRuntimePrecondition.ExtensionMissingStatus))
            .ToList();

    /// <summary>Errors for twelve hours, the newest sixty hours old, then nothing but EXTENSION_MISSING: no success in the window.</summary>
    private static List<Run> ErrorsThenOnlyExtensionMissing(DateTime now) =>
        Hourly(now, 71, 60, "ERROR")
            .Concat(Hourly(now, 59, 0, CollectorRuntimePrecondition.ExtensionMissingStatus))
            .ToList();

    /// <summary>EXTENSION_MISSING, one error an hour ago, then EXTENSION_MISSING again: the error is inside the stale cutoff and not the newest run.</summary>
    private static List<Run> ExtensionMissingAroundARecentError(DateTime now, bool withEarlierSuccesses) =>
        (withEarlierSuccesses ? Hourly(now, 144, 72, "SUCCESS", 5) : Enumerable.Empty<Run>())
            .Concat(Hourly(now, 71, 2, CollectorRuntimePrecondition.ExtensionMissingStatus))
            .Concat(Hourly(now, 1, 1, "ERROR"))
            .Concat(Hourly(now, 0, 0, CollectorRuntimePrecondition.ExtensionMissingStatus))
            .ToList();

    /// <summary>
    /// #12407: every error in the window is older than the stale cutoff and the runs since are all EXTENSION_MISSING. For a Performance
    /// Insights collector that is the setup state on every surface, with or without a success in the window. Another collector keeps the
    /// success clock, so it stays FAILING.
    /// </summary>
    [Theory]
    [InlineData(PgCpu)]
    [InlineData(PgWaitInsights)]
    public void PerformanceInsightsCollector_ErrorsThenOnlyExtensionMissing_PastTheStaleCutoff_BandsExtensionMissing(string collector)
    {
        var now = DateTime.UtcNow;
        var noSuccess = ErrorsThenOnlyExtensionMissing(now);
        var withSuccesses = SuccessesThenErrorsThenExtensionMissing(now);

        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, noSuccess, collector);
        AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, withSuccesses, collector);
        AssertEverySurface(CollectorHealthClassifier.Failing, noSuccess);
        AssertEverySurface(CollectorHealthClassifier.Failing, withSuccesses);
    }

    /// <summary>
    /// #12407: an error inside the stale cutoff is a real failure, whether it sits between EXTENSION_MISSING runs or is the newest run, so the
    /// row stays FAILING on every surface, the fleet liveness form included.
    /// </summary>
    [Theory]
    [InlineData(PgCpu)]
    [InlineData(PgWaitInsights)]
    public void PerformanceInsightsCollector_AnErrorInsideTheStaleCutoff_StaysFailing(string collector)
    {
        var now = DateTime.UtcNow;

        AssertEverySurface(CollectorHealthClassifier.Failing, ExtensionMissingAroundARecentError(now, withEarlierSuccesses: false), collector);
        AssertEverySurface(CollectorHealthClassifier.Failing, ExtensionMissingAroundARecentError(now, withEarlierSuccesses: true), collector);
        AssertEverySurface(
            CollectorHealthClassifier.Failing,
            SuccessesThenErrorsThenExtensionMissing(now).Append(new Run(now.AddMinutes(-1), "ERROR", 0)).ToList(),
            collector);
    }

    /// <summary>
    /// #12407: the fleet liveness form reads a setup state exactly when the one-server row bands EXTENSION_MISSING, for a window whose errors
    /// are all old (the setup state) and for one with an error an hour ago (not the setup state).
    /// </summary>
    [Theory]
    [InlineData(PgCpu)]
    [InlineData(PgWaitInsights)]
    public void PerformanceInsightsCollector_FleetLivenessAgreesWithTheOneServerRow_ForAnOldAndARecentError(string collector)
    {
        var now = DateTime.UtcNow;
        var windows = new[]
        {
            (Runs: SuccessesThenErrorsThenExtensionMissing(now), IsSetupState: true),
            (Runs: ErrorsThenOnlyExtensionMissing(now), IsSetupState: true),
            (Runs: ExtensionMissingAroundARecentError(now, withEarlierSuccesses: true), IsSetupState: false),
            (Runs: ExtensionMissingAroundARecentError(now, withEarlierSuccesses: false), IsSetupState: false),
        };

        foreach (var (runs, isSetupState) in windows)
        {
            var bands = Bands(runs, collector);
            var oneServerIsSetupState = bands["get_collection_health row"] == CollectorHealthClassifier.ExtensionMissing;
            var livenessIsSetupState = bands["fleet liveness outcome"] == CollectorHealthClassifier.ExtensionMissing;

            Assert.Equal(isSetupState, oneServerIsSetupState);
            Assert.Equal(oneServerIsSetupState, livenessIsSetupState);
        }
    }

    /// <summary>
    /// #12436: old errors are forgiven only when the window holds nothing but successes, errors and EXTENSION_MISSING runs. One refusal, one
    /// abandoned, yielded, skipped, session-missing or empty-status run keeps the ordinary ladder, which bands FAILING for a collector with no recent success: on the
    /// one-server row, the Viewer rows and the fleet liveness form alike. The extra run sits after the last error or between the errors,
    /// in a window with and without earlier successes.
    /// </summary>
    [Theory]
    [InlineData(PgCpu, CollectorRuntimePrecondition.DegradedStatus, AfterTheLastError)]
    [InlineData(PgCpu, AbandonedStatus, AfterTheLastError)]
    [InlineData(PgCpu, YieldedStatus, AfterTheLastError)]
    [InlineData(PgWaitInsights, CollectorRuntimePrecondition.DegradedStatus, AfterTheLastError)]
    [InlineData(PgWaitInsights, AbandonedStatus, AfterTheLastError)]
    [InlineData(PgWaitInsights, YieldedStatus, AfterTheLastError)]
    [InlineData(PgCpu, CollectorRuntimePrecondition.DegradedStatus, BetweenTheErrors)]
    [InlineData(PgCpu, AbandonedStatus, BetweenTheErrors)]
    [InlineData(PgCpu, YieldedStatus, BetweenTheErrors)]
    [InlineData(PgWaitInsights, CollectorRuntimePrecondition.DegradedStatus, BetweenTheErrors)]
    [InlineData(PgWaitInsights, AbandonedStatus, BetweenTheErrors)]
    [InlineData(PgWaitInsights, YieldedStatus, BetweenTheErrors)]
    [InlineData(PgCpu, SkippedStatus, AfterTheLastError)]
    [InlineData(PgCpu, SessionMissingStatus, AfterTheLastError)]
    [InlineData(PgCpu, EmptyStatus, AfterTheLastError)]
    [InlineData(PgWaitInsights, SkippedStatus, AfterTheLastError)]
    [InlineData(PgWaitInsights, SessionMissingStatus, AfterTheLastError)]
    [InlineData(PgWaitInsights, EmptyStatus, AfterTheLastError)]
    [InlineData(PgCpu, SkippedStatus, BetweenTheErrors)]
    [InlineData(PgCpu, SessionMissingStatus, BetweenTheErrors)]
    [InlineData(PgCpu, EmptyStatus, BetweenTheErrors)]
    [InlineData(PgWaitInsights, SkippedStatus, BetweenTheErrors)]
    [InlineData(PgWaitInsights, SessionMissingStatus, BetweenTheErrors)]
    [InlineData(PgWaitInsights, EmptyStatus, BetweenTheErrors)]
    public void PerformanceInsightsCollector_OldErrorsThenExtensionMissing_WithOneOtherRun_StaysFailing(
        string collector, string otherStatus, int otherRunHoursAgo)
    {
        var now = DateTime.UtcNow;
        var oldErrorWindows = new[] { ErrorsThenOnlyExtensionMissing(now), SuccessesThenErrorsThenExtensionMissing(now) };

        foreach (var oldErrors in oldErrorWindows)
        {
            AssertEverySurface(CollectorHealthClassifier.ExtensionMissing, oldErrors, collector);

            var withOtherRun = oldErrors.Append(new Run(now.AddHours(-otherRunHoursAgo), otherStatus, 0)).ToList();
            AssertEverySurface(CollectorHealthClassifier.Failing, withOtherRun, collector);
        }
    }

    /// <summary>
    /// #12436: the fleet liveness form is given the server's resolved cadence. An error five hours ago, then only EXTENSION_MISSING runs, is
    /// past the shipped stale cutoff and inside the one a 240-minute schedule override gives, so with the override both the one-server row
    /// and the fleet form read it as a failure, and without it both read the setup state.
    /// </summary>
    [Theory]
    [InlineData(PgCpu)]
    [InlineData(PgWaitInsights)]
    public void PerformanceInsightsCollector_ErrorBetweenTheShippedAndTheOverrideStaleCutoff_FleetFormAgreesWithTheOneServerRow(string collector)
    {
        const int overrideMinutes = 240;
        var now = DateTime.UtcNow;
        var runs = Hourly(now, 5, 5, "ERROR")
            .Concat(Hourly(now, 4, 0, CollectorRuntimePrecondition.ExtensionMissingStatus))
            .ToList();
        var w = Window.Of(runs);

        CollectorHealth OneServerRow(int? effectiveFrequencyMinutes) => new()
        {
            CollectorName = collector,
            TotalRuns = w.Total,
            SuccessCount = w.Successes,
            ErrorCount = w.Errors,
            ExtensionMissingCount = w.ExtensionMissing,
            LastSuccessTime = w.LastSuccess,
            LastRunTime = w.LastRun,
            LastNonSkipTime = w.LastNonSkip,
            LastProductiveTime = w.LastProductive,
            EffectiveFrequencyMinutes = effectiveFrequencyMinutes,
        };

        Assert.Equal(CollectorHealthClassifier.ExtensionMissing, OneServerRow(null).HealthStatus);
        Assert.Equal(CollectorHealthClassifier.ExtensionMissing, LivenessOutcome(w, collector));

        Assert.Equal(CollectorHealthClassifier.Failing, OneServerRow(overrideMinutes).HealthStatus);
        Assert.Equal("not needs_setup", LivenessOutcome(w, collector, overrideMinutes));
    }
}
