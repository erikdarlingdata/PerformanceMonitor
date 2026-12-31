using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12628: when the store's own alerts may end. A failed read ends nothing, a closing row says only what was read, an
/// alert that was open across a restart is closed by the new process, and the dangling stamp count is kept until its
/// alert gets out.
/// </summary>
/* The collection runs alone: one test writes PlanContentLifecycleReadings, which every retention pass in the assembly writes. */
[Collection(PlanContentLifecycleReadingsCollection.Name)]
public sealed class StoreJobAlertEndingTests
{
    private static readonly DateTime Start = new(2026, 10, 20, 12, 0, 0, DateTimeKind.Utc);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private sealed class Deliverer : IAlertDeliverer
    {
        public int Sends { get; private set; }

        public AlertChannelOutcome Webhook { get; set; } = AlertChannelOutcome.Delivered;

        public bool Configured { get; set; } = true;

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Sends++;
            return Task.FromResult<AlertDelivery?>(AlertDelivery.FromFanout(
                new EmailFanoutResult(
                    EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
                    WebhookOutcome: Webhook, WebhookSendError: Webhook == AlertChannelOutcome.Failed ? "refused" : null, AnyChannelConfigured: Configured),
                muted: false, trayChannelPresent: false));
        }
    }

    private sealed class Rig
    {
        public Rig()
        {
            Evaluator = new DarlingSelfAlertEvaluator(
                new DarlingSelfAlertTests.FakeSettings { CooldownMinutes = 5 }, Deliverer, History, _ => false,
                logger: new DarlingSelfAlertTests.CapturingLogger(), utcNow: () => Now);
            Evaluator.HoldSelfHealth = false;
        }

        public DarlingSelfAlertTests.FakeHistoryStore History { get; } = new();

        public Deliverer Deliverer { get; } = new();

        public DateTime Now { get; set; } = Start;

        public DarlingSelfAlertEvaluator Evaluator { get; }

        public int Rearms { get; private set; }

        /// <summary>The closing rows written so far (this deliverer writes no fire rows).</summary>
        public int Closed => History.Records.Count;

        public Task JobsAsync(StorePolicyJobHealth reading) =>
            Evaluator.ApplyPolicyJobsStuckAsync(reading, _ => { Rearms++; return Task.FromResult(true); }, Ct);
    }

    private static StuckPolicyJob Stuck(StuckPolicyJobArm arm) => new(7, "wait_stats", "next_start is -infinity", Arm: arm);

    private static PolicyJobRunReading Job(bool held = false) =>
        new(7, Stuck(StuckPolicyJobArm.NextStartNegativeInfinity).Family, "wait_stats", Held: held, LastRunStatus: null, TotalFailures: 0);

    private static StorePolicyJobHealth StuckReading() => new(new[] { Stuck(StuckPolicyJobArm.NextStartNegativeInfinity) }, new[] { Job() });

    private static StorePolicyJobHealth Answered(params PolicyJobRunReading[] jobs) => new(Array.Empty<StuckPolicyJob>(), jobs);

    [Fact]
    public async Task FailedOrUnjudgedRead_KeepsTheStuckJob_AnAnsweredOneEndsIt()
    {
        var rig = new Rig();
        await rig.JobsAsync(StuckReading());
        Assert.Equal(1, rig.Rearms);

        await rig.JobsAsync(StorePolicyJobHealth.Unread);
        await rig.JobsAsync(Answered(Job()) with { Unjudged = new long[] { 7 } });
        Assert.Equal(0, rig.Closed);

        await rig.JobsAsync(StuckReading());
        Assert.Equal(1, rig.Rearms); /* escalates: the failed reads did not forget the re-arm */

        await rig.JobsAsync(Answered(Job()));
        Assert.Contains("running on schedule again", Assert.Single(rig.History.Records).DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task FailedRollupRead_KeepsTheStaleRollup()
    {
        var rig = new Rig();
        await rig.JobsAsync(new StorePolicyJobHealth(new[] { Stuck(StuckPolicyJobArm.DailyRollupStale) }, new[] { Job() }));

        await rig.JobsAsync(Answered(Job()) with { StaleRollupsRead = false });
        Assert.Equal(0, rig.Closed);

        await rig.JobsAsync(Answered(Job()));
        Assert.Equal(1, rig.Closed);
    }

    [Theory]
    [InlineData(true, "is paused")]
    [InlineData(false, "no longer in the store's job list")]
    public async Task PausedOrRemovedJob_IsNotReportedRunning(bool stillListed, string expected)
    {
        var rig = new Rig();
        await rig.JobsAsync(StuckReading());
        await rig.JobsAsync(stillListed ? Answered(Job(held: true)) : Answered());

        var text = Assert.Single(rig.History.Records).DetailText;
        Assert.Contains(expected, text, StringComparison.Ordinal);
        Assert.DoesNotContain("on schedule", text, StringComparison.Ordinal);
    }

    private static RawPurgeOverHorizonReading Raw(double? ratio, string outcome, DateTime at) =>
        new(1, "t", "4 days", ratio, new RawLastPurgeRecord(at, outcome, null, null));

    [Fact]
    public async Task RawPurge_ClosesOnlyOnAMeasuredTierUnderItsHorizonAfterARunThatSucceeded()
    {
        var rig = new Rig();
        Task Apply(double? ratio, string outcome) => rig.Evaluator.ApplyRawPurgeOverHorizonAsync(new[] { Raw(ratio, outcome, rig.Now) }, Ct);

        await Apply(4.5, "hole");
        Assert.Equal(1, rig.Deliverer.Sends);

        await Apply(4.5, "ran");
        await Apply(null, "ran");
        await Apply(0.5, "run_failed");
        Assert.Equal(0, rig.Closed);

        await Apply(0.5, "ran");
        var text = Assert.Single(rig.History.Records).DetailText;
        Assert.Contains("measures 0", text, StringComparison.Ordinal);
        Assert.DoesNotContain("purged successfully", text, StringComparison.Ordinal);
    }

    public enum Kind
    {
        Cadence,
        RetentionHold,
        RawPurge,
        ComposeHours,
        ToastSlack,
        PlanContentDefault,
        PlanContentExpiry,
        PlanContentDangling,
    }

    private static StoreJobCadenceReading Cadence(long durationMs) => new(1028, "policy_compression t", durationMs, 3_600_000);

    private static DarlingStoreMetricsReader.StoreMetricRow Toast(long liveGib) =>
        new(StoreSelfMetrics.DimensionObjectKind, PayloadDimensions.QueryPlanDimTable, new DateTime(2026, 9, 20, 12, 0, 0, DateTimeKind.Unspecified),
            TotalBytes: 1, CompressedBeforeBytes: null, CompressedAfterBytes: null, ChunkCount: null, RowCount: null, EnabledServerCount: null,
            ToastBytes: 100L << 30, ToastLiveBytes: liveGib << 30);

    /// <summary>One good reading of each alert that shows its condition, or shows it gone.</summary>
    private static Task ReadAsync(Rig rig, Kind kind, bool present)
    {
        var e = rig.Evaluator;
        return kind switch
        {
            Kind.Cadence => e.ApplyStoreJobCadenceAsync(new[] { Cadence(present ? 3_600_000 : 60_000) }, Ct),
            Kind.RetentionHold => e.ApplyRetentionHoldsAsync(new[] { new RetentionHoldReading(1, "t", !present, "4 days", 19, 1_561_449, 345_600) }, Ct),
            Kind.RawPurge => e.ApplyRawPurgeOverHorizonAsync(new[] { present ? Raw(4.5, "hole", rig.Now) : Raw(0.5, "ran", rig.Now) }, Ct),
            Kind.ComposeHours => e.ApplyComposeHoursStuckAsync(present
                ? new[] { new QueryStoreComposeStamp.HourFailure(new DateTime(2026, 10, 15, 9, 0, 0), 3, null, "timed out", 1, Start, Start, Start, true) }
                : Array.Empty<QueryStoreComposeStamp.HourFailure>(), Ct),
            Kind.ToastSlack => e.ApplyToastSlackAsync(new[] { Toast(present ? 30 : 95) }, Ct),
            Kind.PlanContentDefault => e.ApplyPlanContentDefaultRowsAsync(present, Ct),
            Kind.PlanContentExpiry => e.ApplyPlanContentExpiryHeldAsync(present ? 1 : 0, Ct),
            Kind.PlanContentDangling => e.ApplyPlanContentDanglingStampsAsync(present ? 7 : 0, Ct),
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
    }

    [Theory]
    [InlineData(Kind.Cadence)]
    [InlineData(Kind.RetentionHold)]
    [InlineData(Kind.RawPurge)]
    [InlineData(Kind.ComposeHours)]
    [InlineData(Kind.ToastSlack)]
    [InlineData(Kind.PlanContentDefault)]
    [InlineData(Kind.PlanContentExpiry)]
    [InlineData(Kind.PlanContentDangling)]
    public async Task AlertOpenAcrossARestart_IsClosedOnce_ByTheFirstReadingThatShowsItGone(Kind kind)
    {
        /* A second evaluator over a history that holds the first one's open fire row. */
        var restarted = new Rig();
        restarted.History.OpenFire = new AlertHistoryFire(Start.AddHours(-3), 1, null);
        restarted.History.OpenFireThrows = true;

        await ReadAsync(restarted, kind, present: false);
        Assert.Equal(0, restarted.Closed); /* the history could not be read: tried again */

        restarted.History.OpenFireThrows = false;
        await ReadAsync(restarted, kind, present: false);
        await ReadAsync(restarted, kind, present: false);

        var closing = Assert.Single(restarted.History.Records);
        Assert.Contains(closing.MetricName, restarted.History.OpenFireQuestions.Last().Titles);
    }

    [Theory]
    [InlineData(Kind.Cadence, 1028)]
    [InlineData(Kind.RetentionHold, 1)]
    [InlineData(Kind.RawPurge, 1)]
    public async Task DroppedJob_ClosesItsAlertOnce_ButAListedOrUnreadOneDoesNot(Kind kind, long jobId)
    {
        var rig = new Rig();
        await ReadAsync(rig, kind, present: true);
        Assert.Equal(1, rig.Deliverer.Sends);

        await rig.Evaluator.ApplyDroppedStoreJobsAsync(null, Ct);
        await rig.Evaluator.ApplyDroppedStoreJobsAsync(new[] { 5L, jobId }, Ct);
        Assert.Equal(0, rig.Closed);

        await rig.Evaluator.ApplyDroppedStoreJobsAsync(new[] { 5L }, Ct);
        await rig.Evaluator.ApplyDroppedStoreJobsAsync(new[] { 5L }, Ct);
        Assert.Contains($"job {jobId} ", Assert.Single(rig.History.Records).DetailText, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("storejob:", "Store Job Cadence Recovered")]
    [InlineData("retentionhold:", "Retention Hold Cleared")]
    [InlineData("rawpurgehorizon:", "Raw Purge Over Horizon Cleared")]
    [InlineData("compressjob:", "Compression Job Recovered")]
    [InlineData("refreshjob:", "Refresh Job Recovered")]
    [InlineData("retentionjob:", "Retention Job Recovered")]
    [InlineData("rollupstale:", "Daily Rollup Recovered")]
    public async Task JobDroppedAcrossARestart_ClosesItsAlertOnce_AfterTheHistoryAnswers(string keyPrefix, string recovered)
    {
        var rig = new Rig();
        rig.History.OpenKeys.AddRange(new[] { keyPrefix + "7", keyPrefix + "8" });
        rig.History.OpenFire = new AlertHistoryFire(Start.AddHours(-3), 1, null);
        rig.History.OpenFireThrows = true;
        await rig.Evaluator.ApplyDroppedStoreJobsAsync(new[] { 8L }, Ct);
        Assert.Equal(0, rig.Closed);

        rig.History.OpenFireThrows = false;
        await rig.Evaluator.ApplyDroppedStoreJobsAsync(new[] { 8L }, Ct);
        await rig.Evaluator.ApplyDroppedStoreJobsAsync(new[] { 8L }, Ct);

        var closing = Assert.Single(rig.History.Records);
        Assert.Equal(recovered, closing.MetricName);
        Assert.Contains("job 7 ", closing.DetailText, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Kind.ToastSlack)]
    [InlineData(Kind.PlanContentDefault)]
    [InlineData(Kind.PlanContentExpiry)]
    [InlineData(Kind.PlanContentDangling)]
    public async Task ConditionThatReturnsWithinADayOfClearing_AlertsAgain(Kind kind)
    {
        var rig = new Rig();
        await ReadAsync(rig, kind, present: true);
        rig.Now = Start.AddHours(1);
        await ReadAsync(rig, kind, present: false);
        rig.Now = Start.AddHours(2);
        await ReadAsync(rig, kind, present: true);

        Assert.Equal(2, rig.Deliverer.Sends);
    }

    [Fact]
    public async Task DanglingCount_IsKeptUntilAChannelTakesItsAlert()
    {
        PlanContentLifecycleReadings.Reset();
        try
        {
            var rig = new Rig();
            Task Tick(int hour)
            {
                rig.Now = Start.AddHours(hour);
                return rig.Evaluator.EvaluatePlanContentLifecycleAsync(Ct);
            }

            PlanContentLifecycleReadings.NoteDanglingDeleted(7);
            rig.Deliverer.Webhook = AlertChannelOutcome.Failed;
            await Tick(0);
            Assert.Equal(7, PlanContentLifecycleReadings.DanglingDeleted);

            rig.Deliverer.Webhook = AlertChannelOutcome.Delivered;
            await Tick(2);
            Assert.Equal(2, rig.Deliverer.Sends);
            Assert.Null(PlanContentLifecycleReadings.DanglingDeleted);

            /* A second event inside the day waits for the re-fire instead of being dropped. */
            PlanContentLifecycleReadings.NoteDanglingDeleted(3);
            await Tick(3);
            Assert.Equal(3, PlanContentLifecycleReadings.DanglingDeleted);
            await Tick(27);
            Assert.Equal(3, rig.Deliverer.Sends);
            Assert.Null(PlanContentLifecycleReadings.DanglingDeleted);

            /* With no channel configured there is nothing to wait for. */
            rig.Deliverer.Webhook = AlertChannelOutcome.NotAttempted;
            rig.Deliverer.Configured = false;
            PlanContentLifecycleReadings.NoteDanglingDeleted(1);
            await Tick(60);
            Assert.Null(PlanContentLifecycleReadings.DanglingDeleted);
        }
        finally
        {
            PlanContentLifecycleReadings.Reset();
        }
    }
}
