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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4731: the two SQL Server count families, <c>ANOMALY_BLOCKING_SPIKE</c> and <c>ANOMALY_DEADLOCK_SPIKE</c>,
/// against a zero-history baseline. Both products assemble these facts' metadata through
/// <see cref="CountFamilyMetadata.Build"/>, so one set of pins holds both: the function stamps
/// <c>baseline_zero_history</c> without touching <c>ratio</c> or <c>is_new</c>, and
/// <c>FactAdvice.ComposeAnomalyRatio</c> reads that stamp BEFORE <c>is_new</c> — a bucket that is a measured
/// zero is never trustworthy, so the detector stamps it <c>is_new = 1</c> as well, and read in the old order
/// it was worded "first occurrence, no baseline yet". The wiring of each product's detector to the shared
/// function is pinned in <c>DarlingAnomalyBaselineTests</c>. The arm is pinned on hand-built buckets here. The real
/// supply is pinned elsewhere: a measured-zero bucket, which both event baselines return for an hour their collector
/// covered without seeing an event, on a server whose source holds at least one event in the window (#4731), in
/// <c>DarlingEventBaselineCoveredDaysTests</c> (the shape of the SQL, and
/// its twin relation to Lite's) and <c>DarlingEventBaselineCoveredDaysLiveTests</c> (the numbers, on PostgreSQL), and in
/// Lite's <c>EventBaselineCoveredDaysTests</c>.
/// </summary>
public sealed class CountFamilyZeroHistoryTests
{
    /// <summary>A FULL-tier bucket: 10 samples over 3 distinct days is where the tier's floors clear.</summary>
    private static BaselineBucket Bucket(double mean, double stddev, long samples, long days, double median = 0, double mad = 0) => new()
    {
        HourOfDay = 14,
        DayOfWeek = 2,
        Mean = mean,
        StdDev = stddev,
        Median = median,
        Mad = mad,
        SampleCount = samples,
        DistinctDays = days,
        Tier = BaselineTier.Full,
    };

    /// <summary>The floors cleared and every statistic zero: a month in which this hour saw none.</summary>
    private static BaselineBucket ZeroHistory() => Bucket(mean: 0, stddev: 0, samples: 30, days: 30);

    /// <summary>The floors NOT cleared and every statistic zero: a young baseline that has not looked long
    /// enough to claim anything.</summary>
    private static BaselineBucket Thin() => Bucket(mean: 0, stddev: 0, samples: 2, days: 2);

    /// <summary>Floors cleared, real rate: the trusted ratio arm.</summary>
    private static BaselineBucket Trusted() => Bucket(mean: 2.0, stddev: 0, samples: 30, days: 30);

    /// <summary>What a detector hands the composer: the shared function's keys, then the baseline context the
    /// detector's own <c>AddBaselineContext</c> adds (only the distinct-day count matters to the wording).</summary>
    private static Fact CountFact(string key, long count, double perHour, BaselineBucket bucket)
    {
        var rate = bucket.SampleCount > 0 ? bucket.Mean : 0;
        var metadata = CountFamilyMetadata.Build(count, perHour, rate, bucket);
        metadata["baseline_distinct_days"] = bucket.DistinctDays;
        return new Fact { Source = "anomaly", Key = key, Value = count, Metadata = metadata };
    }

    private static AdviceBlock Compose(Fact fact) =>
        FactAdvice.Compose(fact.Key, new Dictionary<string, Fact> { [fact.Key] = fact })!;

    // ---------------------------------------------------------------- the shared function

    [Fact]
    public void ZeroHistoryBucket_IsStamped_AndRatioAndIsNewAreUnchanged()
    {
        var bucket = ZeroHistory();
        Assert.True(bucket.IsZeroHistory);
        Assert.False(bucket.IsTrustworthy);

        var metadata = CountFamilyMetadata.Build(currentCount: 12, currentPerHour: 3.0, baselineRate: 0, bucket);

        Assert.Equal(1.0, metadata["baseline_zero_history"]);
        Assert.Equal(1.0, metadata["is_new"]);
        Assert.Equal(AnomalyThresholds.NoBaselineRatio, metadata["ratio"]);
        Assert.Equal(12.0, metadata["current_count"]);
        Assert.Equal(0.0, metadata["baseline_rate"]);
        Assert.Equal(30.0, metadata["baseline_samples"]);
    }

    [Fact]
    public void ThinBucket_AndTheEmptyBucket_KeepZeroHistoryAtZero_AndStayFirstOccurrences()
    {
        foreach (var bucket in new[] { Thin(), BaselineBucket.Empty })
        {
            Assert.False(bucket.IsZeroHistory);

            var metadata = CountFamilyMetadata.Build(currentCount: 12, currentPerHour: 3.0, baselineRate: 0, bucket);

            Assert.Equal(0.0, metadata["baseline_zero_history"]);
            Assert.Equal(1.0, metadata["is_new"]);
            Assert.Equal(AnomalyThresholds.NoBaselineRatio, metadata["ratio"]);
        }
    }

    [Fact]
    public void TrustedBucket_CarriesTheRealMultiple_AndNoStamp()
    {
        var bucket = Trusted();
        Assert.True(bucket.IsTrustworthy);

        var metadata = CountFamilyMetadata.Build(currentCount: 24, currentPerHour: 6.0, baselineRate: bucket.Mean, bucket);

        Assert.Equal(0.0, metadata["baseline_zero_history"]);
        Assert.Equal(0.0, metadata["is_new"]);
        Assert.Equal(3.0, metadata["ratio"]);
        Assert.Equal(2.0, metadata["baseline_rate"]);
    }

    [Fact]
    public void TheKeySet_IsTheFourOriginalKeysPlusTheStampAndItsSampleCount()
    {
        var keys = CountFamilyMetadata.Build(12, 3.0, 0, ZeroHistory()).Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray();

        Assert.Equal(
            new[] { "baseline_rate", "baseline_samples", "baseline_zero_history", "current_count", "is_new", "ratio" },
            keys);
    }

    // ---------------------------------------------------------------- the advice arm

    [Theory]
    [InlineData("ANOMALY_BLOCKING_SPIKE", 12, "12 blocked process reports this window, against a month in which this hour saw none", "standard blocking event threshold")]
    [InlineData("ANOMALY_DEADLOCK_SPIKE", 4, "4 deadlocks this window, against a month in which this hour saw none", "standard deadlock threshold")]
    public void ZeroHistoryFact_ReadsAsAMeasuredZero_NotAFirstOccurrence(string key, long count, string headline, string thresholdClause)
    {
        var fact = CountFact(key, count, perHour: count / 4.0, ZeroHistory());

        // The detector stamps a zero-history bucket is_new = 1 as well; the arm must win over it.
        Assert.Equal(1.0, fact.Metadata["is_new"]);

        var block = Compose(fact);

        Assert.Equal(headline, block.Headline);
        Assert.Contains("is not thin, it is a measured ZERO: 30 baseline samples across 30 distinct days, not one of them above zero", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("extremity", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("workload change, a deploy, or a one-off job", block.Investigation, StringComparison.Ordinal);
        Assert.Contains(thresholdClause, block.Remediation, StringComparison.Ordinal);
        Assert.Contains("on a later window", block.Remediation, StringComparison.Ordinal);

        // No multiple, no "first occurrence": neither is true of a baseline that is a measured zero.
        Assert.DoesNotContain("first occurrence", block.Headline + block.Investigation + block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("no baseline yet", block.Headline + block.Investigation + block.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("×", block.Headline + block.Investigation, StringComparison.Ordinal);
    }

    [Fact]
    public void ThinBaselineFact_KeepsTheFirstOccurrenceWording_Verbatim()
    {
        var block = Compose(CountFact("ANOMALY_BLOCKING_SPIKE", 12, perHour: 3.0, Thin()));

        Assert.Contains("12 blocked process reports", block.Headline, StringComparison.Ordinal);
        Assert.Contains("first occurrence", block.Headline, StringComparison.Ordinal);
        // #7537: the blocking spike's text ends with the sentence naming its unit (report rows, not waits).
        Assert.Contains("12 blocked process reports", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("first occurrence", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("report rows", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("blocking event threshold", block.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void TrustedBaselineFact_KeepsTheRatioWording_Verbatim()
    {
        var block = Compose(CountFact("ANOMALY_DEADLOCK_SPIKE", 24, perHour: 6.0, Trusted()));

        Assert.Contains("3×", block.Headline, StringComparison.Ordinal);
        Assert.Contains("24 deadlocks", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("3×", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("baseline 2", block.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("first occurrence", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("deadlock threshold", block.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void AFactWithoutTheStamp_ComposesAsBefore()
    {
        // A fact persisted before the stamp existed carries no baseline_zero_history key at all.
        var thin = CountFact("ANOMALY_BLOCKING_SPIKE", 12, perHour: 3.0, Thin());
        var unstampedThin = CountFact("ANOMALY_BLOCKING_SPIKE", 12, perHour: 3.0, Thin());
        unstampedThin.Metadata.Remove("baseline_zero_history");
        unstampedThin.Metadata.Remove("baseline_samples");

        var stamped = Compose(thin);
        var unstamped = Compose(unstampedThin);
        Assert.Equal(stamped.Headline, unstamped.Headline);
        Assert.Equal(stamped.Investigation, unstamped.Investigation);
        Assert.Equal(stamped.Remediation, unstamped.Remediation);

        var trusted = CountFact("ANOMALY_BLOCKING_SPIKE", 24, perHour: 6.0, Trusted());
        var unstampedTrusted = CountFact("ANOMALY_BLOCKING_SPIKE", 24, perHour: 6.0, Trusted());
        unstampedTrusted.Metadata.Remove("baseline_zero_history");
        Assert.Equal(Compose(trusted).Investigation, Compose(unstampedTrusted).Investigation);
    }

    /// <summary>#14422: a standard finding of the same run is there to read now. One under the finding bar is not.</summary>
    [Theory]
    [InlineData("ANOMALY_DEADLOCK_SPIKE", "DEADLOCKS", "trusted")]
    [InlineData("ANOMALY_DEADLOCK_SPIKE", "DEADLOCKS", "zero")]
    [InlineData("ANOMALY_DEADLOCK_SPIKE", "DEADLOCKS", "thin")]
    [InlineData("ANOMALY_BLOCKING_SPIKE", "BLOCKING_EVENTS", "trusted")]
    [InlineData("ANOMALY_BLOCKING_SPIKE", "BLOCKING_EVENTS", "zero")]
    [InlineData("ANOMALY_BLOCKING_SPIKE", "BLOCKING_EVENTS", "thin")]
    [InlineData("ANOMALY_BLOCKING_SPIKE", "BLOCKING_CHAIN", "trusted")]
    public void Spike_DoesNotSendTheReaderToALaterWindow_WhenTheStandardFactFiredInTheSameRun(string spikeKey, string standardKey, string baseline)
    {
        var bucket = baseline switch { "trusted" => Trusted(), "zero" => ZeroHistory(), _ => Thin() };
        var spike = CountFact(spikeKey, 24, perHour: 6.0, bucket);

        string RemediationWith(double severity) => FactAdvice.Compose(spikeKey, new Dictionary<string, Fact>
        {
            [spikeKey] = spike,
            [standardKey] = new Fact { Source = "blocking", Key = standardKey, Value = 24, Severity = severity },
        })!.Remediation;

        var alone = Compose(spike).Remediation;

        Assert.Equal(alone, RemediationWith(severity: 0.3));
        var fired = RemediationWith(severity: 1.0);
        Assert.NotEqual(alone, fired);
        Assert.DoesNotContain("later window", fired, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>#14422: the same for a spike measured in deviations from its baseline.</summary>
    [Theory]
    [InlineData("ANOMALY_READ_LATENCY", "current_latency_ms", "IO_READ_LATENCY_MS", false)]
    [InlineData("ANOMALY_READ_LATENCY", "current_latency_ms", "IO_READ_LATENCY_MS", true)]
    [InlineData("ANOMALY_WRITE_LATENCY", "current_latency_ms", "IO_WRITE_LATENCY_MS", false)]
    [InlineData("ANOMALY_CPU_SPIKE", "peak_cpu", "CPU_SQL_PERCENT", false)]
    [InlineData("ANOMALY_CPU_SPIKE", "peak_cpu", "CPU_SPIKE", false)]
    [InlineData("ANOMALY_MEMORY_PRESSURE", "peak_memory_pressure_pct", "RESOURCE_SEMAPHORE", false)]
    [InlineData("ANOMALY_WAIT_PROFILE", "contrib_WRITELOG", "WRITELOG", false)]
    public void DeviationSpike_DoesNotSendTheReaderToALaterWindow_WhenTheStandardFactFiredInTheSameRun(
        string spikeKey, string observedKey, string standardKey, bool zeroHistory)
    {
        var spike = new Fact
        {
            Source = "anomaly",
            Key = spikeKey,
            Value = 90,
            Metadata = new Dictionary<string, double>
            {
                [observedKey] = 90,
                ["deviation_sigma"] = 8,
                ["baseline_mean"] = zeroHistory ? 0 : 10,
                ["baseline_samples"] = 30,
                ["baseline_distinct_days"] = 30,
                ["baseline_zero_history"] = zeroHistory ? 1 : 0,
            },
        };

        string RemediationWith(double severity) => FactAdvice.Compose(spikeKey, new Dictionary<string, Fact>
        {
            [spikeKey] = spike,
            [standardKey] = new Fact { Source = "io", Key = standardKey, Value = 90, Severity = severity },
        })!.Remediation;

        var alone = Compose(spike).Remediation;
        Assert.Equal(alone, RemediationWith(severity: 0.3));

        var fired = RemediationWith(severity: 1.0);
        Assert.NotEqual(alone, fired);
        Assert.DoesNotContain("later window", fired, StringComparison.OrdinalIgnoreCase);
    }

    // #7537: ANOMALY_BLOCKING_SPIKE counts blocked process report rows, BLOCKING_EVENTS counts waits. The spike
    // text names its unit and says it is not the event count, so two figures for one window are not read as one.
    [Fact]
    public void BlockingSpike_NamesItsUnitAsReportRows_AndTheEventCountStaysWaits()
    {
        var spike = Compose(CountFact("ANOMALY_BLOCKING_SPIKE", 291, perHour: 72.75, Trusted()));

        Assert.StartsWith("291 blocked process reports this window", spike.Investigation, StringComparison.Ordinal);
        Assert.StartsWith("blocked process report rate spiked", spike.Headline, StringComparison.Ordinal);
        Assert.Contains("counts blocked process report rows", spike.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("291 blocking events", spike.Headline + spike.Investigation, StringComparison.Ordinal);

        var events = new Fact
        {
            Source = "blocking", Key = "BLOCKING_EVENTS", Value = 181,
            Metadata = new Dictionary<string, double> { ["event_count"] = 181 },
        };
        var block = FactAdvice.Compose("BLOCKING_EVENTS", new Dictionary<string, Fact> { ["BLOCKING_EVENTS"] = events })!;

        Assert.StartsWith("181 blocking events this window", block.Headline, StringComparison.Ordinal);
        Assert.Contains("Each is one wait", block.Investigation, StringComparison.Ordinal);
    }

    // #7537: when the detector took its DMV arm the rows are blocking snapshots, not blocked process reports, and the
    // baseline is still in report rows. The text names the right noun and says the units differ; the report arm is unchanged.
    [Theory]
    [InlineData("trusted")]
    [InlineData("zero")]
    [InlineData("thin")]
    public void BlockingSpike_OnTheDmvArm_NamesSnapshotRows_AndSaysTheBaselineIsInReportRows(string shape)
    {
        var bucket = shape switch { "trusted" => Trusted(), "zero" => Bucket(mean: 0, stddev: 0, samples: 30, days: 30), _ => Thin() };
        var fact = CountFact("ANOMALY_BLOCKING_SPIKE", 291, perHour: 72.75, bucket);
        var report = Compose(fact);
        fact.Metadata[CountFamilyMetadata.FromDmvSnapshotsKey] = 1;
        var dmv = Compose(fact);

        Assert.StartsWith("291 blocking snapshot rows this window", dmv.Investigation, StringComparison.Ordinal);
        Assert.Contains("counts blocking snapshot rows", dmv.Investigation, StringComparison.Ordinal);
        Assert.Contains("built from snapshot rows too", dmv.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("not measure the same thing", dmv.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("blocked process reports this window", dmv.Headline + dmv.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("is in report rows too", dmv.Investigation, StringComparison.Ordinal);
        if (shape == "trusted")
            Assert.StartsWith("blocking snapshot row rate spiked", dmv.Headline, StringComparison.Ordinal);
        else
            Assert.StartsWith("291 blocking snapshot rows this window", dmv.Headline, StringComparison.Ordinal);

        // The report arm keeps its wording, and the DMV sentence is gone from it.
        Assert.StartsWith("291 blocked process reports this window", report.Investigation, StringComparison.Ordinal);
        Assert.Contains("The baseline it is compared with is in report rows too.", report.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("snapshot", report.Headline + report.Investigation, StringComparison.Ordinal);
    }
}
