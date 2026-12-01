/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10136: the relative Warning on PostgreSQL wraparound waits for the counter to have stayed at or over its
/// setting for the shared sustained time, counted from the first sample over the line in the current run, and
/// still not to be falling. The first sample over the line is the routine forced vacuum starting, so it never
/// warns. The absolute arms and the relative Critical stay unconditional.
///
/// <para>Every test runs for both counters against the settings each one is governed by, over the pairs of values
/// the settings take: the defaults (<c>autovacuum_freeze_max_age</c> 200 million, the MultiXact one 400 million), a
/// tuned XID setting, a tuned MultiXact setting, and both tuned. The scorer's <c>GradeWraparoundCounter</c> is
/// held to the same rule at the end.</para>
/// </summary>
public class PostgresWraparoundSustainedTests
{
    private static readonly DateTime Newest = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);

    private const int Sustained = PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes;

    /// <summary>Climbing: the newest sample is the window's peak, which is how the issue's series looks.</summary>
    private const long JustOver = 1_000_000L;

    /// <summary>(autovacuum_freeze_max_age, autovacuum_multixact_freeze_max_age) pairs: both default, XID tuned, MultiXact tuned, both tuned.</summary>
    public static IEnumerable<object[]> SettingPairs() => new[]
    {
        new object[] { 200_000_000L, 400_000_000L },
        new object[] { 500_000_000L, 400_000_000L },
        new object[] { 200_000_000L, 600_000_000L },
        new object[] { 500_000_000L, 600_000_000L },
    };

    /// <summary>
    /// One database whose <paramref name="multixact"/> counter (or the XID one) is at <paramref name="age"/> with the
    /// window peak <paramref name="peak"/>, in a run over the line that began <paramref name="runMinutes"/> before the
    /// newest sample (null: not in a run). The other counter sits at a tiny age and never grades.
    /// </summary>
    private static PostgresWraparoundAlertInfo Row(
        bool multixact, long xidSetting, long multiSetting, long age, long peak, double? runMinutes)
    {
        DateTime? since = runMinutes is { } minutes ? Newest.AddMinutes(-minutes) : null;
        return multixact
            ? new PostgresWraparoundAlertInfo(
                "appdb", 1_000, age, xidSetting, multiSetting, WindowPeakXidAge: 0, WindowPeakMultiXactAge: peak,
                NewestSampleUtc: Newest, MultiXactOverLineSinceUtc: since)
            : new PostgresWraparoundAlertInfo(
                "appdb", age, 1_000, xidSetting, multiSetting, WindowPeakXidAge: peak, WindowPeakMultiXactAge: 0,
                NewestSampleUtc: Newest, XidOverLineSinceUtc: since);
    }

    private static long SettingOf(bool multixact, long xidSetting, long multiSetting) => multixact ? multiSetting : xidSetting;

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void TheFirstSampleOverTheLine_WhileClimbing_DoesNotWarn(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var setting = SettingOf(multixact, xidSetting, multiSetting);

            /* Exactly on the line and just past it, both with the age equal to the window peak: the shape that
               fired at once. A run that began at the newest sample is zero minutes long. */
            foreach (var age in new[] { setting, setting + JustOver })
            {
                Assert.Null(PostgresAlertEvaluator.EvaluateWraparound(Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: 0)));
            }
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void OverTheLineForJustUnderTheSustainedTime_WhileClimbing_DoesNotWarn(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var age = SettingOf(multixact, xidSetting, multiSetting) + JustOver;

            Assert.Null(PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: Sustained - 1)));
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void OverTheLineForTheSustainedTime_WhileClimbing_Warns_AndSaysHowLongAndHowFarFromTheWall(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var setting = SettingOf(multixact, xidSetting, multiSetting);
            var age = setting + JustOver;
            var counter = multixact ? "MultiXact" : "XID";
            var settingName = multixact ? "autovacuum_multixact_freeze_max_age" : "autovacuum_freeze_max_age";

            var finding = PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: Sustained + 5));

            Assert.NotNull(finding);
            Assert.Equal(AlertSeverityLevel.Warning, finding!.Severity);

            /* "not recovering" arrives together with how long the counter has been over the line. */
            Assert.Contains($"at {settingName} {setting:N0}", finding.ThresholdValue, StringComparison.Ordinal);
            Assert.Contains("over it for 1h 5m and not recovering", finding.ThresholdValue, StringComparison.Ordinal);
            Assert.Contains("1h 5m", finding.ShortMessage, StringComparison.Ordinal);

            /* How far the database is from the wall, against the ceiling the absolute arms use. */
            var pct = 100.0 * age / PostgresAlertEvaluator.WraparoundCeiling;
            var left = PostgresAlertEvaluator.WraparoundCeiling - age;
            Assert.Contains($"{counter} age {age:N0} in [appdb]", finding.CurrentValue, StringComparison.Ordinal);
            Assert.Contains($"{pct:0.#}% of the way to wraparound", finding.CurrentValue, StringComparison.Ordinal);

            /* Each counter names its own IDs: the MultiXact counter is not the XID counter. */
            var unitLabel = multixact ? "MultiXact IDs" : "XIDs";
            Assert.Contains($"{left:N0} {unitLabel} left", finding.CurrentValue, StringComparison.Ordinal);
            Assert.Contains($"{left:N0} {unitLabel} left", finding.ShortMessage, StringComparison.Ordinal);
            if (multixact)
            {
                Assert.DoesNotContain(" XIDs left", finding.CurrentValue, StringComparison.Ordinal);
                Assert.DoesNotContain(" XIDs left", finding.ShortMessage, StringComparison.Ordinal);
            }
            else
            {
                Assert.DoesNotContain("MultiXact IDs left", finding.CurrentValue, StringComparison.Ordinal);
                Assert.DoesNotContain("MultiXact IDs left", finding.ShortMessage, StringComparison.Ordinal);
            }
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void ExactlyTheSustainedTime_Warns_AndASingleMinuteLess_DoesNot(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var age = SettingOf(multixact, xidSetting, multiSetting) + JustOver;

            Assert.Equal(
                AlertSeverityLevel.Warning,
                PostgresAlertEvaluator.EvaluateWraparound(Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: Sustained))!.Severity);
            Assert.Null(PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: Sustained - 1)));
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void OverTheLineForTheSustainedTime_ButFalling_DoesNotWarn(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var age = SettingOf(multixact, xidSetting, multiSetting) + JustOver;

            /* Still over the line, but the window saw it higher: autovacuum is bringing it down. */
            Assert.Null(PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, xidSetting, multiSetting, age, peak: age + JustOver, runMinutes: 2 * Sustained)));
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void EverySampleInTheWindowOverTheLine_Warns(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var age = SettingOf(multixact, xidSetting, multiSetting) + JustOver;

            /* The read reports the window's first sample as the run's start when no sample is under the line:
               a run as long as the two-hour window. */
            var finding = PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: 120));

            Assert.Equal(AlertSeverityLevel.Warning, finding!.Severity);
            Assert.Contains("over it for 2h 0m and not recovering", finding.ThresholdValue, StringComparison.Ordinal);
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void ACounterNotInARun_NeverWarns_AndANewestSampleIsRequiredToCountTheRun(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var age = SettingOf(multixact, xidSetting, multiSetting) + JustOver;

            Assert.Null(PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: null)));

            /* A run start with no newest sample cannot be measured, which reads as not sustained. */
            var noNewest = Row(multixact, xidSetting, multiSetting, age, peak: age, runMinutes: 2 * Sustained) with { NewestSampleUtc = null };
            Assert.Null(PostgresAlertEvaluator.EvaluateWraparound(noNewest));
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void TheRelativeCriticalAtTwiceTheSetting_IsUnconditional_AndCarriesNoRunText(long xidSetting, long multiSetting)
    {
        foreach (var multixact in new[] { false, true })
        {
            var age = 2 * SettingOf(multixact, xidSetting, multiSetting);

            /* No run at all and a falling counter: Critical is neither gated on the run nor on the direction. */
            var finding = PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, xidSetting, multiSetting, age, peak: age + JustOver, runMinutes: null));

            Assert.Equal(AlertSeverityLevel.Critical, finding!.Severity);
            Assert.DoesNotContain("not recovering", finding.ThresholdValue, StringComparison.Ordinal);
            Assert.DoesNotContain("IDs left", finding.CurrentValue, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheAbsoluteCeilingArms_AreUnconditional_ForBothCounters()
    {
        foreach (var multixact in new[] { false, true })
        {
            /* A setting past the wall puts the relative arms out of reach: only the absolute arms can fire. */
            const long Tuned = 2_200_000_000L;

            var warning = PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, Tuned, Tuned, age: 1_100_000_000L, peak: 1_200_000_000L, runMinutes: null));
            Assert.Equal(AlertSeverityLevel.Warning, warning!.Severity);
            Assert.Contains("wraparound space", warning.ThresholdValue, StringComparison.Ordinal);
            Assert.DoesNotContain("not recovering", warning.ThresholdValue, StringComparison.Ordinal);

            var critical = PostgresAlertEvaluator.EvaluateWraparound(
                Row(multixact, Tuned, Tuned, age: 1_700_000_000L, peak: 1_800_000_000L, runMinutes: null));
            Assert.Equal(AlertSeverityLevel.Critical, critical!.Severity);
            Assert.Contains("wraparound space", critical.ThresholdValue, StringComparison.Ordinal);
        }
    }

    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void EachCounterIsJudgedOnItsOwnRun(long xidSetting, long multiSetting)
    {
        var xidAge = xidSetting + JustOver;
        var multiAge = multiSetting + JustOver;
        var xidRun = Newest.AddMinutes(-2 * Sustained);
        var multiRun = Newest.AddMinutes(-2 * Sustained);

        /* Both over the line and climbing, but only the MultiXact run has lasted: the finding names MultiXact. */
        var multiOnly = PostgresAlertEvaluator.EvaluateWraparound(new PostgresWraparoundAlertInfo(
            "appdb", xidAge, multiAge, xidSetting, multiSetting, xidAge, multiAge,
            NewestSampleUtc: Newest, XidOverLineSinceUtc: Newest, MultiXactOverLineSinceUtc: multiRun));
        Assert.Equal(AlertSeverityLevel.Warning, multiOnly!.Severity);
        Assert.StartsWith("MultiXact", multiOnly.CurrentValue, StringComparison.Ordinal);

        /* The reverse: only the XID run has lasted. */
        var xidOnly = PostgresAlertEvaluator.EvaluateWraparound(new PostgresWraparoundAlertInfo(
            "appdb", xidAge, multiAge, xidSetting, multiSetting, xidAge, multiAge,
            NewestSampleUtc: Newest, XidOverLineSinceUtc: xidRun, MultiXactOverLineSinceUtc: Newest));
        Assert.Equal(AlertSeverityLevel.Warning, xidOnly!.Severity);
        Assert.StartsWith("XID", xidOnly.CurrentValue, StringComparison.Ordinal);

        /* Neither run has lasted: no finding, though both counters are over their lines. */
        Assert.Null(PostgresAlertEvaluator.EvaluateWraparound(new PostgresWraparoundAlertInfo(
            "appdb", xidAge, multiAge, xidSetting, multiSetting, xidAge, multiAge,
            NewestSampleUtc: Newest, XidOverLineSinceUtc: Newest, MultiXactOverLineSinceUtc: Newest)));
    }

    /// <summary>
    /// The scorer's grade follows the same rule: the same run lengths give the same verdict as the alert, for each
    /// setting, rising or falling. The scorer reads minutes, the alert reads instants, and both measure the run
    /// from its first sample to the newest one.
    /// </summary>
    [Theory]
    [MemberData(nameof(SettingPairs))]
    public void TheScorersGrade_FollowsTheSameSustainedRule(long xidSetting, long multiSetting)
    {
        foreach (var setting in new[] { xidSetting, multiSetting })
        {
            var age = setting + JustOver;

            foreach (var minutes in new double[] { 0, Sustained - 1, Sustained - 0.01, Sustained, Sustained + 1, 2 * Sustained })
            {
                var climbing = PgTargetScorer.GradeWraparoundCounter(age, setting, freezingIsKeepingUp: false, minutes);
                var falling = PgTargetScorer.GradeWraparoundCounter(age, setting, freezingIsKeepingUp: true, minutes);
                var alert = PostgresAlertEvaluator.EvaluateWraparound(
                    Row(multixact: false, setting, setting, age, peak: age, runMinutes: minutes));

                if (minutes >= Sustained)
                {
                    Assert.Equal(1, climbing.Arm);
                    Assert.True(climbing.Severity >= 0.5 && climbing.Severity < 1.0, $"severity {climbing.Severity}");
                    Assert.NotNull(alert);
                }
                else
                {
                    Assert.Equal((0.0, 0), climbing);
                    Assert.Null(alert);
                }

                Assert.Equal((0.0, 0), falling);
            }

            /* A counter not in a run grades nothing, and the absolute arms and the relative Critical ignore the run. */
            Assert.Equal((0.0, 0), PgTargetScorer.GradeWraparoundCounter(age, setting, freezingIsKeepingUp: false, overLineMinutes: 0));
            Assert.Equal((1.0, 3), PgTargetScorer.GradeWraparoundCounter(2 * setting, setting, freezingIsKeepingUp: true, overLineMinutes: 0));
        }

        Assert.Equal((1.0, 4), PgTargetScorer.GradeWraparoundCounter(1_700_000_000L, 2_200_000_000L, freezingIsKeepingUp: true, overLineMinutes: 0));
        Assert.Equal(2, PgTargetScorer.GradeWraparoundCounter(1_100_000_000L, 2_200_000_000L, freezingIsKeepingUp: true, overLineMinutes: 0).Arm);
    }
}
