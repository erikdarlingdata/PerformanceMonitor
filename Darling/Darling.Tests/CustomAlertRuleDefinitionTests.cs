/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The custom-alert rule definition parser/validator (#3285). The metric is validated by the compose
/// <c>TryParsePanel</c> authority (so these use a real catalog measure — wait_stats/wait_time_ms) and pinned
/// to Scalar; the predicate/hysteresis/scope/window rules are validated here.
/// </summary>
public class CustomAlertRuleDefinitionTests
{
    /// <summary>A valid Scalar metric over a real catalog measure.</summary>
    private const string Metric = "\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":1}";

    [Fact]
    public void MinimalRule_Parses_WithDefaults()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1000}}");

        Assert.Null(error);
        Assert.NotNull(def);
        Assert.Equal(CustomAlertOp.GreaterOrEqual, def!.Op);
        Assert.Equal(1000d, def.WarnThreshold);
        Assert.Null(def.CriticalThreshold);
        Assert.Null(def.LowerBound);   // a scalar rule carries no band
        Assert.Null(def.UpperBound);
        Assert.False(def.IsRange);
        Assert.Equal(1, def.BreachSamples);
        Assert.Equal(1, def.ClearSamples);
        Assert.Equal(CustomAlertScopeMode.All, def.ScopeMode);
        Assert.Equal(1.0, def.WindowHours);
    }

    [Fact]
    public void FullRule_Parses_AllFields()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25,\"criticalThreshold\":40}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"scope\":{\"mode\":\"servers\",\"servers\":[\"PROD-A\",\"PROD-B\"]}," +
            "\"evaluationIntervalSeconds\":120}");

        Assert.Null(error);
        Assert.NotNull(def);
        Assert.Equal(40, def!.CriticalThreshold);
        Assert.Equal(3, def.BreachSamples);
        Assert.Equal(2, def.ClearSamples);
        Assert.Equal(CustomAlertScopeMode.Servers, def.ScopeMode);
        Assert.Equal(120, def.EvaluationIntervalSeconds);
        Assert.True(def.AppliesTo("prod-a"));   // case-insensitive
        Assert.False(def.AppliesTo("PROD-C"));
    }

    [Fact]
    public void ScopeAll_AppliesToEveryServer()
    {
        var (def, _) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"gt\",\"warnThreshold\":1}}");
        Assert.True(def!.AppliesTo("anything"));
    }

    [Theory]
    [InlineData(20, false, AlertSeverityLevel.Warning)] // below warn
    [InlineData(30, true, AlertSeverityLevel.Warning)]  // over warn, under critical
    [InlineData(45, true, AlertSeverityLevel.Critical)] // over critical
    public void PredicateAndSeverity_GreaterOrEqual(double value, bool breaching, AlertSeverityLevel severity)
    {
        var (def, _) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25,\"criticalThreshold\":40}}");

        Assert.Equal(breaching, def!.IsBreaching(value));
        if (breaching)
        {
            Assert.Equal(severity, def.SeverityFor(value));
        }
    }

    [Fact]
    public void MissingMetric_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse("{\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    /// <summary>A key that is there twice, at the top or inside the metric, is refused as that and not as an exception.</summary>
    [Theory]
    [InlineData("{" + Metric + "," + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1000}}")]
    [InlineData("{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":1,\"hours\":2},\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1000}}")]
    public void AKeyThatIsThereTwice_IsRefused(string definition)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(definition);
        Assert.Null(def);
        Assert.Contains("twice", error!, StringComparison.Ordinal);
    }

    [Fact]
    public void MissingPredicate_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse("{" + Metric + "}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void UnknownOp_IsError()
    {
        // 'between'/'outside' are now real range ops (#3351), so an unknown op is a genuinely unrecognized token.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"nope\",\"warnThreshold\":1}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void NonScalarMetric_IsError()
    {
        // A timeBucket makes the compose panel a time series, not a single value.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"hours\":1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void CriticalNotMoreExtremeThanWarn_IsError()
    {
        // op ge means higher is worse, so critical must be >= warn.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":40,\"criticalThreshold\":25}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void WindowBeyondCeiling_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":100}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void TagScope_Parses_WithStableTagId()
    {
        // #3350: a tag-scoped rule stores the tag's STABLE integer id (scope.tagId), so a rename never
        // re-scopes it; the evaluator resolves the id -> the tag's server set at sweep time.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}," +
            "\"scope\":{\"mode\":\"tag\",\"tagId\":7}}");

        Assert.Null(error);
        Assert.NotNull(def);
        Assert.Equal(CustomAlertScopeMode.Tag, def!.ScopeMode);
        Assert.Equal(7, def.ScopeTagId);
        // A tag rule cannot be decided from a storage name alone — AppliesTo (All/Servers only) returns false.
        Assert.False(def.AppliesTo("anything"));
    }

    [Fact]
    public void TagScope_MissingTagId_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":\"tag\"}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void TagScope_NonIntegerTagId_IsError()
    {
        // A tag is stored by its stable integer id, never its name — a string tagId is rejected.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}," +
            "\"scope\":{\"mode\":\"tag\",\"tagId\":\"prod\"}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void TagScope_NonPositiveTagId_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}," +
            "\"scope\":{\"mode\":\"tag\",\"tagId\":0}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void HysteresisBelowOne_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"hysteresis\":{\"breachSamples\":0}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void ServersScopeWithEmptyList_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":\"servers\",\"servers\":[]}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    // ─────────────────────────── range ops (#3351): between / outside ───────────────────────────

    /// <summary>A valid range predicate over the shared metric: op + a two-sided band [lower, upper].</summary>
    private static string RangePredicate(string op, double lower, double upper) =>
        "{" + Metric + ",\"predicate\":{\"op\":\"" + op + "\",\"lowerBound\":" +
        lower.ToString(System.Globalization.CultureInfo.InvariantCulture) + ",\"upperBound\":" +
        upper.ToString(System.Globalization.CultureInfo.InvariantCulture) + "}}";

    [Theory]
    [InlineData("between", CustomAlertOp.Between)]
    [InlineData("outside", CustomAlertOp.Outside)]
    public void RangeRule_Parses_WithBounds_AndNoScalarThresholds(string op, CustomAlertOp expected)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(RangePredicate(op, 10, 100));

        Assert.Null(error);
        Assert.NotNull(def);
        Assert.Equal(expected, def!.Op);
        Assert.True(def.IsRange);
        Assert.Equal(10d, def.LowerBound);
        Assert.Equal(100d, def.UpperBound);
        // A range op carries the band ONLY — never the scalar warn/critical bars (mutual exclusivity).
        Assert.Null(def.WarnThreshold);
        Assert.Null(def.CriticalThreshold);
    }

    [Theory]
    [InlineData("between")]
    [InlineData("outside")]
    public void RangeOp_MissingLowerBound_IsError(string op)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"" + op + "\",\"upperBound\":100}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    [InlineData("between")]
    [InlineData("outside")]
    public void RangeOp_MissingUpperBound_IsError(string op)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"" + op + "\",\"lowerBound\":10}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    [InlineData(100, 100)] // equal bounds are not a band
    [InlineData(100, 10)]  // inverted bounds
    public void RangeOp_LowerNotLessThanUpper_IsError(double lower, double upper)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(RangePredicate("outside", lower, upper));
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    [InlineData("\"warnThreshold\":50")]
    [InlineData("\"criticalThreshold\":50")]
    public void RangeOp_CarryingScalarThreshold_IsError(string scalarKey)
    {
        // Mutual exclusivity: a between/outside predicate must NOT carry warn/critical.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"outside\",\"lowerBound\":10,\"upperBound\":100," + scalarKey + "}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    [InlineData("\"lowerBound\":10")]
    [InlineData("\"upperBound\":100")]
    public void ScalarOp_CarryingBound_IsError(string boundKey)
    {
        // Mutual exclusivity: a gt/ge/lt/le predicate must NOT carry lowerBound/upperBound.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25," + boundKey + "}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    [InlineData(5, false)]   // below the band
    [InlineData(10, true)]   // on the lower bound (inclusive)
    [InlineData(55, true)]   // inside
    [InlineData(100, true)]  // on the upper bound (inclusive)
    [InlineData(150, false)] // above the band
    public void Between_BreachesInsideTheInclusiveBand(double value, bool breaching)
    {
        var (def, _) = CustomAlertRuleDefinition.TryParse(RangePredicate("between", 10, 100));
        Assert.Equal(breaching, def!.IsBreaching(value));
        if (breaching)
        {
            // A range op is Warning-only in v1 — no critical tier.
            Assert.Equal(AlertSeverityLevel.Warning, def.SeverityFor(value));
        }
    }

    [Theory]
    [InlineData(5, true)]    // below the band
    [InlineData(10, false)]  // on the lower bound (inclusive band => not outside)
    [InlineData(55, false)]  // inside
    [InlineData(100, false)] // on the upper bound (inclusive band => not outside)
    [InlineData(150, true)]  // above the band
    public void Outside_BreachesBeyondTheInclusiveBand(double value, bool breaching)
    {
        var (def, _) = CustomAlertRuleDefinition.TryParse(RangePredicate("outside", 10, 100));
        Assert.Equal(breaching, def!.IsBreaching(value));
        if (breaching)
        {
            Assert.Equal(AlertSeverityLevel.Warning, def.SeverityFor(value));
        }
    }

    [Fact]
    public void FiredThreshold_RendersBand_ForRangeOp_WithNoNumericTwin()
    {
        // Round-trip through the delivered-alert render authority: a range op renders its band as ASCII
        // "outside <lo> - <hi>" and has no single numeric threshold value (NumericThresholdValue is null).
        var (def, _) = CustomAlertRuleDefinition.TryParse(RangePredicate("outside", 10, 100));
        var (text, numeric) = def!.FiredThreshold(AlertSeverityLevel.Warning);
        Assert.Equal("outside 10 - 100", text);
        Assert.Null(numeric);
    }

    [Fact]
    public void FiredThreshold_RendersScalarBar_ForScalarOp_WithTheCrossedValue()
    {
        var (def, _) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25,\"criticalThreshold\":40}}");
        var (warnText, warnNum) = def!.FiredThreshold(AlertSeverityLevel.Warning);
        Assert.Equal(">= 25", warnText);
        Assert.Equal(25d, warnNum);

        var (critText, critNum) = def.FiredThreshold(AlertSeverityLevel.Critical);
        Assert.Equal(">= 40", critText);
        Assert.Equal(40d, critNum);

        /* A bar under 0.001 keeps its digits, so the text never says "> 0" for it. */
        var (small, _) = CustomAlertRuleDefinition.TryParse("{" + Metric + ",\"predicate\":{\"op\":\"gt\",\"warnThreshold\":0.0003}}");
        Assert.Equal("> 0.0003", small!.FiredThreshold(AlertSeverityLevel.Warning).Text);
    }

    // ─────────────── #3373: the no-data (stalled-collector) count guard — scalar AND range ───────────────

    /// <summary>A COUNT-aggregate Scalar metric. deadlocks/deadlock_count is a count-only per-event measure, so
    /// the metric compiles to <c>COUNT(*)</c>, which reads 0 over an empty (stalled) window — never the NULL the
    /// evaluator's no-data freeze catches. A '&lt;'/'&lt;=' scalar, or a range band that fires at 0, therefore
    /// cannot tell "no events happened" from "the collector is dead".</summary>
    private const string CountMetric =
        "\"metric\":{\"source\":\"deadlocks\",\"measure\":\"deadlock_count\",\"aggregate\":\"count\",\"hours\":1}";

    /// <summary>A range predicate over the COUNT metric above.</summary>
    private static string CountRangePredicate(string op, double lower, double upper) =>
        "{" + CountMetric + ",\"predicate\":{\"op\":\"" + op + "\",\"lowerBound\":" +
        lower.ToString(System.Globalization.CultureInfo.InvariantCulture) + ",\"upperBound\":" +
        upper.ToString(System.Globalization.CultureInfo.InvariantCulture) + "}}";

    /// <summary>A range predicate over the shared NON-count metric (wait_stats/wait_time_ms/SUM).</summary>
    private static string SumRangePredicate(string op, double lower, double upper) =>
        "{" + Metric + ",\"predicate\":{\"op\":\"" + op + "\",\"lowerBound\":" +
        lower.ToString(System.Globalization.CultureInfo.InvariantCulture) + ",\"upperBound\":" +
        upper.ToString(System.Globalization.CultureInfo.InvariantCulture) + "}}";

    [Theory]
    [InlineData("lt")]
    [InlineData("le")]
    public void ScalarCountWithLessThanOrEqual_IsError_StalledCollectorTrap(string op)
    {
        // The scalar half of the count no-data guard (the range half is below): a stalled collector reads COUNT 0,
        // indistinguishable from zero events, so a '<'/'<=' count alert would false-fire on a data gap.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + CountMetric + ",\"predicate\":{\"op\":\"" + op + "\",\"warnThreshold\":5}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    // A COUNT range band that FIRES on a stalled-collector 0 is rejected (the #3373 range half of the guard).
    [InlineData("outside", 1, 100)] // 0 < lower  => outside fires on 0
    [InlineData("between", 0, 100)] // lower <= 0 <= upper => between fires on 0
    public void CountRangeBandThatFiresOnZero_IsError_StalledCollectorTrap(string op, double lower, double upper)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(CountRangePredicate(op, lower, upper));
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    // A COUNT range band that does NOT fire on 0 is fine: a stalled 0 simply does not breach, so there is no
    // ambiguity to guard against and the rule parses normally.
    [InlineData("outside", 0, 100)] // 0 is the inclusive lower edge => not outside => safe
    [InlineData("between", 1, 100)] // 0 < lower => not between => safe
    public void CountRangeBandThatDoesNotFireOnZero_Parses(string op, double lower, double upper)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(CountRangePredicate(op, lower, upper));
        Assert.Null(error);
        Assert.NotNull(def);
        Assert.True(def!.IsRange);
        Assert.False(def.BreachesOnZero()); // the guard's predicate agrees the band is safe on a stalled 0
        Assert.False(def.IsBreaching(0));   // and a stalled 0 genuinely does not breach
    }

    [Theory]
    // The guard is COUNT-specific: a non-count aggregate (SUM) whose band fires on 0 is NOT rejected, because a
    // stalled collector returns NULL for SUM/AVG (caught by the evaluator's no-data freeze), not a real 0.
    [InlineData("outside", 1, 100)]
    [InlineData("between", 0, 100)]
    public void NonCountRangeBandThatFiresOnZero_Parses(string op, double lower, double upper)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(SumRangePredicate(op, lower, upper));
        Assert.Null(error);
        Assert.NotNull(def);
        Assert.True(def!.BreachesOnZero()); // the band WOULD fire on 0, but the metric is not a COUNT...
        Assert.True(def.IsBreaching(0));    // ...so the guard leaves it alone.
    }

    [Theory]
    // BreachesOnZero is the band-at-0 verdict for a range op, and it IS IsBreaching(0) — the single authority.
    [InlineData("outside", 1, 100, true)]
    [InlineData("outside", 0, 100, false)]
    [InlineData("between", 0, 100, true)]
    [InlineData("between", 1, 100, false)]
    public void BreachesOnZero_EqualsIsBreachingAtZero_ForRangeOps(string op, double lower, double upper, bool expected)
    {
        // Use the non-count metric so a fires-on-0 band still PARSES (the count guard would reject it otherwise).
        var (def, _) = CustomAlertRuleDefinition.TryParse(SumRangePredicate(op, lower, upper));
        Assert.Equal(expected, def!.BreachesOnZero());
        Assert.Equal(def.IsBreaching(0), def.BreachesOnZero());
    }

    [Fact]
    public void BreachesOnZero_IsFalse_ForScalarOp_EvenWhenItBreachesAtZero()
    {
        // BreachesOnZero is a range-only concept; a scalar op's count trap is the separate '<'/'<=' rejection.
        // 'le 0' on a SUM metric DOES breach at 0, yet BreachesOnZero is false because the op is not a range.
        var (def, _) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"le\",\"warnThreshold\":0}}");
        Assert.True(def!.IsBreaching(0));
        Assert.False(def.BreachesOnZero());
    }

    // ─────────────────────────── #3372: the optional Critical tier for range ops ───────────────────────────

    private static string Inv(double d) => d.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>A two-tier range predicate over the shared (non-count) metric: a warn band [lower, upper] plus a
    /// crit band [critLower, critUpper] (the more-severe extension — wider for 'outside', narrower for 'between').</summary>
    private static string CritRangePredicate(string op, double lower, double upper, double critLower, double critUpper) =>
        "{" + Metric + ",\"predicate\":{\"op\":\"" + op + "\",\"lowerBound\":" + Inv(lower) + ",\"upperBound\":" + Inv(upper) +
        ",\"criticalLowerBound\":" + Inv(critLower) + ",\"criticalUpperBound\":" + Inv(critUpper) + "}}";

    [Theory]
    [InlineData("outside", 5, 200)]  // WIDER crit band, containing the warn band
    [InlineData("between", 40, 60)]  // NARROWER crit band, contained by the warn band
    public void TwoTierRange_Parses_WithCriticalBand(string op, double critLower, double critUpper)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(CritRangePredicate(op, 10, 100, critLower, critUpper));

        Assert.Null(error);
        Assert.NotNull(def);
        Assert.True(def!.IsRange);
        Assert.Equal(10d, def.LowerBound);
        Assert.Equal(100d, def.UpperBound);
        Assert.Equal(critLower, def.CriticalLowerBound);
        Assert.Equal(critUpper, def.CriticalUpperBound);
    }

    [Theory]
    // outside, warn [10,100], crit [5,200] (WIDER, containing the warn band): further OUT is more severe.
    [InlineData(50, false, AlertSeverityLevel.Warning)]   // inside the warn band -> no breach
    [InlineData(7, true, AlertSeverityLevel.Warning)]     // below warn, still inside crit (low side) -> Warning
    [InlineData(150, true, AlertSeverityLevel.Warning)]   // above warn, still inside crit (high side) -> Warning
    [InlineData(3, true, AlertSeverityLevel.Critical)]    // beyond crit on the low side -> Critical
    [InlineData(250, true, AlertSeverityLevel.Critical)]  // beyond crit on the high side -> Critical
    public void Outside_TwoTier_SeverityByBand(double value, bool breaching, AlertSeverityLevel severity)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(CritRangePredicate("outside", 10, 100, 5, 200));
        Assert.Null(error);
        Assert.Equal(breaching, def!.IsBreaching(value));
        if (breaching)
        {
            Assert.Equal(severity, def.SeverityFor(value));
        }
    }

    [Theory]
    // between, warn [10,100], crit [40,60] (NARROWER, contained by the warn band): DEEPER in is more severe.
    [InlineData(5, false, AlertSeverityLevel.Warning)]    // outside the warn band -> no breach
    [InlineData(20, true, AlertSeverityLevel.Warning)]    // inside warn, outside crit -> Warning
    [InlineData(100, true, AlertSeverityLevel.Warning)]   // warn upper edge, outside crit -> Warning
    [InlineData(50, true, AlertSeverityLevel.Critical)]   // inside the crit band -> Critical
    [InlineData(40, true, AlertSeverityLevel.Critical)]   // crit lower edge (inclusive) -> Critical
    [InlineData(60, true, AlertSeverityLevel.Critical)]   // crit upper edge (inclusive) -> Critical
    [InlineData(150, false, AlertSeverityLevel.Warning)]  // outside the warn band -> no breach
    public void Between_TwoTier_SeverityByBand(double value, bool breaching, AlertSeverityLevel severity)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(CritRangePredicate("between", 10, 100, 40, 60));
        Assert.Null(error);
        Assert.Equal(breaching, def!.IsBreaching(value));
        if (breaching)
        {
            Assert.Equal(severity, def.SeverityFor(value));
        }
    }

    [Fact]
    public void OutsideCritBand_NarrowerThanWarn_IsError()
    {
        // 'outside' needs a WIDER crit band; a narrower one ([20,80] inside [10,100]) would make Critical unreachable.
        var (def, error) = CustomAlertRuleDefinition.TryParse(CritRangePredicate("outside", 10, 100, 20, 80));
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void BetweenCritBand_WiderThanWarn_IsError()
    {
        // 'between' needs a NARROWER crit band; a wider one ([5,200] containing [10,100]) would make Critical fire
        // before (outside) Warning.
        var (def, error) = CustomAlertRuleDefinition.TryParse(CritRangePredicate("between", 10, 100, 5, 200));
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void BetweenCritBand_InvertedBounds_IsError()
    {
        // Even sitting inside the warn band, the crit bounds must be ordered (critLower <= critUpper); [60,40] fails.
        var (def, error) = CustomAlertRuleDefinition.TryParse(CritRangePredicate("between", 10, 100, 60, 40));
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Theory]
    // A lone crit bound is a half-specified band: the parser wants both or neither.
    [InlineData("\"criticalLowerBound\":5")]
    [InlineData("\"criticalUpperBound\":200")]
    public void RangeCritBand_LoneBound_IsError(string critKey)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"outside\",\"lowerBound\":10,\"upperBound\":100," + critKey + "}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void RangeCritBand_NonNumeric_IsError()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"outside\",\"lowerBound\":10,\"upperBound\":100," +
            "\"criticalLowerBound\":\"x\",\"criticalUpperBound\":200}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void TwoTier_FiredThreshold_Outside_ConveysBothBands()
    {
        // The delivered-alert render authority conveys BOTH bands, the crit band repeating the word for 'outside',
        // with the plain " - " separator and no numeric twin (a band has no single threshold value).
        var (def, _) = CustomAlertRuleDefinition.TryParse(CritRangePredicate("outside", 10, 100, 5, 200));
        var (text, numeric) = def!.FiredThreshold(AlertSeverityLevel.Critical);
        Assert.Equal("outside 10 - 100 (crit outside 5 - 200)", text);
        Assert.Null(numeric);
    }

    [Fact]
    public void TwoTier_FiredThreshold_Between_ConveysBothBands()
    {
        var (def, _) = CustomAlertRuleDefinition.TryParse(CritRangePredicate("between", 10, 100, 40, 60));
        var (text, numeric) = def!.FiredThreshold(AlertSeverityLevel.Warning);
        Assert.Equal("between 10 - 100 (crit 40 - 60)", text);
        Assert.Null(numeric);
    }

    [Fact]
    public void CountTwoTierRange_WarnBandFiresOnZero_IsError_EvenWithCritBand()
    {
        // The #3378 count guard still fires with a crit band present: the WARN band ('between' [0,100] fires on 0)
        // is the outer firing envelope, so a valid crit band nested inside it cannot make the rule safe on a
        // stalled-collector 0. (The crit band [40,60] nests correctly; the warn band is what trips the guard.)
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + CountMetric + ",\"predicate\":{\"op\":\"between\",\"lowerBound\":0,\"upperBound\":100," +
            "\"criticalLowerBound\":40,\"criticalUpperBound\":60}}");
        Assert.Null(def);
        Assert.NotNull(error);
    }

    [Fact]
    public void CountTwoTierRange_WarnBandSafeOnZero_Parses_WithCritBand()
    {
        // WARN band safe on 0 ('between' [1,100] excludes 0) with a nested crit band [40,60] -> parses; and because
        // the crit firing region is a subset of the warn firing region, the band is safe on a stalled 0 too.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + CountMetric + ",\"predicate\":{\"op\":\"between\",\"lowerBound\":1,\"upperBound\":100," +
            "\"criticalLowerBound\":40,\"criticalUpperBound\":60}}");
        Assert.Null(error);
        Assert.NotNull(def);
        Assert.True(def!.IsRange);
        Assert.Equal(40d, def.CriticalLowerBound);
        Assert.Equal(60d, def.CriticalUpperBound);
        Assert.False(def.BreachesOnZero());
    }

    // ---- #7565: perfmon_value_per_second is a rate only for one counter and one instance ----

    private const string PerfmonRatePredicate = ",\"predicate\":{\"op\":\"lt\",\"warnThreshold\":10}}";

    private static string PerfmonRateRule(string filters) =>
        "{\"metric\":{\"source\":\"perfmon_stats\",\"ratio\":\"perfmon_value_per_second\",\"hours\":1,\"filters\":[" + filters + "]}" + PerfmonRatePredicate;

    private const string CounterPin = "{\"dimension\":\"counter_name\",\"op\":\"eq\",\"value\":\"Transactions/sec\"}";
    private const string InstancePin = "{\"dimension\":\"instance_name\",\"op\":\"eq\",\"value\":\"_Total\"}";

    [Fact]
    public void PerfmonRate_NoInstancePin_IsRefused_NamingWhatToAdd()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(PerfmonRateRule(CounterPin));

        Assert.Null(def);
        Assert.NotNull(error);
        Assert.Contains("perfmon_value_per_second", error);
        Assert.Contains("instance_name", error);
        Assert.DoesNotContain("counter_name", error);   // the counter IS pinned, so only the missing pin is named
        Assert.DoesNotContain("filter server", error);         // an alert is already one server
    }

    [Fact]
    public void PerfmonRate_NoFilters_NamesBothPins()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(PerfmonRateRule(string.Empty));

        Assert.Null(def);
        Assert.Contains("counter_name", error);
        Assert.Contains("instance_name", error);
    }

    [Fact]
    public void PerfmonRate_CounterAndInstancePinned_IsAccepted()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(PerfmonRateRule(CounterPin + "," + InstancePin));

        Assert.Null(error);
        Assert.NotNull(def);
    }

    [Fact]
    public void PerfmonRate_StoredUnpinnedRule_StillParsesWhenLoaded_AndKeepsEvaluating()
    {
        var json = PerfmonRateRule(CounterPin);

        // Loading a rule saved before the check (the evaluator, test-now, the notebook builder) does not enforce it ...
        var (def, error) = CustomAlertRuleDefinition.TryParse(json, enforceWriteRules: false);
        Assert.Null(error);
        Assert.NotNull(def);

        // ... so the evaluator's load-time classification keeps it armed instead of reporting it broken.
        var row = new CustomAlertRule(1, "legacy rate", json, Description: null, Enabled: true, Version: 1,
            CreatedAt: DateTime.UtcNow, UpdatedAt: DateTime.UtcNow, UpdatedBy: null);
        var (parsed, broken) = CustomAlertEvaluator.ClassifyRules(new[] { row });
        Assert.Single(parsed);
        Assert.Empty(broken);
    }
    // ─────────────────────────── scope: every key must fit the mode (#8077) ───────────────────────────

    [Fact]
    public void ServersListWithoutMode_IsError_NamingScopeMode()
    {
        // A servers list the author wrote is never accepted and then dropped: without 'mode' the parser does
        // not guess whether the list limits the rule, it refuses and says which key is missing.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"servers\":[\"alpha\",\"beta\"]}}");

        Assert.Null(def);
        Assert.NotNull(error);
        Assert.Contains("'scope.mode'", error);
        Assert.Contains("'scope.servers'", error);
    }

    [Fact]
    public void TagIdWithoutMode_IsError_NamingScopeMode()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"tagId\":7}}");

        Assert.Null(def);
        Assert.NotNull(error);
        Assert.Contains("'scope.mode'", error);
        Assert.Contains("'scope.tagId'", error);
    }

    [Theory]
    [InlineData("all", "\"servers\":[\"alpha\"]", "'scope.servers'")]
    [InlineData("all", "\"tagId\":7", "'scope.tagId'")]
    [InlineData("servers", "\"servers\":[\"alpha\"],\"tagId\":7", "'scope.tagId'")]
    [InlineData("tag", "\"tagId\":7,\"servers\":[\"alpha\"]", "'scope.servers'")]
    public void ScopeKeyFromAnotherMode_IsError_NamingTheStrayKeyAndTheMode(string mode, string extraKeys, string strayKey)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":\"" + mode + "\"," + extraKeys + "}}");

        Assert.Null(def);
        Assert.NotNull(error);
        Assert.Contains(strayKey, error);
        Assert.Contains("'" + mode + "'", error);
    }

    [Fact]
    public void UnknownScopeKey_IsError_NamingTheKey()
    {
        // 'server' (singular) is the typo that would otherwise be ignored and leave the rule fleet-wide.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":\"servers\",\"server\":[\"alpha\"]}}");

        Assert.Null(def);
        Assert.NotNull(error);
        Assert.Contains("'server'", error);
    }

    [Fact]
    public void EmptyScopeObject_IsEveryServer()
    {
        // An empty scope carries nothing to misread, so it means every server, the same as no scope at all.
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{}}");

        Assert.Null(error);
        Assert.NotNull(def);
        Assert.Equal(CustomAlertScopeMode.All, def!.ScopeMode);
    }

    /// <summary>#12597: a 'scope' or 'hysteresis' that is not an object was ignored, so a server list became every server.</summary>
    [Theory]
    [InlineData("scope", "[\"sql1\",\"sql2\"]")]
    [InlineData("scope", "\"sql1\"")]
    [InlineData("hysteresis", "3")]
    [InlineData("hysteresis", "[3,2]")]
    public void ScopeOrHysteresisThatIsNotAnObject_IsRefused(string key, string value)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"" + key + "\":" + value + "}");

        Assert.Null(def);
        Assert.StartsWith("'" + key + "' must be an object, such as {", error);
    }

    [Theory]
    [InlineData("[\"sql1\"]")]
    [InlineData("{\"servers\":[\"sql1\"]}")]
    public void AScopeModeThatIsAListOrAnObject_IsRefused(string mode)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":" + mode + "}}");

        Assert.Null(def);
        Assert.StartsWith("'scope.mode' must be ", error);
    }

    [Fact]
    public void NullScopeAndHysteresis_KeepTheDefaults()
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(
            "{" + Metric + ",\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":null,\"hysteresis\":null}");

        Assert.Null(error);
        Assert.Equal(CustomAlertScopeMode.All, def!.ScopeMode);
        Assert.Equal((1, 1), (def.BreachSamples, def.ClearSamples));
    }
}
