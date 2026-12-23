/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>The <c>test_custom_alert_rule</c> command and the viewer's rule test, interval box and list text (#12805).</summary>
public sealed class CustomAlertTestCommandTests
{
    private const string Saved =
        """{"metric":{"source":"wait_stats","measure":"wait_time_ms","aggregate":"sum","hours":1},"predicate":{"op":"ge","warnThreshold":5,"criticalThreshold":9},"evaluationIntervalSeconds":120}""";

    [Fact]
    public void TheViewerRequest_IsAPlanTheExecutorRuns()
    {
        var form = AlertRuleEditorModel.Load(Saved)!;
        var (changed, refusal) = AlertRuleTest.BuildRequest(7, Saved, Saved, form with { Warn = "6" });
        Assert.Null(refusal);
        Assert.Contains("\"definition\"", changed);
        var plan = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(1, ViewerDataService.CommandTestCustomAlertRule, null, changed, "test"));
        Assert.Equal(CommandKind.TestCustomAlertRule, plan.Kind);

        Assert.Equal(AlertRuleTest.IncompleteText, AlertRuleTest.BuildRequest(null, null, null, form with { Warn = "" }).Refusal);
    }

    [Fact]
    public void TheAnswer_ReadsAsTheWebDoes()
    {
        var answer = AlertRuleTest.ParseResult(new CommandResult("succeeded", "alert rule tested",
            """{"note":"N","results":[{"server":"a","current_value":12,"breaching":true,"severity":"Critical","no_data":false},{"server":"b","current_value":null,"breaching":false,"severity":null,"no_data":true}]}"""));
        Assert.Equal("N", answer.Text);
        Assert.Equal(("Yes \u2014 Critical", "no data"), (answer.Rows[0].Verdict, answer.Rows[1].Verdict));
        Assert.Equal("--", answer.Rows[1].WithUnit("count").ValueText);

        Assert.Equal("bad", AlertRuleTest.ParseResult(new CommandResult("succeeded", null, """{"status":"invalid","message":"bad"}""")).Text);
        Assert.Equal(AlertRuleTest.OlderServiceText, AlertRuleTest.ParseResult(new CommandResult("failed", "unknown command_type", null)).Text);
        Assert.Equal(AlertRuleTest.TimedOutText, AlertRuleTest.ParseResult(null).Text);
    }

    [Fact]
    public void TheIntervalBox_IsStoredRemovedAndLimited_AndTheListSaysMetricAndCondition()
    {
        var form = AlertRuleEditorModel.Load(Saved)!;
        Assert.Equal("120", form.IntervalSeconds);
        Assert.Null(AlertRuleEditorModel.TryBuild(Saved, form with { IntervalSeconds = "" }, out var blank));
        Assert.DoesNotContain("evaluationIntervalSeconds", blank);
        Assert.Equal("The evaluation interval must be at least 30 seconds.",
            AlertRuleEditorModel.TryBuild(Saved, form with { IntervalSeconds = "29" }, out _));
        Assert.Equal(("sum wait_time_ms", "\u2265 5 / crit 9"),
            (AlertRuleEditorModel.DescribeMetric(Saved), AlertRuleEditorModel.DescribeCondition(Saved)));
    }
}
