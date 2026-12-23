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

namespace PerformanceMonitor.Darling.Tests;

/// <summary>The <c>fetch_daily_health_report</c> command (#12805): the service's plan, and the viewer's reading of its answer.</summary>
public sealed class DailyHealthReportCommandTests
{
    [Fact]
    public void TheAnswer_ReadsAsThePreview_OrOneSentence()
    {
        var plan = DarlingCommandExecutor.ResolvePlan(
            new ClaimedCommand(1, ViewerDataService.CommandFetchDailyHealthReport, null, null, "test"));
        Assert.Equal(CommandKind.FetchDailyHealthReport, plan.Kind);

        static DailyReportPreview Answer(string json) =>
            ViewerDataService.ParseDailyHealthReportResult(new CommandResult(ViewerDataService.StatusSucceeded, null, json));

        var built = Answer("""{"subject":"Report","text":"All quiet."}""");
        Assert.Equal((null, "Report", "All quiet."), (built.Message, built.Subject, built.Text));
        Assert.Equal("Nothing yet.", Answer("""{"status":"empty","message":"Nothing yet."}""").Message);
        Assert.Equal("The service must be updated to preview the report.", ViewerDataService.ParseDailyHealthReportResult(
            new CommandResult(ViewerDataService.StatusFailed, "unknown command_type", """{"error":"unknown command_type"}""")).Message);
        Assert.Equal("The service did not answer in time.", ViewerDataService.ParseDailyHealthReportResult(null).Message);
    }
}
