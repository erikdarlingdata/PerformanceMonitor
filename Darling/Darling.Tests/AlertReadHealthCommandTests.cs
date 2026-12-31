/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text.Json;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>The <c>fetch_alert_read_health</c> command (#12805): the service's plan, and the viewer's reading of its answer.</summary>
public sealed class AlertReadHealthCommandTests
{
    [Fact]
    public void ThePlan_NeedsATargetServer()
    {
        static CommandKind Kind(int? target) => DarlingCommandExecutor.ResolvePlan(
            new ClaimedCommand(1, ViewerDataService.CommandFetchAlertReadHealth, target, null, "test")).Kind;

        Assert.Equal((CommandKind.FetchAlertReadHealth, CommandKind.Fail), (Kind(7), Kind(null)));
    }

    [Fact]
    public void TheServicesAnswer_ReadsBackAsTheCounts()
    {
        const string key = "alert-read-command-12805";
        AlertReadFailureCounter.Shared.RecordReadFailure(key, "the command test read", 1_500);
        var reading = AlertReadFailureCounter.Shared.ReadFor(key);
        var json = JsonSerializer.Serialize(DarlingMcpDataTools.AlertReadHealthBlock(reading), McpHelpers.JsonOptions);

        var answer = ViewerDataService.ParseAlertReadHealthResult(new CommandResult(ViewerDataService.StatusSucceeded, null, json));

        Assert.Null(answer.Message);
        var figures = answer.Figures!;
        Assert.Equal((1L, "the command test read", 1_500L), (figures.ServerFailures, figures.Read, figures.RanForMs));
        Assert.Equal(reading.LastFailureAtUtc!.Value.Ticks / 10_000_000, figures.NewestUtc!.Value.Ticks / 10_000_000);
    }

    [Fact]
    public void NoAnswer_AnOlderService_AndAFailure_EachSayWhich()
    {
        static string? Said(CommandResult? result) => ViewerDataService.ParseAlertReadHealthResult(result).Message;

        Assert.Equal("The service did not answer in time.", Said(null));
        Assert.Equal("This service version does not report alerting reads.",
            Said(new CommandResult(ViewerDataService.StatusFailed, "unknown command_type", """{"error":"unknown command_type"}""")));
        Assert.Equal("The alerting reads could not be read.", Said(new CommandResult(ViewerDataService.StatusFailed, "boom", null)));
    }
}
