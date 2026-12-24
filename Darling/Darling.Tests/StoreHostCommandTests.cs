/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>The <c>fetch_store_host</c> command (#12805): the service's plan, and the viewer's reading of its answer.</summary>
public sealed class StoreHostCommandTests
{
    private static StoreHostView Read(CommandResult? result) =>
        ViewerDataService.ParseStoreHostResult(result, new DateTime(2026, 1, 1, 1, 0, 0, DateTimeKind.Utc));

    private static StoreHostView Answer(string json) => Read(new CommandResult(ViewerDataService.StatusSucceeded, null, json));

    [Fact]
    public void TheAnswer_ReadsAsTheThreeParts_AndSaysWhatIsMissing()
    {
        var plan = DarlingCommandExecutor.ResolvePlan(
            new ClaimedCommand(1, ViewerDataService.CommandFetchStoreHost, null, null, "test"));
        Assert.Equal(CommandKind.FetchStoreHost, plan.Kind);

        var view = Answer("""
            {"platform":"Windows","containerized":false,"cloud":{"provider":null},
             "ram":{"source":null},"data_volume":{"note":null},
             "store":{"size_bytes":null,"size_unavailable_reason":"no sweep yet","uncompressed_chunk_bytes":null},
             "settings":[{"name":"shared_buffers","verdict":"stale_after_hardware_change"}],
             "planner_costs":[{"name":"random_page_cost","matches_managed":false}],"any_stale":true}
            """);

        Assert.Null(view.Message);
        Assert.Equal("One or more settings are stale after a hardware change.", view.Headline);
        Assert.Equal("unavailable (no sweep yet)", Assert.Single(view.Facts, f => f.Host == "Store size").Value);
        Assert.Equal("not detected", Assert.Single(view.Facts, f => f.Host == "Cloud").Value);
        Assert.Equal(("Stale after hardware change", "Warning"), (view.Settings[0].Verdict, view.Settings[0].Severity));
        Assert.Equal(("No", "Warning", "—"), (view.PlannerCosts[0].Matches, view.PlannerCosts[0].Severity, view.PlannerCosts[0].File));
    }

    [Fact]
    public void NoAnswer_AnOlderService_AFailure_AndAStatusReply_EachSayWhich()
    {
        Assert.Equal("The service did not answer in time.", Read(null).Message);
        Assert.Equal("The service must be updated to show the store host.",
            Read(new CommandResult(ViewerDataService.StatusFailed, "unknown command_type", """{"error":"unknown command_type"}""")).Message);
        Assert.Equal("The store host could not be read.", Read(new CommandResult(ViewerDataService.StatusFailed, "boom", null)).Message);
        Assert.Equal("Not here.", Answer("""{"status":"unavailable","message":"Not here."}""").Message);
    }
}
