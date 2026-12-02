/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10260: a force proposal stores the plan the call named, and the press prepares the force again with it, so the plan-hash check the press runs is the call's own. The live
/// tests of the proposal (PlanForceToolLiveTests) need SQL Server; the stored target and the press's read of it are tested here without one.
/// </summary>
public sealed class ActionProposalPressPlanHashTests
{
    private const string Hash = "0xABCDEF0123456789";

    private static JsonObject Stored(string? named) => JsonSerializer.SerializeToNode(DarlingMcpPlanForceTools.ForceProposalTarget("db1", 5, 7, named))!.AsObject();

    [Fact]
    public void AForceProposalThatNamedAPlan_StoresIt_AndThePressReadsItBack()
    {
        var target = Stored(Hash);

        Assert.Equal(Hash, (string?)target[DarlingMcpPlanForceTools.ExpectedPlanHashKey]);
        Assert.Equal(Hash, ActionProposalPress.NamedPlanHash(target, force: true));
    }

    [Fact]
    public void AForceProposalThatNamedNone_HasNoNamedPlan_AndStoresTheThreeValuesAlone()
    {
        var target = Stored(null);

        Assert.Null(ActionProposalPress.NamedPlanHash(target, force: true));
        Assert.False(target.ContainsKey(DarlingMcpPlanForceTools.ExpectedPlanHashKey));
        Assert.Equal("db1", (string?)target["database"]);
        Assert.Equal(5L, (long?)target["query_id"]);
        Assert.Equal(7L, (long?)target["plan_id"]);
    }

    [Fact]
    public void AnUnforce_RunsNoPlanHashCheck_WhateverTheStoredTargetNames()
    {
        Assert.Null(ActionProposalPress.NamedPlanHash(Stored(Hash), force: false));
    }
}
