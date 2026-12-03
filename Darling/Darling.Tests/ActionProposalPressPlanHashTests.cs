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

    /// <summary>
    /// A force call that named no hash stores the live hash when the collected rows carry it, so a press after the plan_id moved to another plan is refused as
    /// plan_hash_not_expected even when the proposal's own rows have aged out of the store.
    /// </summary>
    [Fact]
    public void ACallThatNamedNoHash_StoresTheLiveHash_WhenTheCollectedRowsCarryIt_AndThePressRefusesAMovedPlan()
    {
        const string Moved = "0x1111111111111111";
        var stored = DarlingMcpPlanForceTools.ProposalPlanHashFor(null, Hash, [Hash.ToLowerInvariant(), null]);

        Assert.Equal(Hash, stored);
        Assert.Equal(Hash, ActionProposalPress.NamedPlanHash(Stored(stored), force: true));
        var press = DarlingMcpPlanForceTools.PlanHashRefusal("srv", "db1", 5, 7, [Moved], Moved, stored);
        Assert.NotNull(press);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashNotExpected, press.Value.Reason);
    }

    /// <summary>The hash the call named is stored as it was. A live hash the collected rows do not carry, or no live hash, stores none, so the press runs as the call did.</summary>
    [Fact]
    public void TheNamedHashWins_AndALiveHashTheStoreDoesNotCarryIsNotStored()
    {
        Assert.Equal(Hash, DarlingMcpPlanForceTools.ProposalPlanHashFor(Hash, Hash, [Hash]));
        Assert.Null(DarlingMcpPlanForceTools.ProposalPlanHashFor(null, Hash, [null]));
        Assert.Null(DarlingMcpPlanForceTools.ProposalPlanHashFor(null, Hash, []));
        Assert.Null(DarlingMcpPlanForceTools.ProposalPlanHashFor(null, null, [Hash]));
    }

    /// <summary>
    /// The person pressing named no hash, so the press's plan_hash_not_expected refusal says the plan changed since the proposal was made and to propose again, not to pass
    /// the hash of the plan they mean. Its reason and status stay, so the proposal is still superseded.
    /// </summary>
    [Fact]
    public void ThePressRefusalForAMovedPlan_SaysThePlanChangedSinceTheProposal_AndToProposeAgain()
    {
        var answer = new JsonObject
        {
            ["status"] = "refused",
            ["reason"] = DarlingMcpPlanForceTools.PlanHashNotExpected,
            ["message"] = "expected_plan_hash 0xABCDEF0123456789 is not the plan behind plan_id 7 ... pass the hash of the plan you mean. Nothing was run.",
        }.ToJsonString();

        var worded = JsonNode.Parse(ActionProposalPress.PressWordedAnswer(answer, Hash, 7)!)!.AsObject();
        var message = (string?)worded["message"] ?? "";

        Assert.Equal("refused", (string?)worded["status"]);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashNotExpected, (string?)worded["reason"]);
        Assert.Contains("plan_id 7 changed since this force was proposed", message, System.StringComparison.Ordinal);
        Assert.Contains(Hash, message, System.StringComparison.Ordinal);
        Assert.Contains("propose the force again", message, System.StringComparison.Ordinal);
        Assert.DoesNotContain("pass the hash", message, System.StringComparison.Ordinal);
    }

    /// <summary>Another refusal, or a proposal stored with no hash, keeps the tool's own answer.</summary>
    [Fact]
    public void AnotherRefusal_OrAProposalWithNoStoredHash_KeepsTheToolsAnswer()
    {
        var changed = new JsonObject { ["status"] = "refused", ["reason"] = DarlingMcpPlanForceTools.PlanHashChanged, ["message"] = "m" }.ToJsonString();
        var notExpected = new JsonObject { ["status"] = "refused", ["reason"] = DarlingMcpPlanForceTools.PlanHashNotExpected, ["message"] = "m" }.ToJsonString();

        Assert.Equal(changed, ActionProposalPress.PressWordedAnswer(changed, Hash, 7));
        Assert.Equal(notExpected, ActionProposalPress.PressWordedAnswer(notExpected, null, 7));
        Assert.Null(ActionProposalPress.PressWordedAnswer(null, Hash, 7));
    }
}
