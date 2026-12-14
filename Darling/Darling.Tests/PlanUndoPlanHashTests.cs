/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Remediation;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The plan-hash check of a plan undo that forces a plan again (#10260), without a server: the hash the before image journaled for the step's plan against the
/// hash of the plan the server has behind that plan_id now. The live cases, with a SQL Server, are in <c>PlanForceToolLiveTests.Undo</c>.
/// </summary>
public sealed class PlanUndoPlanHashTests
{
    private const string H1 = "0x1111111111111111";
    private const string H2 = "0x2222222222222222";

    private static PlanChangeFacts Unforce(string? planHash) =>
        new(1, Guid.NewGuid(), 7, "srv-7", "plan_unforce", "db", 10, 20, 20, "MANUAL", AgentChangeResult.Done, null, BeforePlanHash: planHash);

    private static PlanChangeFacts ReplacedForce(string? forcedPlanHash) =>
        new(1, Guid.NewGuid(), 7, "srv-7", "plan_force", "db", 10, 20, 30, "MANUAL", AgentChangeResult.Done, null, BeforePlanHash: H2, BeforeForcedPlanHash: forcedPlanHash);

    private static DarlingMcpPlanForceTools.UndoStep Force(long planId) => new(true, planId, null, "", "");

    private static RequestedPlanState Live(long planId, string? hash) => new(planId, false, null, null, hash);

    [Fact]
    public void TheUndoOfAnUnforce_WhoseJournaledHashIsNotTheLiveOne_IsRefusedAsPlanHashChanged_NamingBoth()
    {
        var refusal = DarlingMcpPlanForceTools.UndoPlanHashRefusal(Unforce(H1), Force(20), Live(20, H2), "db");

        Assert.NotNull(refusal);
        Assert.Equal("plan_hash_changed", refusal.Reason);
        Assert.Contains(H1, refusal.Message, StringComparison.Ordinal);
        Assert.Contains(H2, refusal.Message, StringComparison.Ordinal);
        Assert.Contains("Plan 20", refusal.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// After an unforce nothing is forced, so the way out is a force of the plan meant: its current plan_id read first (the old one names another plan now), then the
    /// force tool with every argument it needs, or Query Store's force procedure by hand for a person who reached this from the Agent changes list. No plan is said to
    /// stay forced.
    /// </summary>
    [Fact]
    public void TheUndoOfAnUnforce_RefusedAsPlanHashChanged_SaysNothingIsForced_AndToForceThePlanMeantByItsCurrentPlanIdAndHash()
    {
        var refusal = DarlingMcpPlanForceTools.UndoPlanHashRefusal(Unforce(H1), Force(20), Live(20, H2), "db");

        Assert.NotNull(refusal);
        Assert.Contains("The unforce left no plan forced for query 10", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("read its current plan_id first (for example from get_query_store_top)", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("call force_query_store_plan with database_name db, query_id 10, that plan_id and its expected_plan_hash", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("or force it by hand in db with Query Store's force procedure and that plan_id", refusal.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("stays forced", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void TheUndoOfAForceThatReplacedAPlan_ChecksTheReplacedPlansJournaledHash()
    {
        var refusal = DarlingMcpPlanForceTools.UndoPlanHashRefusal(ReplacedForce(H1), Force(30), Live(30, H2), "db");

        Assert.NotNull(refusal);
        Assert.Equal("plan_hash_changed", refusal.Reason);
        Assert.Contains("Plan 30", refusal.Message, StringComparison.Ordinal);
        Assert.Null(DarlingMcpPlanForceTools.UndoPlanHashRefusal(ReplacedForce(H1), Force(30), Live(30, H1), "db"));
    }

    /// <summary>
    /// Every retry of the undo reads the same moved plan and refuses again, so the refusal names the plan the change forced (20), says it stays forced, and gives
    /// the routes that remove it: the unforce tool for that plan, or Query Store's unforce procedure by hand (the service assembly carries no unforce statement text,
    /// <c>PlanForceNoWritePathTests</c>).
    /// </summary>
    [Fact]
    public void TheUndoOfAForceThatReplacedAPlan_RefusedAsPlanHashChanged_NamesThePlanThatStaysForced_AndHowToUnforceIt()
    {
        var refusal = DarlingMcpPlanForceTools.UndoPlanHashRefusal(ReplacedForce(H1), Force(30), Live(30, H2), "db");

        Assert.NotNull(refusal);
        Assert.Contains("Plan 20 stays forced", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("call unforce_query_store_plan for plan 20", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("unforce it by hand in db", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void TheSameHash_InAnotherCase_Passes()
    {
        Assert.Null(DarlingMcpPlanForceTools.UndoPlanHashRefusal(Unforce(H1), Force(20), Live(20, H1.ToLowerInvariant()), "db"));
    }

    [Fact]
    public void ALivePlanWithNoHash_IsRefused_WhenTheImageJournaledOne()
    {
        var refusal = DarlingMcpPlanForceTools.UndoPlanHashRefusal(Unforce(H1), Force(20), Live(20, null), "db");

        Assert.NotNull(refusal);
        Assert.Equal("plan_hash_changed", refusal.Reason);
        Assert.Contains("none", refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnImageWithoutAHash_AnUnforceStep_AndAPlanTheServerNoLongerHolds_LeaveNothingToCompare()
    {
        Assert.Null(DarlingMcpPlanForceTools.UndoPlanHashRefusal(Unforce(null), Force(20), Live(20, H2), "db"));
        Assert.Null(DarlingMcpPlanForceTools.UndoPlanHashRefusal(ReplacedForce(null), Force(30), Live(30, H2), "db"));
        Assert.Null(DarlingMcpPlanForceTools.UndoPlanHashRefusal(Unforce(H1), new DarlingMcpPlanForceTools.UndoStep(false, 20, null, "", ""), Live(20, H2), "db"));
        Assert.Null(DarlingMcpPlanForceTools.UndoPlanHashRefusal(Unforce(H1), Force(20), null, "db"));
    }
}
