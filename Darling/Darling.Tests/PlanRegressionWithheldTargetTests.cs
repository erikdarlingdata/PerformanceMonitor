/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10260: the regressed-queries drill-down marks a row whose best plan has no force target (<c>best_plan_forceable</c> false, a reason, a
/// best_plan_id of 0): the id the plan ran under is also the id of another plan of the query, or the plan map holds another hash for it.
/// FactRemediation keeps such a row in its query's slot, so a secondary replica's row for the same query cannot take the slot and put a
/// statement on the primary's regression, renders its reason with no statement, and leaves it out of the force targets. These tests drive
/// the rendering and the extraction over rows built as the drill-down reader emits them, so they need no store.
/// </summary>
public sealed class PlanRegressionWithheldTargetTests
{
    private const string ForceStatement = "EXEC sys.sp_query_store_force_plan";

    private static AnalysisFinding PlanRegressionFinding(params Dictionary<string, object>[] rows) => new()
    {
        FindingId = 1,
        AnalysisTime = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc),
        ServerId = 42,
        ServerName = "SQL01",
        DatabaseName = "MyDb",
        TimeRangeStart = new DateTime(2026, 7, 1, 10, 0, 0, DateTimeKind.Utc),
        TimeRangeEnd = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc),
        Severity = 1.6,
        Confidence = 1.0,
        Category = "queries",
        StoryPath = "PLAN_REGRESSION",
        StoryPathHash = "hash_PLAN_REGRESSION",
        StoryText = "story",
        RootFactKey = "PLAN_REGRESSION",
        DrillDown = new Dictionary<string, object> { ["regressed_queries"] = rows },
    };

    /// <summary>One row as the drill-down reader emits it. A <paramref name="withheldReason"/> makes the row not forceable, with best_plan_id 0.</summary>
    private static Dictionary<string, object> Row(
        long queryId, long bestPlanId, string? replicaRole, string? withheldReason = null, bool idShared = false, double factor = 10.0)
    {
        var withheld = withheldReason is not null;
        var row = new Dictionary<string, object>
        {
            ["database"] = "MyDb",
            ["query_id"] = queryId,
            ["latest_plan_hash"] = "0xLATEST" + queryId,
            ["latest_cpu_per_exec_us"] = 1000.0,
            ["best_plan_hash"] = "0xBEST" + queryId,
            ["best_plan_id"] = withheld ? 0L : bestPlanId,
            ["best_cpu_per_exec_us"] = 100.0,
            ["regression_factor"] = factor,
            ["best_plan_forceable"] = !withheld,
            ["best_plan_withheld_reason"] = withheldReason ?? string.Empty,
            ["best_plan_id_shared"] = withheld || idShared,
        };
        if (replicaRole is not null)
            row["replica_role"] = replicaRole;

        return row;
    }

    /// <summary>The forcing state of each named (query_id, plan_id) target of the finding's database: the plan is already forced by hand, which blocks a force.</summary>
    private static Dictionary<ForcePlanTargetKey, ForcePlanTargetState> AlreadyForcedStates(params (long QueryId, long PlanId)[] targets)
    {
        var observed = new DateTime(2026, 7, 1, 11, 0, 0, DateTimeKind.Utc);
        var states = new Dictionary<ForcePlanTargetKey, ForcePlanTargetState>(ForcePlanTargetKey.Comparer);
        foreach (var (queryId, planId) in targets)
        {
            states[new ForcePlanTargetKey("MyDb", queryId, planId)] = new ForcePlanTargetState(
                PlanIsForced: true,
                PlanForcingType: "MANUAL",
                ForceFailureCount: null,
                LastForceFailureReason: null,
                PlanObservedAtUtc: observed,
                OtherForcedPlanId: null,
                OtherForcedPlanForcingType: null,
                OtherForcedPlanObservedAtUtc: null,
                ApcState: null,
                ApcStateReason: null,
                ApcRegressedPlanId: null,
                ApcLastGoodPlanId: null,
                ApcLastGoodPlanForcingType: null,
                ApcLastGoodPlanIsForced: null,
                ApcLastGoodPlanForceFailureReason: null,
                ApcExecuteActionInitiatedBy: null,
                ApcObservedAtUtc: null,
                ForceLastGoodPlanActualState: null,
                EnablementObservedAtUtc: null);
        }

        return states;
    }

    private static string HeadLine(string text) => text[..text.IndexOf(Environment.NewLine, StringComparison.Ordinal)];

    [Fact]
    public void ACardOfWithheldAndStateBlockedRows_OpensWithALineThatSaysBothAndOffersNoStatement()
    {
        /* Query 1's best plan has no force target, and the store's state blocks query 2's: no row is eligible, and neither pure line is true. */
        var finding = PlanRegressionFinding(
            Row(1, 0, null, FactRemediation.PlanIdReused),
            Row(2, 22, null));

        var text = FactRemediation.GenerateForFinding(finding, AlreadyForcedStates((2, 22)))!;

        Assert.StartsWith(FactRemediation.NoForceTargetMixed, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoEligibleForceTarget, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoForceTargetWithheld, text, StringComparison.Ordinal);
        var head = HeadLine(text);
        Assert.Contains("no plan_id names the best plan by itself", head, StringComparison.Ordinal);
        Assert.Contains("forcing state blocks the others", head, StringComparison.Ordinal);
        Assert.DoesNotContain(';', head);
        Assert.DoesNotContain('—', head);

        /* Each query keeps its own lines under the head line: the withheld row its reason, the blocked row its blocker. */
        Assert.Contains("query_id = 1, no plan_id is offered as a force", text, StringComparison.Ordinal);
        Assert.Contains("already_forced", text, StringComparison.Ordinal);
        Assert.DoesNotContain(ForceStatement, text, StringComparison.Ordinal);
        Assert.DoesNotContain("USE [", text, StringComparison.Ordinal);
    }

    [Fact]
    public void ACardOfStateBlockedRowsAlone_OpensWithTheStateLine_AndNotAWithheldOne()
    {
        var finding = PlanRegressionFinding(Row(2, 22, null), Row(3, 33, null));

        var text = FactRemediation.GenerateForFinding(finding, AlreadyForcedStates((2, 22), (3, 33)))!;

        Assert.StartsWith(FactRemediation.NoEligibleForceTarget, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoForceTargetWithheld, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoForceTargetMixed, text, StringComparison.Ordinal);
        Assert.DoesNotContain(ForceStatement, text, StringComparison.Ordinal);
    }

    [Fact]
    public void AWithheldPrimaryRow_KeepsItsQuerysSlot_SoASecondaryRowCannotPutAStatementOnThePrimary()
    {
        /* The primary's best plan has no force target, and the secondary's row for the same query has plan 99. A statement for plan 99 would
           force on the primary by the omitted @replica_group_id, on the evidence of a different replica's workload: the primary's row holds
           the slot whether or not it can be forced, so the query has no target and no statement. */
        var finding = PlanRegressionFinding(
            Row(123, 0, "PRIMARY", FactRemediation.PlanIdReused),
            Row(123, 99, "SECONDARY", factor: 12.0));

        Assert.Empty(FactRemediation.ExtractPlanRegressionTargets(finding));
        Assert.Null(FactRemediation.BuildAction(finding));

        var text = FactRemediation.GenerateForFinding(finding);
        Assert.NotNull(text);
        Assert.Contains("query_id = 123, no plan_id is offered as a force", text, StringComparison.Ordinal);
        Assert.Contains("measured on replica: PRIMARY", text, StringComparison.Ordinal);
        Assert.DoesNotContain("SECONDARY", text, StringComparison.Ordinal);
        Assert.DoesNotContain("plan_id = 99", text, StringComparison.Ordinal);
        Assert.DoesNotContain(ForceStatement, text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AWithheldSecondaryRow_YieldsTheSlotToTheForceablePrimaryRow(bool secondaryFirst)
    {
        var secondary = Row(123, 0, "SECONDARY", FactRemediation.PlanIdReused, factor: 12.0);
        var primary = Row(123, 7, "PRIMARY");
        var finding = PlanRegressionFinding(secondaryFirst ? new[] { secondary, primary } : new[] { primary, secondary });

        var target = Assert.Single(FactRemediation.ExtractPlanRegressionTargets(finding));
        Assert.Equal(7L, target.PlanId);
        Assert.Equal("PRIMARY", target.ReplicaRole);

        var text = FactRemediation.GenerateForFinding(finding);
        Assert.Contains("EXEC sys.sp_query_store_force_plan @query_id = 123, @plan_id = 7;", text, StringComparison.Ordinal);
        Assert.DoesNotContain("no plan_id is offered as a force", text, StringComparison.Ordinal);
    }

    [Fact]
    public void AWithheldRow_KeepsItsPlaceInTheCapOfFive_AndTheOtherQueriesKeepTheirStatements()
    {
        /* Query 2's best plan has no force target: it is a slot of the five like any other, in the order the rows arrived, and the queries
           around it keep their statements. */
        var finding = PlanRegressionFinding(
            Row(1, 11, null),
            Row(2, 0, null, FactRemediation.PlanHashMoved),
            Row(3, 33, null));

        var targets = FactRemediation.ExtractPlanRegressionTargets(finding);
        Assert.Equal([1L, 3L], [.. System.Linq.Enumerable.Select(targets, t => t.QueryId)]);
        Assert.NotNull(FactRemediation.BuildAction(finding));

        var text = FactRemediation.GenerateForFinding(finding)!;
        Assert.Contains("EXEC sys.sp_query_store_force_plan @query_id = 1, @plan_id = 11;", text, StringComparison.Ordinal);
        Assert.Contains("EXEC sys.sp_query_store_force_plan @query_id = 3, @plan_id = 33;", text, StringComparison.Ordinal);
        Assert.DoesNotContain("@query_id = 2,", text, StringComparison.Ordinal);
        Assert.Contains("query_id = 2, no plan_id is offered as a force", text, StringComparison.Ordinal);
        Assert.True(
            text.IndexOf("query_id = 1,", StringComparison.Ordinal) < text.IndexOf("query_id = 2,", StringComparison.Ordinal)
            && text.IndexOf("query_id = 2,", StringComparison.Ordinal) < text.IndexOf("query_id = 3,", StringComparison.Ordinal));

        /* A card with a forceable row opens with no line about withheld rows. */
        Assert.DoesNotContain(FactRemediation.NoForceTargetWithheld, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoEligibleForceTarget, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoForceTargetMixed, text, StringComparison.Ordinal);
    }

    [Fact]
    public void ACardOfWithheldRowsAlone_OpensWithItsOwnLine_AndOffersNoStatement()
    {
        var finding = PlanRegressionFinding(
            Row(1, 0, null, FactRemediation.PlanIdReused),
            Row(2, 0, null, FactRemediation.PlanHashMoved));

        Assert.Empty(FactRemediation.ExtractPlanRegressionTargets(finding));
        Assert.Null(FactRemediation.BuildAction(finding));

        var text = FactRemediation.GenerateForFinding(finding)!;
        Assert.StartsWith(FactRemediation.NoForceTargetWithheld, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoEligibleForceTarget, text, StringComparison.Ordinal);
        Assert.DoesNotContain(FactRemediation.NoForceTargetMixed, text, StringComparison.Ordinal);
        Assert.DoesNotContain(ForceStatement, text, StringComparison.Ordinal);
        Assert.DoesNotContain("USE [", text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(FactRemediation.PlanIdReused, "also the plan_id of a different plan of this query")]
    [InlineData(FactRemediation.PlanHashMoved, "the plan map holds another plan hash")]
    [InlineData(FactRemediation.PlanIdUnconfirmed, "found none of the best plan's own rows")]
    public void AWithheldRow_SaysItsReasonInPlainWords_WithBothHashesAndNoStatement(string reason, string words)
    {
        var finding = PlanRegressionFinding(Row(5, 0, null, reason));

        var text = FactRemediation.GenerateForFinding(finding)!;
        Assert.Contains("-- query_id = 5, no plan_id is offered as a force: ", text, StringComparison.Ordinal);
        Assert.Contains(words, text, StringComparison.Ordinal);
        Assert.Contains("latest plan hash: 0xLATEST5", text, StringComparison.Ordinal);
        Assert.Contains("best plan hash:   0xBEST5", text, StringComparison.Ordinal);
        Assert.Contains("regression factor: 10.0x", text, StringComparison.Ordinal);
        Assert.DoesNotContain(ForceStatement, text, StringComparison.Ordinal);
        /* One reading of the text: no semicolon and no dash the sentence needs in a comment line of words. */
        foreach (var line in text.Split('\n'))
        {
            if (line.Contains("no plan_id is offered as a force", StringComparison.Ordinal))
            {
                Assert.DoesNotContain(';', line);
                Assert.DoesNotContain('—', line);
            }
        }
    }

    [Fact]
    public void AForceableRowWhoseIdWasPickedFromSharedIds_SaysSoAboveItsStatement_AndStillHasItsStatement()
    {
        /* Plan 1202 names the best plan only, picked from among ids that also name another plan of the query: the statement stays, and a
           copied statement carries the note, since no other line of it does. */
        var finding = PlanRegressionFinding(Row(12, 1202, null, idShared: true));

        var target = Assert.Single(FactRemediation.ExtractPlanRegressionTargets(finding));
        Assert.Equal(1202L, target.PlanId);

        var text = FactRemediation.GenerateForFinding(finding)!;
        var note = text.IndexOf("another plan_id of this best plan is also the plan_id of a different plan of this query", StringComparison.Ordinal);
        var statement = text.IndexOf("EXEC sys.sp_query_store_force_plan @query_id = 12, @plan_id = 1202;", StringComparison.Ordinal);
        Assert.True(note > 0, "the note is missing");
        Assert.True(statement > note, "the statement does not follow the note");
    }

    [Fact]
    public void ARowWithNoSharedIdAndNoForceableField_RendersWithoutTheNoteAndWithItsStatement()
    {
        /* A row written before the fields existed carries neither: it is forceable and its id is its own. */
        var legacy = Row(9, 90, null);
        legacy.Remove("best_plan_forceable");
        legacy.Remove("best_plan_withheld_reason");
        legacy.Remove("best_plan_id_shared");
        var finding = PlanRegressionFinding(legacy);

        var target = Assert.Single(FactRemediation.ExtractPlanRegressionTargets(finding));
        Assert.Equal(90L, target.PlanId);

        var text = FactRemediation.GenerateForFinding(finding)!;
        Assert.Contains("EXEC sys.sp_query_store_force_plan @query_id = 9, @plan_id = 90;", text, StringComparison.Ordinal);
        Assert.DoesNotContain("another plan_id of this best plan", text, StringComparison.Ordinal);
        Assert.DoesNotContain("no plan_id is offered as a force", text, StringComparison.Ordinal);
    }
}
