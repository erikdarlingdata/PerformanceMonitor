/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10260: Query Store reuses a plan_id after its ids restart, so one plan_id can name two plans. A force pins the plan the server has behind the plan_id now, so the force
/// checks that plan's <c>query_plan_hash</c> against the hashes the store collected under the triple, and a plan_id the store collected under two hashes needs the call to
/// name the one it means. The decision is one pure function, tested here without a server: the live tests of the tool carry the same cases through a real SQL Server.
/// </summary>
public sealed class PlanHashGuardTests
{
    private const string HashA = "0x1111111111111111";
    private const string HashB = "0x2222222222222222";
    private const string HashC = "0xABCDEF0123456789";

    private static (string Reason, string Message)? Check(string?[] collected, string? live, string? expected) =>
        DarlingMcpPlanForceTools.PlanHashRefusal("srv-7", "db1", 5, 7, collected, live, expected);

    [Fact]
    public void ALiveHashOutsideTheCollectedSet_IsRefusedAsPlanHashChanged_AndTheMessageNamesBothSides()
    {
        var refusal = Check([HashA], HashB, null);
        Assert.NotNull(refusal);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashChanged, refusal.Value.Reason);
        Assert.Contains(HashA, refusal.Value.Message, StringComparison.Ordinal);
        Assert.Contains(HashB, refusal.Value.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ALiveHashOutsideACollectedSetOfTwo_IsRefusedAsPlanHashChanged_EvenWhenTheCallNamesIt()
    {
        var refusal = Check([HashA, HashB], HashC, HashC);
        Assert.NotNull(refusal);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashChanged, refusal.Value.Reason);
        Assert.Contains(HashC, refusal.Value.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("0xabcdef0123456789", "0xABCDEF0123456789")]
    [InlineData("0xABCDEF0123456789", "0xabcdef0123456789")]
    public void ALiveHashThatIsTheCollectedOne_PassesWhateverTheCase(string collected, string live)
    {
        Assert.Null(Check([collected], live, null));
        Assert.Null(Check([collected, collected.ToUpperInvariant(), collected.ToLowerInvariant()], live, null));
    }

    [Fact]
    public void ATripleCollectedUnderTwoHashes_IsRefusedAsPlanHashAmbiguous_WhenTheCallNamesNone()
    {
        var refusal = Check([HashA, HashB], HashB, null);
        Assert.NotNull(refusal);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashAmbiguous, refusal.Value.Reason);
        Assert.Contains(HashA, refusal.Value.Message, StringComparison.Ordinal);
        Assert.Contains(HashB, refusal.Value.Message, StringComparison.Ordinal);
        Assert.Contains("expected_plan_hash", refusal.Value.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ATripleCollectedUnderTwoHashes_RunsWhenTheCallNamesTheLiveOne()
    {
        Assert.Null(Check([HashA, HashB], HashB, HashB));
        Assert.Null(Check([HashA, HashC], HashC, HashC.ToLowerInvariant()));
        Assert.Null(Check([HashA, HashB, null], HashA, HashA));
    }

    [Fact]
    public void ATripleCollectedUnderTwoHashes_IsRefusedAsPlanHashNotExpected_WhenTheCallNamesTheOtherOne()
    {
        var refusal = Check([HashA, HashB], HashB, HashA);
        Assert.NotNull(refusal);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashNotExpected, refusal.Value.Reason);
        Assert.Contains(HashA, refusal.Value.Message, StringComparison.Ordinal);
        Assert.Contains(HashB, refusal.Value.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnExpectedHashThatIsNotTheLiveOne_IsRefused_WhateverTheStoreCollected()
    {
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashNotExpected, Check([HashA], HashA, HashB)!.Value.Reason);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashNotExpected, Check([], HashA, HashB)!.Value.Reason);
        Assert.Equal(DarlingMcpPlanForceTools.PlanHashNotExpected, Check([null], HashA, HashB)!.Value.Reason);
    }

    [Fact]
    public void ATripleWithOneCollectedHash_IsNotAmbiguous_AndNeedsNoNamedHash()
    {
        Assert.Null(Check([HashA], HashA, null));
        Assert.Null(Check([HashA, HashA.ToLowerInvariant()], HashA, null));
        Assert.Null(Check([HashA, null], HashA, null));
    }

    [Fact]
    public void WithNothingToCompare_TheCheckDoesNotRefuse()
    {
        /* Every collected row carries no hash (an interval row written without one): the store says nothing about which plan the triple belonged to. */
        Assert.Null(Check([], HashA, null));
        Assert.Null(Check([null, null], HashA, null));
        /* The server has no plan behind the id: the block check refuses that on its own. */
        Assert.Null(Check([HashA, HashB], null, null));
        Assert.Null(Check([], null, null));
    }

    /// <summary>A call that names a plan is never run on a plan nothing confirms: the server reports no hash for the plan_id's plan, so the named hash cannot be checked against it.</summary>
    [Fact]
    public void ANamedHashWithNoLiveHash_IsRefusedAsPlanHashNotExpected_AndSaysItCannotBeConfirmed()
    {
        foreach (string?[] collected in new[] { new string?[] { HashA }, new string?[] { HashA, HashB }, new string?[] { }, new string?[] { null } })
        {
            var refusal = Check(collected, null, HashA);
            Assert.NotNull(refusal);
            Assert.Equal(DarlingMcpPlanForceTools.PlanHashNotExpected, refusal.Value.Reason);
            Assert.Contains(HashA, refusal.Value.Message, StringComparison.Ordinal);
            Assert.Contains("cannot be confirmed", refusal.Value.Message, StringComparison.Ordinal);
            Assert.Contains("Nothing was run", refusal.Value.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The store collected no hash for the plan_id (every row carries none), so nothing says the named plan is the one the triple belonged to: a named hash is refused, even the live
    /// one, as the live hash being none of the collected ones. The same call with no hash named is not refused, and the refusal says so: it names the live hash and tells the
    /// caller to drop expected_plan_hash, not to fetch new ids.
    /// </summary>
    [Fact]
    public void ANamedHashWithNoCollectedHash_IsRefusedAsPlanHashChanged_EvenWhenItIsTheLiveOne()
    {
        foreach (string?[] collected in new[] { new string?[] { }, new string?[] { null }, new string?[] { null, null } })
        {
            var refusal = Check(collected, HashA, HashA.ToLowerInvariant());
            Assert.NotNull(refusal);
            Assert.Equal(DarlingMcpPlanForceTools.PlanHashChanged, refusal.Value.Reason);
            Assert.Contains(HashA, refusal.Value.Message, StringComparison.Ordinal);
            Assert.Contains("none", refusal.Value.Message, StringComparison.Ordinal);
            Assert.Contains("call again without expected_plan_hash", refusal.Value.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("pass the ids of a current row", refusal.Value.Message, StringComparison.Ordinal);
            Assert.Null(Check(collected, HashA, null));
        }
    }

    /// <summary>
    /// The statement's own <c>QueryPlanHash</c> attribute is the XML's hash. A stored plan that names only other hashes than its side's is another plan's, and a plan that
    /// names none (or does not parse) is unknown, not moved.
    /// </summary>
    [Theory]
    [InlineData("<ShowPlanXML><BatchSequence><Batch><Statements><StmtSimple QueryPlanHash=\"0x1111111111111111\"/></Statements></Batch></BatchSequence></ShowPlanXML>", "0x1111111111111111", false)]
    [InlineData("<ShowPlanXML><BatchSequence><Batch><Statements><StmtSimple QueryPlanHash=\"0xABCDEF0123456789\"/></Statements></Batch></BatchSequence></ShowPlanXML>", "0xabcdef0123456789", false)]
    [InlineData("<ShowPlanXML><BatchSequence><Batch><Statements><StmtSimple QueryPlanHash=\"0x2222222222222222\"/></Statements></Batch></BatchSequence></ShowPlanXML>", "0x1111111111111111", true)]
    [InlineData("<ShowPlanXML><BatchSequence><Batch><Statements><StmtSimple QueryPlanHash=\"0x2222222222222222\"/><StmtSimple QueryPlanHash=\"0x1111111111111111\"/></Statements></Batch></BatchSequence></ShowPlanXML>", "0x1111111111111111", false)]
    [InlineData("<ShowPlanXML><BatchSequence><Batch><Statements><StmtSimple StatementText=\"x\"/></Statements></Batch></BatchSequence></ShowPlanXML>", "0x1111111111111111", false)]
    [InlineData("<ShowPlanXML><BatchSequence><Batch><Statements><StmtSimple QueryPlanHash=\"0x2222222222222222\"/></Statements></Batch></BatchSequence></ShowPlanXML>", null, false)]
    [InlineData("<ShowPlanXML><StmtSimple QueryPlanHash=\"0x2222222222222222\"", "0x1111111111111111", false)]
    [InlineData(null, "0x1111111111111111", false)]
    [InlineData("", "0x1111111111111111", false)]
    public void APlanThatNamesOnlyAnotherHash_IsTheOnesThatMoved(string? planXml, string? sideHash, bool moved) =>
        Assert.Equal(moved, InvestigationEvidenceCapture.PlanXmlNamesOnlyOtherHashes(planXml, sideHash));

    [Fact]
    public void APlanIdCollectedUnderTwoHashes_IsFoldedPerHash_WithItsOwnFigures_AndSaysItCarriesTwo()
    {
        var t = new DateTime(2026, 9, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var rows = new[]
        {
            new DarlingMcpPlanForcePrecheckTools.PlanRow(5, t, 100, 1000.0, 800.0, 10.0, t, false, null, null, null, HashA),
            new DarlingMcpPlanForcePrecheckTools.PlanRow(5, t.AddHours(1), 40, 9000.0, 8000.0, 10.0, t.AddHours(1), false, null, null, null, HashB.ToLowerInvariant()),
            new DarlingMcpPlanForcePrecheckTools.PlanRow(5, t.AddHours(2), 60, 1000.0, 800.0, 10.0, t.AddHours(2), false, null, null, null, HashA.ToLowerInvariant()),
            new DarlingMcpPlanForcePrecheckTools.PlanRow(6, t, 10, 500.0, 400.0, 1.0, t, false, null, null, null, HashA),
        };

        var folds = DarlingMcpPlanForcePrecheckTools.Fold(rows);

        var five = Assert.Single(folds, f => f.PlanId == 5);
        Assert.True(five.CarriesTwoHashes);
        Assert.Equal(200, five.Executions);
        var hashes = Assert.IsAssignableFrom<System.Collections.Generic.IReadOnlyList<DarlingMcpPlanForcePrecheckTools.PlanHashFold>>(five.Hashes);
        Assert.Equal(2, hashes.Count);
        /* The hash whose rows ran last comes first: HashA's rows ran at hour 2, in both spellings of the hash. */
        Assert.Equal(HashA, hashes[0].QueryPlanHash, StringComparer.OrdinalIgnoreCase);
        Assert.Equal(160, hashes[0].Executions);
        Assert.Equal(0.8, hashes[0].CpuPerExecMs!.Value, 6);
        Assert.Equal(1.0, hashes[0].DurationPerExecMs!.Value, 6);
        Assert.Equal(HashB, hashes[1].QueryPlanHash, StringComparer.OrdinalIgnoreCase);
        Assert.Equal(40, hashes[1].Executions);
        Assert.Equal(8.0, hashes[1].CpuPerExecMs!.Value, 6);
        Assert.Equal(9.0, hashes[1].DurationPerExecMs!.Value, 6);

        var six = Assert.Single(folds, f => f.PlanId == 6);
        Assert.False(six.CarriesTwoHashes);
        Assert.Single(six.Hashes!);
    }

    [Fact]
    public void ARowWithNoHash_IsItsOwnFold_AndIsNotASecondPlan()
    {
        var t = new DateTime(2026, 9, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var rows = new[]
        {
            new DarlingMcpPlanForcePrecheckTools.PlanRow(5, t, 100, 1000.0, 800.0, 10.0, t, false, null, null, null, HashA),
            new DarlingMcpPlanForcePrecheckTools.PlanRow(5, t.AddHours(1), 40, 1000.0, 800.0, 10.0, t.AddHours(1), false, null, null, null),
        };

        var five = Assert.Single(DarlingMcpPlanForcePrecheckTools.Fold(rows));
        Assert.Equal(2, five.Hashes!.Count);
        Assert.False(five.CarriesTwoHashes);
    }

    [Fact]
    public void TheTwoHashesWarning_NamesBothPlans_AndTheParameterThatSaysWhichOneAForceMeans()
    {
        var t = new DateTime(2026, 9, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var five = Assert.Single(DarlingMcpPlanForcePrecheckTools.Fold(
        [
            new DarlingMcpPlanForcePrecheckTools.PlanRow(5, t, 100, 1000.0, 800.0, 10.0, t, false, null, null, null, HashA),
            new DarlingMcpPlanForcePrecheckTools.PlanRow(5, t.AddHours(1), 40, 9000.0, 8000.0, 10.0, t.AddHours(1), false, null, null, null, HashB),
        ]));

        var finding = DarlingMcpPlanForcePrecheckTools.PlanIdTwoHashesFinding(five);

        Assert.Equal(DarlingMcpPlanForcePrecheckTools.CodePlanIdTwoHashes, finding.Code);
        Assert.Contains(HashA, finding.Sentence, StringComparison.Ordinal);
        Assert.Contains(HashB, finding.Sentence, StringComparison.Ordinal);
        Assert.Contains("expected_plan_hash", finding.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain(";", finding.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("—", finding.Sentence, StringComparison.Ordinal);
    }
}
