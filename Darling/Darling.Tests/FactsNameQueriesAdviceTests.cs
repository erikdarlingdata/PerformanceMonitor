/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the Darling performance monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6640: what an agent reads. The card's investigation text names the queries, and <c>get_analysis_facts</c> carries
/// <c>object_name</c> for the two query facts and for no other fact.
/// </summary>
public sealed class FactsNameQueriesAdviceTests
{
    private static Fact Spills() => new()
    {
        Source = "queries", Key = "QUERY_SPILLS", Value = 1100, Severity = 1,
        ObjectName = "Db/0xSB",
        Metadata = new Dictionary<string, double> { ["total_spills"] = 1100, ["spilling_query_count"] = 4 },
        Ranked = [new("Db/0xSB", "Db", 500), new("Db/0xSA", "Db", 300)],
    };

    [Fact]
    public void QuerySpillsAdvice_NamesTheSpillingQueries()
    {
        var advice = FactAdvice.Compose("QUERY_SPILLS", new Dictionary<string, Fact> { ["QUERY_SPILLS"] = Spills() })!;
        Assert.Contains("Most spilled: Db/0xSB (500 pages (3.91 MB)), Db/0xSA (300 pages (2.34 MB)).", advice.Investigation);
    }

    [Fact]
    public void ParameterSensitivityAdvice_NamesThePlans()
    {
        var fact = new Fact
        {
            Source = "queries", Key = "PARAMETER_SENSITIVITY", Value = 200, Severity = 1,
            ObjectName = "Db/0xQB/0xPB",
            Metadata = new Dictionary<string, double> { ["worst_ratio"] = 200, ["offender_count"] = 2 },
            Ranked = [new("Db/0xQB/0xPB", "Db", 200), new("Db/0xQA/0xPA", "Db", 50)],
        };
        var advice = FactAdvice.Compose("PARAMETER_SENSITIVITY", new Dictionary<string, Fact> { ["PARAMETER_SENSITIVITY"] = fact })!;
        Assert.Contains("Db/0xQB/0xPB (200×), Db/0xQA/0xPA (50×).", advice.Investigation);
    }

    private static Fact CostlyQuery(string database, string hash) => new()
    {
        Source = "bad_actor", Key = "BAD_ACTOR_" + hash, Value = 200, Severity = 1, DatabaseName = database,
        Metadata = new Dictionary<string, double> { ["execution_count"] = 500, ["avg_cpu_ms"] = 200, ["avg_reads"] = 10 },
    };

    [Fact]
    public void ACheaperPlan_GoesToTheCostlyQueryOfItsDatabaseAndHash_WhateverTheCaseOfTheHash()
    {
        var same = CostlyQuery("Db", "0xAB12");
        var otherCase = CostlyQuery("Db", "0xcd34");
        var otherDatabase = CostlyQuery("Other", "0xAB12");

        CheaperPlanForOtherValues.AttachToBadActors(
            [new("Db", "0xAB12", 279_600, 29_600), new("Db", "0xCD34", 8_000, 2_000)], [same, otherCase, otherDatabase]);

        Assert.Equal(279.6, same.Metadata[CheaperPlanForOtherValues.CurrentPlanKey], precision: 6);
        Assert.Equal(29.6, same.Metadata[CheaperPlanForOtherValues.CheaperPlanKey], precision: 6);
        Assert.Equal(2, otherCase.Metadata[CheaperPlanForOtherValues.CheaperPlanKey], precision: 6);
        Assert.DoesNotContain(CheaperPlanForOtherValues.CheaperPlanKey, otherDatabase.Metadata.Keys);
    }

    [Fact]
    public void AJudgedPair_IsKeptFromTwiceTheCpu_AndTheLargerGapOfAQueryWins()
    {
        var found = new List<CheaperPlanForOtherValues>();
        void Record(string hash, double current, double cheaper) =>
            CheaperPlanForOtherValues.Record(found, PlanInputOutcome.DropValuesOnly, "Db", hash, "Primary", current, cheaper);

        Record("0x01", 1_999, 1_000);
        Record("0x02", 2_000, 1_000);
        Record("0x03", 9_000, 1_000);
        Record("0x03", 20_000, 5_000);
        Record("0x03", 8_000, 1_000);

        Assert.Equal([new("Db", "0x02", 2_000, 1_000), new("Db", "0x03", 20_000, 5_000)], found);
    }

    [Fact]
    public void CostlyQueryAdvice_GivesBothPlansCpu_OnlyWhenTheFactCarriesThem()
    {
        var fact = CostlyQuery("Db", "0xAB12");
        var facts = new Dictionary<string, Fact> { [fact.Key] = fact };
        var without = FactAdvice.Compose(fact.Key, facts)!;
        Assert.DoesNotContain("Query Store", without.Investigation + without.Remediation);

        fact.Metadata[CheaperPlanForOtherValues.CurrentPlanKey] = 279.6;
        fact.Metadata[CheaperPlanForOtherValues.CheaperPlanKey] = 29.6;
        var with = FactAdvice.Compose(fact.Key, facts)!;

        Assert.Contains(279.6.ToString("0.#"), with.Investigation);
        Assert.Contains(29.6.ToString("0.#") + " ms", with.Investigation);
        Assert.Contains("OPTIMIZE FOR", with.Remediation);
        Assert.Equal(without.Headline, with.Headline);
    }

    [Fact]
    public void FactPayload_AttachSubjectThenAttach_KeepsRankedLast_AndTheSubjectOnTheWire()
    {
        /* The tools' wiring: Attach(AttachSubject(card, f), f.Ranked). A swapped nesting would drop one block. */
        var fact = Spills();
        var wired = FactRanked.Attach(FactRanked.AttachSubject(new { key = "QUERY_SPILLS", value = 1100 }, fact, McpHelpers.JsonOptions), fact.Ranked, McpHelpers.JsonOptions);
        var json = (JsonObject)wired;
        Assert.Equal("Db/0xSB", (string?)json["object_name"]);
        Assert.Equal(2, json["ranked"]!.AsArray().Count);
        Assert.Equal("ranked", json.Last().Key);
    }

    [Fact]
    public void FactPayload_CarriesObjectName_ForTheTwoQueryFactsOnly()
    {
        var card = new { key = "X", value = 1 };

        var named = (JsonObject)FactRanked.AttachSubject(card, Spills(), McpHelpers.JsonOptions);
        Assert.Equal("Db/0xSB", (string?)named["object_name"]);

        var single = new Fact { Key = "QUERY_SPILLS", ObjectName = "Db/0xSB" };
        Assert.Equal("Db/0xSB", (string?)((JsonObject)FactRanked.AttachSubject(card, single, McpHelpers.JsonOptions))["object_name"]);

        /* Byte-identity: another fact, or a query fact with no name, comes back as the same reference. */
        Assert.Same(card, FactRanked.AttachSubject(card, new Fact { Key = "RUNNING_JOBS", ObjectName = "job" }, McpHelpers.JsonOptions));
        Assert.Same(card, FactRanked.AttachSubject(card, new Fact { Key = "QUERY_SPILLS" }, McpHelpers.JsonOptions));
        Assert.Equal(JsonSerializer.Serialize(card, McpHelpers.JsonOptions),
            JsonSerializer.Serialize(FactRanked.AttachSubject(card, new Fact { Key = "BAD_ACTOR", ObjectName = "q" }, McpHelpers.JsonOptions), McpHelpers.JsonOptions));
    }
}
