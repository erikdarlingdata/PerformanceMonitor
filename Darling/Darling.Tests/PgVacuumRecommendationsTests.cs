/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12362 part A: the vacuum advice builder, one test per ruling. Each fails on a builder that skips the rule it names.
/// </summary>
public sealed class PgVacuumRecommendationsTests
{
    private static PgVacuumRecommendations.TableBasis Table(
        string table = "orders", long live = 1_000_000, long dead = 300_000, long threshold = 200_050, int samples = 5, int behind = 4,
        long inserts = 0, long insertThreshold = 200_000, string schema = "public", bool disabled = false) =>
        new("appdb", schema, table, live, dead, threshold, inserts, insertThreshold, samples, behind, disabled);

    private static PgVacuumRecommendations.Result Build(
        PgVacuumRecommendations.TableBasis[]? tables = null, PgVacuumRecommendations.WraparoundBasis[]? wraparound = null,
        PgVacuumRecommendations.ServerBasis? server = null, PgVacuumRecommendations.IndexPhaseBasis[]? indexPhase = null, bool managed = false) =>
        PgVacuumRecommendations.Build(
            tables ?? [], wraparound ?? [], server, indexPhase, managed,
            (schema, table) => PgIdentifier.Quote(string.IsNullOrEmpty(schema) ? "public" : schema) + "." + PgIdentifier.Quote(table));

    [Fact]
    public void ATableBehindInThreeSamples_GetsASizedAlterTable_AndOneBehindInTwoGetsNone()
    {
        var behind = Build([Table(behind: 3)]).Items.Single();
        Assert.Equal("per_table_trigger", behind.Kind);
        Assert.Equal("ALTER TABLE \"public\".\"orders\" SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);", behind.Sql);
        Assert.Equal("statistics views only", behind.Basis);
        Assert.Equal(1_000_000, behind.Numbers["live_tuples"]);
        Assert.Equal(3, behind.Numbers["samples_past_trigger"]);

        Assert.Empty(Build([Table(behind: 2)]).Items);
    }

    [Fact]
    public void ATableUnderTenThousandLiveRows_GetsNoAdvice()
    {
        Assert.Empty(Build([Table(live: 9_999, dead: 5_000, threshold: 1_000)]).Items);
        Assert.NotEmpty(Build([Table(live: 10_000, dead: 5_000, threshold: 20_000)]).Items);
    }

    [Fact]
    public void TheScaleFactorIsClampedToTheRange()
    {
        var small = Build([Table(live: 20_000, threshold: 100_000)]).Items.Single();
        Assert.Contains("autovacuum_vacuum_scale_factor = 0.2,", small.Sql, StringComparison.Ordinal);

        /* 1% of 10 million rows is 100,000 dead rows, scale factor 0.01. */
        var large = Build([Table(live: 10_000_000, dead: 3_000_000, threshold: 2_000_050)]).Items.Single();
        Assert.Contains("autovacuum_vacuum_scale_factor = 0.01,", large.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void AnInsertHeavyTable_GetsTheInsertSettingsInsteadOfTheDeadTupleOnes()
    {
        var item = Build([Table(dead: 250_000, inserts: 5_000_000, insertThreshold: 200_000)]).Items.Single();
        Assert.Equal(
            "ALTER TABLE \"public\".\"orders\" SET (autovacuum_vacuum_insert_scale_factor = 0.01, autovacuum_vacuum_insert_threshold = 1000);",
            item.Sql);

        /* No insert threshold on this server (before PostgreSQL 13): the table cannot be insert-heavy. */
        var old = Build([Table(dead: 250_000, inserts: 5_000_000, insertThreshold: -1)]).Items.Single();
        Assert.Contains("autovacuum_vacuum_scale_factor", old.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void ATriggerAlreadyBelowTheSizedOne_PrintsNoStatementThatWouldSlowAutovacuum()
    {
        /* 20,000 live rows: the default trigger is 4,050 dead rows, below the 10,000 the sizing floor gives. */
        var item = Build([Table(live: 20_000, dead: 6_000, threshold: 4_050)]).Items.Single();
        Assert.Equal("per_table_trigger_already_low", item.Kind);
        Assert.Null(item.Sql);
    }

    [Fact]
    public void WraparoundOverEightyPercent_AdvisesAFreeze_AndNeverRaisesTheFreezeMaxAge()
    {
        var over = new PgVacuumRecommendations.WraparoundBasis("appdb", "public", "events", "r", null, null, 170_000_000, 200_000_000, false);
        var under = over with { Relation = "quiet", XidAge = 159_000_000 };

        var items = Build(wraparound: [over, under]).Items;
        var item = Assert.Single(items);
        Assert.Equal("freeze_now", item.Kind);
        Assert.Equal("VACUUM (FREEZE, VERBOSE) \"public\".\"events\";", item.Sql);
        Assert.DoesNotContain("SET autovacuum_freeze_max_age", item.Sql, StringComparison.Ordinal);

        /* A TOAST table is vacuumed through its owner. */
        var toast = over with { RelKind = "t", Relation = "pg_toast_1", Schema = "pg_toast", OwnerSchema = "public", OwnerTable = "events" };
        Assert.Equal("VACUUM (FREEZE, VERBOSE) \"public\".\"events\";", Assert.Single(Build(wraparound: [toast]).Items).Sql);
    }

    [Fact]
    public void SaturatedWorkers_AdviseTwoMoreWorkersAndAHigherCostLimit_WithTheStatementsOfASelfManagedServer()
    {
        var items = Build(server: new PgVacuumRecommendations.ServerBasis(100, 40, 3, -1)).Items;
        var workers = Assert.Single(items, i => i.Kind == "workers");
        Assert.Equal("ALTER SYSTEM SET autovacuum_max_workers = 5;", workers.Sql);
        Assert.Contains("restart", workers.Summary, StringComparison.OrdinalIgnoreCase);
        var cost = Assert.Single(items, i => i.Kind == "cost_limit");
        Assert.Equal("ALTER SYSTEM SET autovacuum_vacuum_cost_limit = 2000; SELECT pg_reload_conf();", cost.Sql);
    }

    [Fact]
    public void ACostLimitAtOrOverOneThousand_GetsNoCostAdvice_AndAnIdleServerGetsNoServerAdvice()
    {
        var high = Build(server: new PgVacuumRecommendations.ServerBasis(100, 40, 3, 1_000)).Items;
        Assert.DoesNotContain(high, i => i.Kind == "cost_limit");
        Assert.Contains(high, i => i.Kind == "workers");

        Assert.Empty(Build(server: new PgVacuumRecommendations.ServerBasis(100, 9, 3, -1)).Items);
        Assert.Empty(Build(server: new PgVacuumRecommendations.ServerBasis(100, 0, 3, -1)).Items);
    }

    [Fact]
    public void ARecommendationOnAManagedEngine_SaysParameterGroup_AndCarriesNoAlterSystem()
    {
        var items = Build(server: new PgVacuumRecommendations.ServerBasis(100, 40, 3, 200), managed: true).Items;
        Assert.All(items, i =>
        {
            Assert.Null(i.Sql);
            Assert.Contains("parameter group / server parameters", i.Summary, StringComparison.Ordinal);
            Assert.DoesNotContain("ALTER SYSTEM", i.Summary, StringComparison.Ordinal);
        });
        Assert.Equal(2, items.Count);
    }

    [Fact]
    public void IdentifiersAreQuoted_SoAMixedCaseNameWithAQuoteRunsAsWritten()
    {
        var item = Build([Table(table: "Order\"s", schema: "Sales")]).Items.Single();
        Assert.Equal(
            "ALTER TABLE \"Sales\".\"Order\"\"s\" SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);",
            item.Sql);
    }

    [Fact]
    public void IndexPhaseDominates_WhenMostProgressSamplesAreInAnIndexPhase_AndIsLeftOutWithoutProgressSamples()
    {
        var dominated = new PgVacuumRecommendations.IndexPhaseBasis("appdb", "public.orders", 10, 7);
        var balanced = new PgVacuumRecommendations.IndexPhaseBasis("appdb", "public.lines", 10, 4);
        var tooFew = new PgVacuumRecommendations.IndexPhaseBasis("appdb", "public.tiny", 2, 2);

        var result = Build(indexPhase: [dominated, balanced, tooFew]);
        var item = Assert.Single(result.Items);
        Assert.Equal("index_phase", item.Kind);
        Assert.Equal("public.orders", item.Target);
        Assert.Contains("get_pg_index_usage", item.Summary, StringComparison.Ordinal);
        Assert.True(result.ProgressCollected);

        var without = Build(indexPhase: null);
        Assert.False(without.ProgressCollected);
        Assert.Contains("not stored", without.Basis, StringComparison.Ordinal);
    }

    [Fact]
    public void TheResult_StatesThatLargeTableThresholdsAreNotChecked()
    {
        Assert.Contains("very large tables", Build().LargeTableNote, StringComparison.Ordinal);
    }

    [Fact]
    public void ATableWithAutovacuumOff_GetsTheSwitchBackAdvice_AndNoTriggerSizing()
    {
        var item = Build([Table(disabled: true)]).Items.Single();
        Assert.Equal("autovacuum_disabled", item.Kind);
        Assert.Equal("ALTER TABLE \"public\".\"orders\" SET (autovacuum_enabled = true);", item.Sql);
        Assert.DoesNotContain("scale_factor", item.Numbers.Keys);
        Assert.Contains("autovacuum_enabled = false", item.Summary, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailingAdviceRead_ReturnsTheSectionUnavailableWithItsReason_AndACancellationStillStops()
    {
        var section = System.Text.Json.JsonSerializer.Serialize(await DarlingMcpPgAutovacuumTools.GuardedRecommendationsAsync(
            () => throw new InvalidOperationException("the read failed"), null));
        using var doc = System.Text.Json.JsonDocument.Parse(section);
        Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("tables on this page are unaffected", doc.RootElement.GetProperty("reason").GetString(), StringComparison.Ordinal);

        await Assert.ThrowsAsync<OperationCanceledException>(() => DarlingMcpPgAutovacuumTools.GuardedRecommendationsAsync(
            () => throw new OperationCanceledException(), null));
    }
}
