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
        long inserts = 0, long insertThreshold = 200_000, string schema = "public", bool disabled = false,
        PgVacuumRecommendations.LogRun[]? runs = null) =>
        new("appdb", schema, table, live, dead, threshold, inserts, insertThreshold, samples, behind, disabled, runs);

    /// <summary>Automatic vacuum runs from the server log, each removing <paramref name="tuples"/> dead tuples.</summary>
    private static PgVacuumRecommendations.LogRun[] Runs(int count, long tuples) =>
        Enumerable.Range(0, count).Select(_ => new PgVacuumRecommendations.LogRun(false, 4_000, tuples, 2_000_000)).ToArray();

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

    /// <summary>
    /// #12362 part B: a table autovacuum visits often (20 runs) whose runs remove little (5,000 dead rows against a 50,050 trigger) gets a RAISED
    /// trigger. The statistics views alone would lower it to 0.01, which on this table only adds runs. Under ten runs the log does not say "often".
    /// </summary>
    [Fact]
    public void ManyLogRunsThatRemoveFewTuples_GetARaisedTrigger_NotALowerOne()
    {
        var item = Build([Table(threshold: 50_050, runs: Runs(20, 5_000))]).Items.Single();
        Assert.Equal("per_table_trigger_raise", item.Kind);
        Assert.Equal(
            "ALTER TABLE \"public\".\"orders\" SET (autovacuum_vacuum_scale_factor = 0.0991, autovacuum_vacuum_threshold = 1000);", item.Sql);
        Assert.Equal(0.0991, item.Numbers["scale_factor"]);
        Assert.Equal(20, item.Numbers["log_vacuum_runs"]);
        Assert.Equal(5_000, item.Numbers["log_mean_tuples_removed"]);
        Assert.StartsWith("statistics views plus 20 automatic vacuum runs", item.Basis, StringComparison.Ordinal);
        Assert.Contains("5,000 dead tuples each", item.Summary, StringComparison.Ordinal);

        var few = Build([Table(threshold: 50_050, runs: Runs(9, 5_000))]).Items.Single();
        Assert.Equal("per_table_trigger", few.Kind);
        Assert.Contains("autovacuum_vacuum_scale_factor = 0.01,", few.Sql, StringComparison.Ordinal);

        /* A trigger already at the top of the sized range has nothing to raise: no statement, and not the lowering either. */
        var top = Build([Table(live: 20_000, dead: 15_000, threshold: 5_000, runs: Runs(20, 100))]).Items.Single();
        Assert.Equal("per_table_trigger_already_low", top.Kind);
        Assert.Null(top.Sql);
    }

    /// <summary>
    /// #12362 part B review: a run started by the insert trigger finds few dead tuples by design, so few tuples per run says nothing about an
    /// insert-heavy table. It gets no raise (its insert trigger would otherwise be raised on a comparison against the dead-tuple trigger), and a
    /// dead-trigger table's raise names the dead-tuple trigger's figure in its sentence.
    /// </summary>
    [Fact]
    public void TheRaise_AppliesOnlyToTheDeadTupleTrigger_NeverToAnInsertHeavyTable()
    {
        /* Insert trigger 20,000, dead trigger 1,000,000, 20 runs removing 50,000 each (under 10% of the dead trigger, over the insert trigger). */
        var insertHeavy = Build([Table(threshold: 1_000_000, inserts: 5_000_000, insertThreshold: 20_000, runs: Runs(20, 50_000))]).Items.Single();
        Assert.Equal("per_table_trigger", insertHeavy.Kind);
        Assert.Contains("autovacuum_vacuum_insert_scale_factor", insertHeavy.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("trigger to about", insertHeavy.Summary, StringComparison.Ordinal);
        Assert.DoesNotContain("the log confirms", insertHeavy.Summary, StringComparison.Ordinal);

        var dead = Build([Table(threshold: 50_050, runs: Runs(20, 5_000))]).Items.Single();
        Assert.Equal("per_table_trigger_raise", dead.Kind);
        Assert.Contains("of its dead-tuple trigger (50,050 rows)", dead.Summary, StringComparison.Ordinal);
        Assert.DoesNotContain("insert", dead.Summary, StringComparison.Ordinal);
    }

    /// <summary>#12362 part B review: 101 vacuum runs (the read hands over one past the cap) summarize as the newest 100 and "at least"; exactly 100 is exact.</summary>
    [Fact]
    public void OneVacuumRunPastTheCap_IsAtLeastTheCap_AndExactlyTheCapIsExact()
    {
        var past = PgVacuumRecommendations.SummarizeVacuumLogRuns(Runs(PgVacuumRecommendations.LogRunsReadPerTable + 1, 5_000));
        Assert.NotNull(past);
        Assert.True(past.AtCap);
        Assert.Equal(PgVacuumRecommendations.LogRunsReadPerTable, past.VacuumRuns);

        var exact = PgVacuumRecommendations.SummarizeVacuumLogRuns(Runs(PgVacuumRecommendations.LogRunsReadPerTable, 5_000));
        Assert.NotNull(exact);
        Assert.False(exact.AtCap);
        Assert.Equal(PgVacuumRecommendations.LogRunsReadPerTable, exact.VacuumRuns);
    }

    /// <summary>#12362 part B: runs that each remove most of the trigger's worth, on a table still behind, confirm the lower trigger the statistics views give.</summary>
    [Fact]
    public void ManyLogRunsThatRemoveManyTuples_ConfirmTheLowerTrigger()
    {
        var item = Build([Table(runs: Runs(20, 150_000))]).Items.Single();
        Assert.Equal("per_table_trigger", item.Kind);
        Assert.Equal("ALTER TABLE \"public\".\"orders\" SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);", item.Sql);
        Assert.Contains("the log confirms", item.Summary, StringComparison.Ordinal);
        Assert.Equal(150_000, item.Numbers["log_mean_tuples_removed"]);

        /* Without log runs the same table is the statistics views' lowering and carries no confirmation. */
        var plain = Build([Table()]).Items.Single();
        Assert.DoesNotContain("the log confirms", plain.Summary, StringComparison.Ordinal);
        Assert.Equal("statistics views only", plain.Basis);
    }

    /// <summary>#12362 part B: the basis sentence names the log runs when there are some, and says why it is the statistics views alone when there are none.</summary>
    [Fact]
    public void TheBasis_CountsTheLogRuns_OrSaysWhyTheViewsAloneAreUsed()
    {
        var with = Build([Table(runs: Runs(12, 150_000)), Table(table: "lines", runs: Runs(3, 150_000))]).Basis;
        Assert.StartsWith("statistics views plus 15 automatic vacuum runs from the server log", with, StringComparison.Ordinal);
        Assert.DoesNotContain(PgVacuumRecommendations.NoLogRunsReason, with, StringComparison.Ordinal);

        /* Analyze runs are not vacuum runs: a table with only those has no log basis. */
        var analyzeOnly = new[] { new PgVacuumRecommendations.LogRun(true, 100, null, null) };
        foreach (var without in new[] { Build([Table()]).Basis, Build([Table(runs: analyzeOnly)]).Basis })
        {
            Assert.StartsWith("statistics views only", without, StringComparison.Ordinal);
            Assert.Contains("log_autovacuum_min_duration is off or higher than every run", without, StringComparison.Ordinal);
        }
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
