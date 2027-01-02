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
        PgVacuumRecommendations.ServerBasis? server = null, PgVacuumRecommendations.IndexPhaseBasis[]? indexPhase = null, bool managed = false,
        PgVacuumRecommendations.DatabaseAgeBasis[]? databaseAges = null, bool logReadFailed = false) =>
        PgVacuumRecommendations.Build(
            tables ?? [], wraparound ?? [], server, indexPhase, managed,
            (schema, table) => PgIdentifier.Quote(string.IsNullOrEmpty(schema) ? "public" : schema) + "." + PgIdentifier.Quote(table), databaseAges, logReadFailed);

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

    private static readonly DateTime BehindSince = new(2026, 12, 1, 10, 0, 0, DateTimeKind.Unspecified);

    private static PgVacuumRecommendations.OpenTransactionBasis OpenSince(DateTime start) =>
        new(101, "billing", "app_user", "active", (long)(BehindSince.AddHours(2) - start).TotalMilliseconds, start);

    /// <summary>#14569: dead rows an older open transaction can keep get no trigger change, also where the log runs alone would raise it.</summary>
    [Fact]
    public void AnOpenTransactionOlderThanTheRunPastTheTrigger_GetsNoStatement()
    {
        var open = OpenSince(BehindSince.AddHours(-1));
        var items = Build([
            Table() with { BehindSinceUtc = BehindSince, OpenTransaction = open },
            Table("visited", runs: Runs(20, 5_000)) with { BehindSinceUtc = BehindSince, OpenTransaction = open },
        ]).Items;

        Assert.Equal(2, items.Count);
        Assert.All(items, item =>
        {
            Assert.Equal("per_table_open_transaction", item.Kind);
            Assert.Null(item.Sql);
            foreach (var fact in new[] { "billing", "app_user", "active", "xact_start", "pg_terminate_backend" })
                Assert.Contains(fact, item.Summary, StringComparison.Ordinal);
            Assert.Equal(3 * 3_600_000, item.Numbers["open_transaction_ms"]);
        });
    }

    /// <summary>#14569: a transaction younger than the run, a table under its line now, an insert-heavy table and a table with autovacuum off keep their advice.</summary>
    [Fact]
    public void AnOpenTransactionThatCannotExplainTheRun_ChangesNothing()
    {
        var older = OpenSince(BehindSince.AddHours(-1));
        var plain = new[] { Table(), Table(), Table(inserts: 5_000_000), Table(disabled: true) };
        var withOpen = new[]
        {
            plain[0] with { BehindSinceUtc = BehindSince, OpenTransaction = OpenSince(BehindSince.AddMinutes(1)) },
            plain[1] with { BehindSinceUtc = null, OpenTransaction = older },
            plain[2] with { BehindSinceUtc = BehindSince, OpenTransaction = older },
            plain[3] with { BehindSinceUtc = BehindSince, OpenTransaction = older },
        };

        Assert.Equal(
            Build(plain).Items.Select(i => (i.Kind, i.Sql, i.Summary)),
            Build(withOpen).Items.Select(i => (i.Kind, i.Sql, i.Summary)));
        Assert.All(Build(withOpen).Items, i => Assert.NotNull(i.Sql));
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
        foreach (var without in new[] { Build([Table()]), Build([Table(runs: analyzeOnly)]) })
        {
            Assert.StartsWith("statistics views only", without.Basis, StringComparison.Ordinal);
            Assert.Contains("log_autovacuum_min_duration is off or higher than every run", without.Limits, StringComparison.Ordinal);
        }
    }

    /// <summary>#12504: a log read the store did not answer leaves the tables without runs, and the limits say the read failed. A read that answered with no runs keeps the no-runs reason.</summary>
    [Fact]
    public void AFailedLogRead_GivesTheReadFailedSentence_AndAnEmptyAnsweredReadKeepsTheNoRunsOne()
    {
        var failed = Build([Table()], logReadFailed: true).Limits;
        Assert.Contains(PgVacuumRecommendations.LogReadFailedReason, failed, StringComparison.Ordinal);
        Assert.DoesNotContain(PgVacuumRecommendations.NoLogRunsReason, failed, StringComparison.Ordinal);

        var answeredEmpty = Build([Table()]).Limits;
        Assert.Contains(PgVacuumRecommendations.NoLogRunsReason, answeredEmpty, StringComparison.Ordinal);
        Assert.DoesNotContain(PgVacuumRecommendations.LogReadFailedReason, answeredEmpty, StringComparison.Ordinal);

        /* No table meets the bar, so no log read was asked for: the bar sentence stands and the failure is not named. */
        var noTable = Build(logReadFailed: true);
        Assert.Contains(PgVacuumRecommendations.NoBehindTablesNote, noTable.Basis, StringComparison.Ordinal);
        Assert.DoesNotContain(PgVacuumRecommendations.LogReadFailedReason, noTable.Basis + noTable.Limits, StringComparison.Ordinal);
    }

    /// <summary>#12485: the log is asked about the tables that meet the bar for advice only. With none, the basis names the bar and does not blame the log or its logging threshold. A table over its trigger in 2 samples, or with 9,999 live rows, is under the bar.</summary>
    [Fact]
    public void WithNoTableMeetingTheBar_TheBasisSaysSoAndDoesNotBlameTheLog()
    {
        foreach (var basis in new[] { Build().Basis, Build([Table(behind: 2)]).Basis, Build([Table(live: 9_999)]).Basis })
        {
            Assert.StartsWith("statistics views only", basis, StringComparison.Ordinal);
            Assert.Contains(PgVacuumRecommendations.NoBehindTablesNote, basis, StringComparison.Ordinal);
            Assert.DoesNotContain(PgVacuumRecommendations.NoLogRunsReason, basis, StringComparison.Ordinal);
            Assert.DoesNotContain("log_autovacuum_min_duration", basis, StringComparison.Ordinal);
        }
    }

    /// <summary>#12485: a table behind its trigger with no vacuum run in the log keeps the reason the log may be unread or under its threshold.</summary>
    [Fact]
    public void WithATableBehindAndNoLogRun_TheLimitsKeepTheLogReason()
    {
        foreach (var result in new[] { Build([Table()]), Build([Table(), Table(table: "lines", behind: 1)]) })
        {
            Assert.Contains(PgVacuumRecommendations.NoLogRunsReason, result.Limits, StringComparison.Ordinal);
            Assert.DoesNotContain(PgVacuumRecommendations.NoBehindTablesNote, result.Basis, StringComparison.Ordinal);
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

    private const long FreezeMax = 200_000_000;

    private static PgVacuumRecommendations.WraparoundBasis Aged(string relation, long age) =>
        new("appdb", "public", relation, "r", null, null, age, FreezeMax, false);

    [Fact]
    public void FreezeNow_FiresOnlyForATableOverTheFreezeDuePoint_WithItsOwnAge_AndTheWraparoundReadAgrees()
    {
        /* #12406: the database age (the oldest table) is past the due point. The older table is over the due point and the other is at 95 percent of
           it, which get_pg_wraparound_risk reads as freeze_not_due, so only the first gets freeze_now. */
        var over = Aged("events", 230_000_000);
        var under = Aged("quiet", 190_000_000);

        var item = Assert.Single(Build(wraparound: [over, under]).Items);
        Assert.Equal("freeze_now", item.Kind);
        Assert.Equal("\"public\".\"events\"", item.Target);
        Assert.Equal("VACUUM (FREEZE, VERBOSE) \"public\".\"events\";", item.Sql);
        Assert.Equal(230_000_000, item.Numbers["xid_age"]);
        Assert.Equal(FreezeMax, item.Numbers["autovacuum_freeze_max_age"]);
        Assert.Equal(30_000_000, item.Numbers["xids_past_freeze_max_age"]);
        Assert.DoesNotContain("SET autovacuum_freeze_max_age", item.Sql, StringComparison.Ordinal);
        Assert.Contains("30,000,000 past it", item.Summary, StringComparison.Ordinal);

        Assert.NotEqual("freeze_not_due", DarlingMcpPgWraparoundTools.FreezeState(over.XidAge, over.XidAge, FreezeMax).State);
        Assert.Equal("freeze_not_due", DarlingMcpPgWraparoundTools.FreezeState(under.XidAge, over.XidAge, FreezeMax).State);
    }

    [Fact]
    public void FreezeNow_IsNotGiven_WhenEveryTableIsUnderTheFreezeDuePoint_OrTheSettingIsMissing()
    {
        Assert.Empty(Build(wraparound: [Aged("a", 199_999_999), Aged("b", 170_000_000), Aged("c", 10_000_000)]).Items);
        Assert.Equal("freeze_not_due", DarlingMcpPgWraparoundTools.FreezeState(199_999_999, 199_999_999, FreezeMax).State);

        /* At the setting exactly is due, as the wraparound read says. */
        Assert.Single(Build(wraparound: [Aged("a", FreezeMax)]).Items);
        Assert.NotEqual("freeze_not_due", DarlingMcpPgWraparoundTools.FreezeState(FreezeMax, FreezeMax, FreezeMax).State);

        /* No autovacuum_freeze_max_age collected: no judgement, so no advice. */
        var none = Aged("a", 900_000_000) with { FreezeMaxAge = 0 };
        Assert.Empty(Build(wraparound: [none]).Items);
    }

    [Fact]
    public void FreezeNow_IsLeftOut_WhenAutovacuumRanOnTheTableAfterTheAgeWasSampled()
    {
        /* #12430: the age was sampled at 10:00. A run at 10:30 is newer than the sample, so the age is stale and the table gets no freeze item. */
        var sampled = new DateTime(2026, 12, 21, 10, 0, 0, DateTimeKind.Utc);
        var due = Aged("events", 230_000_000) with { SampledAtUtc = sampled };

        Assert.Empty(Build(wraparound: [due with { LastVacuumRunUtc = sampled.AddMinutes(30) }]).Items);

        /* A run before the sample is already in the age, and no run read leaves the item in. */
        Assert.Single(Build(wraparound: [due with { LastVacuumRunUtc = sampled.AddMinutes(-30) }]).Items);
        Assert.Single(Build(wraparound: [due]).Items);

        /* A TOAST table is judged by its owner's run: the heap and TOAST rows share it, so both are left out. */
        var toast = due with { RelKind = "t", Relation = "pg_toast_1", Schema = "pg_toast", OwnerSchema = "public", OwnerTable = "events", LastVacuumRunUtc = sampled.AddMinutes(30) };
        Assert.Empty(Build(wraparound: [due with { LastVacuumRunUtc = sampled.AddMinutes(30) }, toast]).Items);
    }

    [Fact]
    public void ADatabaseAgePastTheDuePoint_WithNoRelationInTheListPastIt_IsExplained_AndOtherwiseNothingIsSaid()
    {
        var measured = new DateTime(2026, 12, 21, 11, 0, 0, DateTimeKind.Utc);
        var captured = new DateTime(2026, 12, 21, 10, 0, 0, DateTimeKind.Utc);
        var dbAge = new PgVacuumRecommendations.DatabaseAgeBasis("appdb", 230_000_000, FreezeMax, measured, captured);

        /* The list holds nothing past the due point: its oldest relation holds the database age, and the reply says so. */
        var note = Build(wraparound: [Aged("quiet", 150_000_000)], databaseAges: [dbAge]).FreezeListNote;
        Assert.NotNull(note);
        Assert.Contains("appdb", note, StringComparison.Ordinal);
        Assert.Contains("230,000,000", note, StringComparison.Ordinal);
        Assert.Contains("150,000,000", note, StringComparison.Ordinal);

        /* A database with no row in the list was not read: the reply says the list was not captured for it, not that a relation is missing from it. */
        var unread = Build(databaseAges: [dbAge with { ListCapturedAtUtc = null }]).FreezeListNote;
        Assert.NotNull(unread);
        Assert.Contains("not captured for this database", unread, StringComparison.Ordinal);
        Assert.DoesNotContain("not in the list", unread, StringComparison.Ordinal);

        /* A relation of the list past the due point explains the age: no note. A database under the due point needs none. */
        Assert.Null(Build(wraparound: [Aged("events", 225_000_000)], databaseAges: [dbAge]).FreezeListNote);
        Assert.Null(Build(wraparound: [Aged("quiet", 150_000_000)], databaseAges: [dbAge with { XidAge = 150_000_000 }]).FreezeListNote);
        Assert.Null(Build(wraparound: [Aged("quiet", 150_000_000)]).FreezeListNote);
    }

    [Fact]
    public void ADatabaseAgePastTheDuePoint_WithTheOldestListedRelationJustUnderIt_NamesThatRelationAndBothSampleTimes()
    {
        /* #12430 review: the list is captured hourly and the database age every 5 minutes, so the oldest relation of the list is the one that holds the
           database age, shown at its age from the older capture. It is never "not in the list". */
        var measured = new DateTime(2026, 12, 21, 11, 0, 0, DateTimeKind.Utc);
        var captured = new DateTime(2026, 12, 21, 10, 0, 0, DateTimeKind.Utc);
        var dbAge = new PgVacuumRecommendations.DatabaseAgeBasis("appdb", 201_000_000, FreezeMax, measured, captured);
        var oldest = Aged("events", 199_000_000);

        var note = Build(wraparound: [Aged("quiet", 150_000_000), oldest, Aged("logs", 120_000_000)], databaseAges: [dbAge]).FreezeListNote;

        Assert.NotNull(note);
        Assert.Contains("public.events", note, StringComparison.Ordinal);
        Assert.Contains("199,000,000", note, StringComparison.Ordinal);
        Assert.Contains("2026-12-21 10:00 UTC", note, StringComparison.Ordinal);
        Assert.Contains("2026-12-21 11:00 UTC", note, StringComparison.Ordinal);
        Assert.Contains("get_pg_wraparound_tables", note, StringComparison.Ordinal);
        Assert.DoesNotContain("not in the list", note, StringComparison.Ordinal);

        /* Within 90 percent of the database age the capture timing explains the gap: no drop or lag sentence. Far below it, datfrozenxid lag is named too. */
        Assert.DoesNotContain("datfrozenxid", note, StringComparison.Ordinal);
        var far = Build(wraparound: [Aged("events", 120_000_000)], databaseAges: [dbAge]).FreezeListNote;
        Assert.NotNull(far);
        Assert.Contains("public.events", far, StringComparison.Ordinal);
        Assert.Contains("datfrozenxid", far, StringComparison.Ordinal);
    }

    [Fact]
    public void ATableAndItsToastTable_GetOneFreezeItem_FromTheLargerAge_WhateverTheRowOrder()
    {
        var heap = Aged("events", 210_000_000);
        var toast = heap with { RelKind = "t", Relation = "pg_toast_1", Schema = "pg_toast", OwnerSchema = "public", OwnerTable = "events", XidAge = 240_000_000 };
        var toastUnder = toast with { XidAge = 150_000_000 };

        /* The stored rows come ordered by the older of the XID and MultiXact ages, so either may be first. */
        foreach (var rows in new[] { new[] { heap, toast }, new[] { toast, heap } })
        {
            var item = Assert.Single(Build(wraparound: rows).Items);
            Assert.Equal(240_000_000, item.Numbers["xid_age"]);
            Assert.Equal("VACUUM (FREEZE, VERBOSE) \"public\".\"events\";", item.Sql);
        }

        foreach (var rows in new[] { new[] { heap, toastUnder }, new[] { toastUnder, heap } })
        {
            Assert.Equal(210_000_000, Assert.Single(Build(wraparound: rows).Items).Numbers["xid_age"]);
        }

        /* A TOAST table alone over the due point is vacuumed through its owner. */
        Assert.Equal("VACUUM (FREEZE, VERBOSE) \"public\".\"events\";", Assert.Single(Build(wraparound: [toast]).Items).Sql);
    }

    [Fact]
    public void SaturatedWorkers_AdviseTwoMoreWorkersAndAHigherCostLimit_WithTheStatementsOfASelfManagedServer()
    {
        var items = Build(server: new PgVacuumRecommendations.ServerBasis(100, 40, 40, 3, -1, 200)).Items;
        var workers = Assert.Single(items, i => i.Kind == "workers");
        Assert.Equal("ALTER SYSTEM SET autovacuum_max_workers = 5;", workers.Sql);
        Assert.Contains("restart", workers.Summary, StringComparison.OrdinalIgnoreCase);
        var cost = Assert.Single(items, i => i.Kind == "cost_limit");
        Assert.Equal("ALTER SYSTEM SET autovacuum_vacuum_cost_limit = 2000; SELECT pg_reload_conf();", cost.Sql);
    }

    [Fact]
    public void ACostLimitAtOrOverOneThousand_GetsNoCostAdvice_AndAnIdleServerGetsNoServerAdvice()
    {
        var high = Build(server: new PgVacuumRecommendations.ServerBasis(100, 40, 40, 3, 1_000, 200)).Items;
        Assert.DoesNotContain(high, i => i.Kind == "cost_limit");
        Assert.Contains(high, i => i.Kind == "workers");

        Assert.Empty(Build(server: new PgVacuumRecommendations.ServerBasis(100, 40, 9, 3, -1, 200)).Items);
        Assert.Empty(Build(server: new PgVacuumRecommendations.ServerBasis(100, 0, 0, 3, -1, 200)).Items);
    }

    [Fact]
    public void ARecommendationOnAManagedEngine_SaysParameterGroup_AndCarriesNoAlterSystem()
    {
        var items = Build(server: new PgVacuumRecommendations.ServerBasis(100, 40, 40, 3, 200, 200), managed: true).Items;
        Assert.All(items, i =>
        {
            Assert.Null(i.Sql);
            Assert.Contains("parameter group", i.Summary, StringComparison.Ordinal);
            Assert.Contains("Google Cloud", i.Summary, StringComparison.Ordinal);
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
        Assert.Contains("not stored", without.Limits, StringComparison.Ordinal);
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
