/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12277 part C: the Viewer's "Index candidates" panel rules, without a window or a store.</summary>
public sealed class ViewerPgIndexCandidateBatchTests
{
    private static PgIndexCandidates.Candidate Candidate(string name, string database = "app", int statements = 2) =>
        new(database, "public", name, ["id"], $"CREATE INDEX CONCURRENTLY ON public.{name} (id)", [PgIndexCandidates.SourceQualstats],
            Enumerable.Range(1, statements).Select(i => new PgIndexCandidates.QueryServed(9_000_000_000_000_000_000L + i, 10 - i)).ToList(),
            100, 50d, 0.1, null, null, null, new PgIndexCandidates.Overlap(PgIndexCandidates.OverlapNone, null), null);

    [Fact]
    public void AForeignKeySource_IsShownInWords_AndTheCandidateKeepsItsCode()
    {
        var candidate = Candidate("t1") with { Sources = [PgIndexCandidates.SourceForeignKey] };
        var row = Assert.Single(new PgIndexCandidateSelection([candidate], loginReason: null).Rows);

        Assert.Equal("foreign key", row.Sources);
        Assert.Equal(["fk"], candidate.Sources);
    }

    [Fact]
    public void TheEleventhTick_IsDisabledWithItsReason_AndComesBackWhenOneIsCleared()
    {
        var selection = new PgIndexCandidateSelection(Enumerable.Range(1, 12).Select(i => Candidate("t" + i)), loginReason: null);

        foreach (var row in selection.Rows.Take(10))
        {
            row.IsChecked = true;
        }

        var eleventh = selection.Rows[10];
        Assert.False(eleventh.CanCheck);
        Assert.Equal("At most 10 at once", eleventh.CheckTooltip);
        Assert.True(selection.Rows[0].CanCheck);

        selection.Rows[0].IsChecked = false;

        Assert.True(eleventh.CanCheck);
        Assert.Equal(9, selection.Checked.Count);
    }

    [Fact]
    public void WithoutALogin_TheButtonIsDisabledWithTheServicesOwnSentence_AndWithOneNothingTickedSaysSo()
    {
        var noLogin = new PgIndexCandidateSelection([Candidate("t1")], HypotheticalIndexLoginText.NoLogin("pg-1"));
        noLogin.Rows[0].IsChecked = true;

        Assert.False(noLogin.CanRun);
        Assert.Equal(HypotheticalIndexLoginText.NoLogin("pg-1"), noLogin.DisabledReason);
        Assert.Contains("needs its own PostgreSQL login on 'pg-1'", noLogin.DisabledReason, StringComparison.Ordinal);

        var withLogin = new PgIndexCandidateSelection([Candidate("t1")], loginReason: null);
        Assert.Equal(PgIndexCandidateSelection.NothingCheckedText, withLogin.DisabledReason);
        withLogin.Rows[0].IsChecked = true;
        Assert.True(withLogin.CanRun);
    }

    [Fact]
    public void TheRequest_IsOneDatabase_FiveQueryIdsAsStrings_AndAForeignKeyCandidateCannotBeTicked()
    {
        var foreignKey = Candidate("fk_only", statements: 0);
        var selection = new PgIndexCandidateSelection([Candidate("t1", statements: 7), Candidate("t2", database: "other"), foreignKey], loginReason: null);

        selection.Rows[0].IsChecked = true;

        Assert.False(selection.Rows[1].CanCheck);
        Assert.Equal(PgIndexCandidateSelection.OneDatabaseText, selection.Rows[1].CheckTooltip);
        Assert.False(selection.Rows[2].CanCheck);
        Assert.Equal(PgIndexCandidateSelection.NoStatementText, selection.Rows[2].CheckTooltip);

        using var args = JsonDocument.Parse(selection.BuildArgs());
        Assert.Equal("app", args.RootElement.GetProperty("databaseName").GetString());
        var sent = args.RootElement.GetProperty("candidates").EnumerateArray().Single();
        Assert.Equal("CREATE INDEX CONCURRENTLY ON public.t1 (id)", sent.GetProperty("createStatement").GetString());
        var ids = sent.GetProperty("queryIds").EnumerateArray().Select(e => e.GetString()).ToList();
        Assert.Equal(5, ids.Count);
        Assert.Equal("9000000000000000001", ids[0]);
    }

    [Fact]
    public void ABudgetCandidate_IsSaidToBeNotChecked_NotShownAsAFailedOrZeroCostCheck()
    {
        var json = """
            {"candidates":[{"create_statement":"CREATE INDEX ON public.t1 (id)","status":"budget","reason":"internal text","cost_before":null,"cost_after":null,"saving_pct":null,"statements":[]}]}
            """;

        var row = Assert.Single(PgIndexCandidateResults.Parse(json));

        Assert.Equal("not checked: the time budget ran out, check it again on its own", row.Status);
        Assert.Equal(string.Empty, row.CostBefore);
        Assert.Equal(string.Empty, row.CostAfter);
        Assert.Equal(string.Empty, row.SavingText);
    }

    [Fact]
    public void Results_SortBySavingDescending_WithNullsLast_AndBlankCostsWhereAnEndIsMissing()
    {
        var json = """
            {"candidates":[
              {"create_statement":"none","status":"unplannable","reason":"no plan","cost_before":null,"cost_after":null,"saving_pct":null,"statements":[]},
              {"create_statement":"small","status":"checked","cost_before":100.0,"cost_after":90.0,"saving_pct":10.0,"statements":[
                 {"queryid":"7","status":"planned","cost_before":100.0,"cost_after":90.0,"uses_index":true,"reason":null}]},
              {"create_statement":"half_a_pair","status":"checked","cost_before":50.0,"cost_after":null,"saving_pct":null,"statements":[]},
              {"create_statement":"big","status":"checked","cost_before":100.0,"cost_after":20.0,"saving_pct":80.0,"statements":[]},
              {"create_statement":"flat","status":"not_used","cost_before":100.0,"cost_after":100.0,"saving_pct":0.0,"statements":[]}
            ]}
            """;

        var rows = PgIndexCandidateResults.Parse(json);

        Assert.Equal(["big", "small", "flat", "none", "half_a_pair"], rows.Select(r => r.CreateStatement).ToList());

        var flat = rows.Single(r => r.CreateStatement == "flat");
        Assert.NotEqual(string.Empty, flat.SavingText);
        Assert.NotEqual(string.Empty, flat.CostAfter);

        var half = rows.Single(r => r.CreateStatement == "half_a_pair");
        Assert.Equal(string.Empty, half.CostBefore);
        Assert.Equal(string.Empty, half.CostAfter);
        Assert.Equal(string.Empty, half.SavingText);

        var line = Assert.Single(rows.Single(r => r.CreateStatement == "small").Statements);
        Assert.Equal("7", line.QueryId);
        Assert.Equal("yes", line.UsesIndex);
    }

    [Fact]
    public void CandidateGrid_StatementsAndRowsFiltered_HaveNumbersThatSortNine_BeforeTenThousand()
    {
        /* #12345 The shown text sorts as text ("9" after "10,000"). The numbers beside it are what the grid's header click sorts on. */
        var big = Candidate("big", statements: 10_000) with { RowsFiltered = 10_000 };
        var small = Candidate("small", statements: 9) with { RowsFiltered = 9 };
        var none = Candidate("fk_only", statements: 0) with { RowsFiltered = null };
        var selection = new PgIndexCandidateSelection([big, small, none], loginReason: null);

        Assert.True(string.CompareOrdinal(selection.Rows[0].StatementCount, selection.Rows[1].StatementCount) < 0);

        Assert.Equal(["small", "big"], selection.Rows.Where(r => r.StatementCountValue is not null).OrderBy(r => r.StatementCountValue).Select(r => r.Candidate.Table).ToList());
        Assert.Equal(["small", "big"], selection.Rows.Where(r => r.RowsFilteredValue is not null).OrderBy(r => r.RowsFilteredValue).Select(r => r.Candidate.Table).ToList());
        Assert.Null(selection.Rows.Single(r => r.Candidate.Table == "fk_only").StatementCountValue);
        Assert.Null(selection.Rows.Single(r => r.Candidate.Table == "fk_only").RowsFilteredValue);
    }

    [Fact]
    public void ResultsGrid_CostBeforeAndAfter_HaveNumbersThatSortNine_BeforeTenThousand()
    {
        var json = """
            {"candidates":[
              {"create_statement":"big","status":"checked","cost_before":10000.0,"cost_after":10000.0,"saving_pct":1.0,"statements":[
                 {"queryid":"1","status":"planned","cost_before":10000.0,"cost_after":10000.0,"uses_index":true,"reason":null}]},
              {"create_statement":"small","status":"checked","cost_before":9.0,"cost_after":9.0,"saving_pct":2.0,"statements":[
                 {"queryid":"2","status":"planned","cost_before":9.0,"cost_after":9.0,"uses_index":true,"reason":null}]},
              {"create_statement":"none","status":"unplannable","reason":"no plan","cost_before":null,"cost_after":null,"saving_pct":null,"statements":[]}
            ]}
            """;

        var rows = PgIndexCandidateResults.Parse(json);

        Assert.Equal(["small", "big"], rows.Where(r => r.CostBeforeValue is not null).OrderBy(r => r.CostBeforeValue).Select(r => r.CreateStatement).ToList());
        Assert.Equal(["small", "big"], rows.Where(r => r.CostAfterValue is not null).OrderBy(r => r.CostAfterValue).Select(r => r.CreateStatement).ToList());
        Assert.Null(rows.Single(r => r.CreateStatement == "none").CostBeforeValue);

        var lines = rows.SelectMany(r => r.Statements).ToList();
        Assert.Equal(["2", "1"], lines.OrderBy(l => l.CostBeforeValue).Select(l => l.QueryId).ToList());
        Assert.Equal(["2", "1"], lines.OrderBy(l => l.CostAfterValue).Select(l => l.QueryId).ToList());
    }
}
