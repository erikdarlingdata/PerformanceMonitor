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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #12796 points 1 to 4: the repro script keeps a backslash before a line break, the capture takes only a plan
/// column for a plan, and an Azure SQL Database script has no USE.
/// </summary>
public sealed class ReproAndCapture12796Tests
{
    /* The plan XML holds a value's line break as character references, which keep it as it was. */
    private static string Plan(string nl) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><ParameterList>" +
        "<ColumnReference Column=\"@p\" ParameterDataType=\"nvarchar(50)\" ParameterCompiledValue=\"N'a\\" +
        nl.Replace("\r", "&#xd;").Replace("\n", "&#xa;") + "b'\"/></ParameterList></ShowPlanXML>";

    [Theory]
    [InlineData("\r\n")]
    [InlineData("\n")]
    [InlineData("\r")]
    public void TheWrappedQueryAndValueArriveAsWritten(string nl)
    {
        var query = string.Join(nl,
            "DELETE dbo.t", "WHERE a = @p", "-- load from \\\\share\\in\\", "AND b = 'x\\", "y' -- two\\\\", "", "-- end C:\\");

        var script = ReproScriptBuilder.BuildReproScript(query, "db", Plan(nl), null);

        /* Every literal of the call: the query, the declaration, then the value. */
        var call = script[script.IndexOf("EXECUTE", StringComparison.Ordinal)..];
        var literals = Regex.Matches(call, "'((?:[^']|'')*)'").Select(m => m.Groups[1].Value.Replace("''", "'")).ToList();

        Assert.Equal(query, AsTheServerReadsIt(literals[0]));
        Assert.Equal("a\\" + nl + "b", AsTheServerReadsIt(literals[^1]));
    }

    private static string AsTheServerReadsIt(string contents) => Regex.Replace(contents, @"\\(\r\n|\n|(?=\r))", "");

    private const string PlanXml = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\">x</ShowPlanXML>";

    private sealed class OneColumnReader(params (string Name, string[] Rows)[] sets) : ActualPlanExecutor.IActualPlanResultReader
    {
        private int _set;
        private int _row = -1;
        public int FieldCount => 1;
        public Task<bool> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(++_row < sets[_set].Rows.Length);
        public Task<bool> NextResultAsync(CancellationToken cancellationToken)
        {
            _row = -1;
            return Task.FromResult(++_set < sets.Length);
        }
        public string GetName(int ordinal) => sets[_set].Name;
        public string? GetStringValue(int ordinal) => sets[_set].Rows[_row];
    }

    [Fact]
    public async Task APlanTheQueryReturnedItselfIsNotTakenForTheCapturedOne()
    {
        var reader = new OneColumnReader(
            (ActualPlanExecutor.PlanColumnName, [PlanXml]),
            ("query_plan", [PlanXml.Replace(">x<", ">other<", StringComparison.Ordinal)]));

        Assert.Equal(PlanXml, await ActualPlanExecutor.CapturePlanXmlAsync(reader, CancellationToken.None));
    }

    [Fact]
    public async Task ASkippedOneRowPlanWithNoCapturedPlanNamesItsColumn()
    {
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ActualPlanExecutor.CapturePlanXmlAsync(new OneColumnReader(("query_plan", [PlanXml])), CancellationToken.None));
        Assert.Contains("\"query_plan\"", error.Message, StringComparison.Ordinal);

        /* More than one row is data, so there is nothing to report. */
        Assert.Null(await ActualPlanExecutor.CapturePlanXmlAsync(
            new OneColumnReader(("query_plan", [PlanXml, PlanXml])), CancellationToken.None));
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void AnAzureSqlDatabaseScriptHasNoUse(bool isAzureSqlDb, bool hasUse)
    {
        var scripts = new List<string>
        {
            DarlingReproScript.Build(DarlingReproScript.KindQueryHash, "SELECT 1", "Orders", null, null, isAzureSqlDb)!,
            DarlingReproScript.Build(DarlingReproScript.KindQueryStore, "SELECT 1", "Orders", null, null, isAzureSqlDb)!,
            DarlingReproScript.Build(DarlingReproScript.KindActiveSnapshot, "SELECT 1", "Orders", null, null, isAzureSqlDb)!,
        };
        object[] rows =
        [
            new ViewerQuerySnapshotRow { QueryText = "SELECT 1", DatabaseName = "Orders" },
            new ViewerQueryStatsRow { QueryText = "SELECT 1", DatabaseName = "Orders" },
            new ViewerQueryStoreRow { QueryText = "SELECT 1", DatabaseName = "Orders" },
            new ViewerQueryStoreRegressionRow { QueryTextSample = "SELECT 1", DatabaseName = "Orders" },
        ];
        scripts.AddRange(rows.Select(r => ViewerServerTab.BuildReproScriptForRow(r, null, "test", isAzureSqlDb)!));

        Assert.All(scripts, s => Assert.Equal(hasUse, s.Contains("USE [Orders]", StringComparison.Ordinal)));
    }

    [Fact]
    public void AReceiveNeedsConsentBeforeAnActualPlanRun()
    {
        var plan = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\">"
            + "<StmtReceive StatementType=\"RECEIVE MSG\"/></ShowPlanXML>";

        Assert.True(QueryModificationDetector.Detect(plan, "RECEIVE TOP (1) * FROM dbo.q").ModifiesData);
    }
}
