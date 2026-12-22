/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12723: the text of a plan variant carries a PLAN PER VALUE entry in its OPTION list, and a script that holds
/// the entry fails with "Incorrect syntax near 'PLAN'". The repro script and the actual-plan capture leave it
/// out and keep the other hints of the list.
/// </summary>
public sealed class PlanPerValueHintReproScriptTests
{
    private const string Body =
        "SELECT\r\n" +
        "        rows_found = COUNT_BIG(*)\r\n" +
        "    FROM dbo.skewed AS s\r\n" +
        "    WHERE s.owner_id = @owner_id\r\n" +
        "    OPTION( PLAN PER VALUE(ObjectID = 101, QueryVariantID = 3, predicate_range([db].[dbo].[skewed].[owner_id] = @owner_id, 100.0, 1000000.0)), MAXDOP 1)";

    private const string PlanWithParameter = """
        <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan">
          <BatchSequence><Batch><Statements><StmtSimple><QueryPlan>
            <ParameterList>
              <ColumnReference Column="@owner_id" ParameterDataType="int" ParameterCompiledValue="(1)" />
            </ParameterList>
          </QueryPlan></StmtSimple></Statements></Batch></BatchSequence>
        </ShowPlanXML>
        """;

    private const string PlanWithoutParameters = """
        <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan">
          <BatchSequence><Batch><Statements><StmtSimple><QueryPlan />
          </StmtSimple></Statements></Batch></BatchSequence>
        </ShowPlanXML>
        """;

    [Fact]
    public void TheReproScript_LeavesTheHintOut_OnEveryPath()
    {
        /* Parameters found: the text goes into sp_executesql. */
        var withParameters = ReproScriptBuilder.BuildReproScript("(@owner_id int)" + Body, "db", PlanWithParameter, null);
        Assert.DoesNotContain("PLAN PER VALUE", withParameters);
        Assert.Contains("OPTION( MAXDOP 1)'", withParameters);
        Assert.Contains("@owner_id = 1;", withParameters);

        /* A plan with no parameters: the text is written as it is. */
        var withoutParameters = ReproScriptBuilder.BuildReproScript(Body, "db", PlanWithoutParameters, null);
        Assert.DoesNotContain("PLAN PER VALUE", withoutParameters);
        Assert.Contains("OPTION( MAXDOP 1)", withoutParameters);

        /* No plan at all. */
        var withoutPlan = ReproScriptBuilder.BuildReproScript(Body, "db", null, null);
        Assert.DoesNotContain("PLAN PER VALUE", withoutPlan);
        Assert.Contains("OPTION( MAXDOP 1)", withoutPlan);
    }

    [Fact]
    public async Task TheActualPlanBatch_LeavesTheHintOut()
    {
        var scripts = new List<string>();
        var plan = await ActualPlanExecutor.ExecuteForActualPlanAsync(
            "Server=unused", "db", Body, planXml: null, isolationLevel: null, isAzureSqlDb: false,
            timeoutSeconds: 0, ActualPlanExecutor.DefaultProductName,
            (cs, db, script, azure, timeout, ct) =>
            {
                scripts.Add(script);
                return Task.FromResult<string?>("<ShowPlanXML/>");
            },
            CancellationToken.None);

        Assert.Equal("<ShowPlanXML/>", plan);
        var sent = Assert.Single(scripts);
        Assert.DoesNotContain("PLAN PER VALUE", sent);
        Assert.Contains("OPTION( MAXDOP 1)", sent);
    }
}
