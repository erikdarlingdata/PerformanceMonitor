/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Diagnostics;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #12842: what the web FinOps tabs say for an Aurora or RDS PostgreSQL answer, run under Node (<c>finops-aws-cost-harness.mjs</c>),
/// skipped when Node is not installed.
/// </summary>
public sealed class FinOpsAwsCostScreenTests
{
    private const string NoEstimate = "This check gives no estimate";
    private const string NoCost = "Monthly cost not set";
    private const string Info = """{"check":"io","status":"info","message":"Billed I/O is small."}""";
    private const string Unavailable = """{"check":"readers","status":"unavailable","message":"Only 79% was collected."}""";
    private const string Ok = """{"check":"serverless","status":"ok","message":null}""";
    private const string Row = """{"category":"AWS cost","severity":"Low","confidence":"Medium","finding":"A finding row","detail":"d","est_savings_usd_month":null}""";

    private static string Run(string tab, string answer)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "finops-aws-cost-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(tab);
        psi.ArgumentList.Add(answer);
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page scripts cannot be run.");
            return "";
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.GetProperty("text").GetString()!;
        }
    }

    private static string Answer(string rows, string checks) => $$"""{"recommendations":[{{rows}}],"monthly_cost_usd":null,"checks":[{{checks}}]}""";

    [Fact]
    public void TheRecommendationsTab_SaysWhatEachCheckSaw()
    {
        var notDone = Run("recommendations", Answer("", $"{Info},{Unavailable},{Ok}"));
        Assert.Contains("I/O: Billed I/O is small.", notDone);
        Assert.Contains("Idle readers: Only 79% was collected.", notDone);
        /* #13186: an ok check says so when another check keeps "No cost findings." off the page. */
        Assert.Contains("Serverless capacity: no saving found.", notDone);
        Assert.DoesNotContain("No cost findings.", notDone);
        Assert.DoesNotContain("No recommendations", notDone);
        Assert.DoesNotContain(NoCost, notDone);

        var allOk = Run("recommendations", Answer("", Ok));
        Assert.Contains("No cost findings.", allOk);
        Assert.DoesNotContain("Serverless capacity", allOk);

        var found = Run("recommendations", Answer(Row, """{"check":"readers","status":"finding","message":null}"""));
        Assert.Contains("A finding row", found);
        Assert.Contains(NoEstimate, found);
        Assert.DoesNotContain(NoCost, found);
        Assert.DoesNotContain("Idle readers", found);

        var sqlServer = Run("recommendations", $$"""{"recommendations":[{{Row}}],"monthly_cost_usd":null}""");
        Assert.Contains(NoCost, sqlServer);
        Assert.DoesNotContain(NoEstimate, sqlServer);
    }

    [Fact]
    public void TheOptimizationTab_DrawsTheAwsSectionAndOnlyIt()
    {
        var text = Run("optimization", $$$"""{"monthly_cost_usd":null,"aws_cost":{"status":"ok","checks":[{{{Info}}}],"recommendations":[{{{Row}}}]}}""");

        Assert.Contains("I/O: Billed I/O is small.", text);
        Assert.Contains("A finding row", text);
        Assert.Contains(NoEstimate, text);
        Assert.DoesNotContain("Idle Databases", text);
        Assert.DoesNotContain(NoCost, text);
        /* The checks have fixed windows, so the Range picker of a SQL Server answer is not on the page. */
        Assert.DoesNotContain("Range", text.Split('\n'));
        Assert.Contains("Range", Run("optimization", """{"monthly_cost_usd":null}""").Split('\n'));
    }
}
