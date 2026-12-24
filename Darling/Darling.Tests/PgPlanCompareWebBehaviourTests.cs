/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The pure functions behind the web plan compare pane (#12275 part 3), from the shipped <c>pg-plan-compare.js</c> and
/// <c>pg-query-link.js</c> run under Node (<c>web-pg-plan-compare-harness.mjs</c>): the mark and note on each node of each side, the
/// sentence for each non-compare status, and the address that opens a compare. Node is skipped when it is not installed.
/// </summary>
public sealed class PgPlanCompareWebBehaviourTests
{
    private const string BigId = "-8126435036642491494";

    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-plan-compare-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the plan compare harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the plan compare harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string Str(JsonElement e, string name) => e.GetProperty(name).GetString()!;

    private static JsonElement Row(JsonElement side, string label) =>
        side.EnumerateArray().Single(r => Str(r, "label") == label);

    [Fact]
    public void EachSideDrawsItsOwnNodes_WithTheMarkAndTheDifferenceOfEachNode()
    {
        var r = Run("marks");
        var a = r.GetProperty("a");
        var b = r.GetProperty("b");

        // A node only in B is absent from side A, and a node only in A is absent from side B.
        Assert.Equal(new[] { "Hash Join (Inner)", "Seq Scan on orders", "Seq Scan on customers" }, a.EnumerateArray().Select(x => Str(x, "label")));
        Assert.Equal(new[] { "Hash Join (Inner)", "Index Scan using ix on orders", "Seq Scan on customers", "Sort" }, b.EnumerateArray().Select(x => Str(x, "label")));
        Assert.Equal("removed", Str(Row(a, "Seq Scan on orders"), "mark"));
        Assert.Equal("added", Str(Row(b, "Index Scan using ix on orders"), "mark"));
        Assert.Equal("same", Str(Row(b, "Seq Scan on customers"), "mark"));

        // The changed node says what moved, on both sides, from the figures both plans carry.
        var changed = Row(b, "Hash Join (Inner)");
        Assert.Equal("changed", Str(changed, "mark"));
        Assert.Equal(Str(r, "expectedNote"), Str(changed, "note"));
        Assert.Equal(Str(r, "expectedNote"), Str(Row(a, "Hash Join (Inner)"), "note"));
        Assert.Equal("", Str(Row(b, "Seq Scan on customers"), "note"));

        // Each side shows its own figures: the hash join's actual rows are 100 in A and 5000 in B.
        Assert.Equal(100, Row(a, "Hash Join (Inner)").GetProperty("actualRows").GetDouble());
        Assert.Equal(5000, changed.GetProperty("actualRows").GetDouble());
        Assert.Equal("Seq Scan on orders", Str(a.EnumerateArray().Single(x => x.GetProperty("hottest").GetBoolean()), "label"));
        Assert.Equal("Hash Join (Inner)", Str(b.EnumerateArray().Single(x => x.GetProperty("hottest").GetBoolean()), "label"));
        Assert.Equal("1 same, 1 changed, 2 added, 1 removed", Str(r, "counts"));
        Assert.Equal(0, r.GetProperty("empty").GetInt32());
    }

    [Fact]
    public void AFigureEitherPlanLacks_IsNullNeverZero()
    {
        var r = Run("marks");
        var added = Row(r.GetProperty("b"), "Sort");
        // The sort carries only an estimate: no actual rows, no time and no share, null so the drawer shows a dash.
        Assert.Equal(7, added.GetProperty("planRows").GetDouble());
        Assert.Equal(JsonValueKind.Null, added.GetProperty("actualRows").ValueKind);
        Assert.Equal(JsonValueKind.Null, added.GetProperty("exclusiveMs").ValueKind);
        Assert.Equal(JsonValueKind.Null, added.GetProperty("share").ValueKind);

        // A node on one side only has no time on the other, and no note saying it differs from a plan that lacks it.
        var removed = Row(r.GetProperty("a"), "Seq Scan on orders");
        Assert.Equal(20, removed.GetProperty("exclusiveMs").GetDouble());
        Assert.Equal("", Str(removed, "note"));
    }

    [Fact]
    public void ANonCompareAnswer_GetsItsOwnSentence_AndAnAmbiguousPrefixListsItsCandidates()
    {
        var r = Run("sentences");
        Assert.Equal("same_shape", Str(r.GetProperty("same"), "kind"));
        Assert.Contains("same shape", Str(r.GetProperty("same"), "text"));

        var expired = r.GetProperty("expired");
        Assert.Equal("plan_expired", Str(expired, "kind"));
        Assert.Contains("plan B", Str(expired, "text"));

        var ambiguous = r.GetProperty("ambiguous");
        Assert.Equal("ambiguous_prefix", Str(ambiguous, "kind"));
        var side = ambiguous.GetProperty("candidates").EnumerateArray().Single();
        Assert.Equal("A", Str(side, "side"));
        Assert.Equal("a1", Str(side, "prefix"));
        Assert.Equal(new[] { "a1aa", "a1bb" }, side.GetProperty("candidates").EnumerateArray().Select(c => Str(c, "plan_hash")));

        // A status the pane has no words for shows the service's own message, and an ok answer needs no sentence.
        Assert.Equal("auto_explain.log_format must be json.", Str(r.GetProperty("precondition"), "text"));
        Assert.Equal("", Str(r.GetProperty("ok"), "text"));
    }

    [Fact]
    public void TheQueryPageAddress_CarriesTwoPlans_AsTextAndOpensTheCompareRead()
    {
        var r = Run("url");
        var href = Str(r, "href");
        Assert.Contains("queryid=" + BigId + "&", href);
        Assert.Contains("plan=a1b2c3d4e5f6&vs=0f9e8d7c6b5a", href);
        // Both plans or neither: one hash alone opens no compare.
        Assert.DoesNotContain("plan=", Str(r, "hrefNoPair"));

        var route = r.GetProperty("route");
        Assert.Equal("a1b2c3d4e5f6", Str(route, "plan"));
        Assert.Equal("0f9e8d7c6b5a", Str(route, "vs"));
        var read = r.GetProperty("params");
        Assert.Equal(BigId, Str(read, "query_id"));
        Assert.Equal("a1b2c3d4e5f6", Str(read, "plan_hash_a"));
        Assert.Equal("0f9e8d7c6b5a", Str(read, "plan_hash_b"));
        Assert.Equal(JsonValueKind.Null, r.GetProperty("paramsOneSide").ValueKind);

        // The plan regression advice names the compare; the link is built from that call, and advice without one gives none.
        var call = r.GetProperty("call");
        Assert.Equal(BigId, Str(call, "queryid"));
        Assert.Equal("0a1b2c3d4e5f", Str(call, "plan"));
        Assert.Equal("fedcba987654", Str(call, "vs"));
        Assert.Equal(JsonValueKind.Null, r.GetProperty("noCall").ValueKind);
    }
}
