/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #6292: the Block chain action on a Blocking row shows the lead blocker at the root and the sessions it blocks under it. The shipped
/// <c>block-chain.js</c> runs under Node (<c>block-chain-harness.mjs</c>) against a recording fetch: one keyed
/// <c>get_block_chain</c> read on the first click, every session of the tree drawn under the session that blocks it, every
/// collected value drawn as text, an empty answer shown as its own sentence, and a failed read shown as an error. Node is skipped
/// when it is not installed.
/// </summary>
public sealed class BlockChainWebTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "block-chain-harness.mjs"));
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
                Assert.Fail("the block chain harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the block chain harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement array) => array.EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void AClick_ReadsTheChainOnce_AndDrawsEverySessionUnderItsBlocker()
    {
        var r = Run("tree");
        Assert.Equal("Block chain", r.GetProperty("before").GetProperty("label").GetString());
        Assert.Empty(r.GetProperty("before").GetProperty("shape").EnumerateArray());

        var request = Assert.Single(r.GetProperty("reads").EnumerateArray());
        Assert.Equal("srv", request.GetProperty("server").GetString());
        Assert.Equal("2026-01-01T12:00:00.0000000", request.GetProperty("event_time").GetString());
        Assert.Equal("58", request.GetProperty("blocked_spid").GetString());
        Assert.Equal("0", request.GetProperty("blocked_ecid").GetString());
        Assert.Equal("SalesDb", request.GetProperty("database").GetString());

        var shape = r.GetProperty("shape").EnumerateArray().ToArray();
        Assert.Equal(3, shape.Length);
        Assert.Equal("SPID 52 - lead blocker", shape[0].GetProperty("title").GetString());
        Assert.Equal(new[] { "SPID 55" }, Strings(shape[0].GetProperty("children")));
        Assert.Equal("SPID 55", shape[1].GetProperty("title").GetString());
        Assert.Equal(new[] { "SPID 58" }, Strings(shape[1].GetProperty("children")));
        Assert.Equal("SPID 58", shape[2].GetProperty("title").GetString());
        Assert.Empty(shape[2].GetProperty("children").EnumerateArray());
        Assert.Equal("Hide block chain", r.GetProperty("label").GetString());

        /* Hiding takes the tree off the page; showing it again does not read again. */
        Assert.Empty(r.GetProperty("hiddenShape").EnumerateArray());
        Assert.Equal(3, r.GetProperty("shownAgainShape").GetArrayLength());
        Assert.Equal(1, r.GetProperty("readsAfterToggle").GetInt32());
    }

    [Fact]
    public void CollectedText_ReachesThePageAsText_NeverAsMarkup()
    {
        var r = Run("tree");
        Assert.Equal(0, r.GetProperty("injectedElements").GetInt32());
        Assert.True(r.GetProperty("hostileLoginAsText").GetBoolean());
        Assert.Contains("<script>x</script>", r.GetProperty("text").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AnEmptyAnswer_SaysWhyInOneSentence_AndDrawsNoTree()
    {
        var r = Run("empty");
        Assert.Equal(0, r.GetProperty("nodes").GetInt32());
        Assert.Contains("No blocking chain could be rebuilt for session 58 near this report.", r.GetProperty("text").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AFailedRead_ShowsAnError_AndDrawsNoTree()
    {
        var r = Run("failed");
        Assert.Equal(0, r.GetProperty("nodes").GetInt32());
        Assert.Contains("read failed", r.GetProperty("text").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AGridRefresh_KeepsAnOpenChainOpen_WithoutReadingItAgain()
    {
        var r = Run("refresh");

        /* The redrawn cell of the same row comes back open, already drawn. */
        Assert.Equal("Hide block chain", r.GetProperty("afterRedraw").GetProperty("label").GetString());
        Assert.Equal(3, r.GetProperty("afterRedraw").GetProperty("shape").GetArrayLength());
        Assert.Equal(3, r.GetProperty("afterToggle").GetInt32());

        /* A redraw mid-read joins the read in flight. */
        Assert.Equal(3, r.GetProperty("joinedShape").GetInt32());
        Assert.Equal(1, r.GetProperty("readsForInFlight").GetInt32());

        /* Another row is its own, closed cell. Two rows were read, once each, in the whole scenario. */
        Assert.Equal("Block chain", r.GetProperty("otherLabel").GetString());
        Assert.Equal(0, r.GetProperty("otherShape").GetInt32());
        Assert.Equal(2, r.GetProperty("reads").GetInt32());
    }

    [Fact]
    public void ARowWithNoEventTime_HasNoButton()
    {
        var r = Run("nokey");
        Assert.Equal(0, r.GetProperty("buttons").GetInt32());
        Assert.Equal("—", r.GetProperty("cellText").GetString());
    }

    /// <summary>#12309: two Blocking Chains rows of one capture each keep their own panel and button state.</summary>
    [Fact]
    public void TwoPostgresRowsOfOneCapture_OpenAndCloseOnTheirOwn()
    {
        var r = Run("pgtwo");
        int[] Shapes(string k) => r.GetProperty(k).EnumerateArray().Skip(2).Select(n => n.GetInt32()).ToArray();
        string?[] Labels(string k) => r.GetProperty(k).EnumerateArray().Take(2).Select(n => n.GetString()).ToArray();

        Assert.Equal(new[] { "Hide blocking tree", "Blocking tree" }, Labels("afterOpenA"));
        Assert.True(Shapes("afterOpenA")[0] > 0);
        Assert.Equal(0, Shapes("afterOpenA")[1]);
        Assert.Equal(new[] { "Hide blocking tree", "Hide blocking tree" }, Labels("afterOpenB"));
        Assert.All(Shapes("afterOpenB"), n => Assert.True(n > 0));
        Assert.Equal(new[] { "Hide blocking tree", "Blocking tree" }, Labels("afterCloseB"));
        Assert.True(Shapes("afterCloseB")[0] > 0);
        Assert.Equal(0, Shapes("afterCloseB")[1]);
    }

    /// <summary>#12328: two Lock Cycles rows of one capture have no root pid. Opening one leaves the other closed.</summary>
    [Fact]
    public void TwoLockCycleRowsOfOneCapture_OpenOnTheirOwn()
    {
        var r = Run("pgcycles");
        var a = r.GetProperty("afterOpenA").EnumerateArray().ToArray();
        Assert.Equal("Hide blocking tree", a[0].GetString());
        Assert.Equal("Blocking tree", a[1].GetString());
        Assert.True(a[2].GetInt32() > 0);
        Assert.Equal(0, a[3].GetInt32());
        var b = r.GetProperty("afterOpenB").EnumerateArray().ToArray();
        Assert.Equal("Hide blocking tree", b[0].GetString());
        Assert.Equal("Hide blocking tree", b[1].GetString());
        Assert.True(b[2].GetInt32() > 0);
        Assert.True(b[3].GetInt32() > 0);
    }

    /// <summary>#12276: the PostgreSQL blocking tree. One keyed <c>get_pg_blocking_tree</c> read on the click, one list per root, a lock cycle drawn as
    /// a node that lists its members with the session queued behind it under it, and the collected statement drawn as text.</summary>
    [Fact]
    public void ThePostgresTree_ReadsOnceByCaptureTime_AndDrawsEachRootAndTheCycleWithItsQueue()
    {
        var r = Run("pgtree");
        Assert.Equal("Blocking tree", r.GetProperty("before").GetString());
        var request = Assert.Single(r.GetProperty("reads").EnumerateArray());
        Assert.Equal("srv", request.GetProperty("server").GetString());
        Assert.Equal("2026-01-01T12:00:00.0000000Z", request.GetProperty("captured_at").GetString());

        var shape = r.GetProperty("shape").EnumerateArray().Select(n => n.GetProperty("title").GetString()).ToArray();
        Assert.Equal(new[]
        {
            "PID 100 - lead blocker", "PID 101", "PID 102",
            "Lock cycle - PIDs 300, 301", "PID 300", "PID 301", "PID 310",
            "Prepared transaction - lead blocker",
        }, shape);
        Assert.Equal("Hide blocking tree", r.GetProperty("label").GetString());
        Assert.Equal(0, r.GetProperty("injectedElements").GetInt32());
        Assert.Equal(7, r.GetProperty("lockText").GetInt32());
        Assert.Equal("—", r.GetProperty("noCaptureCellText").GetString());
    }

    [Fact]
    public void ThePostgresTree_ForACaptureTheCollectorMissed_SaysWhy_AndDrawsNoTree()
    {
        var r = Run("pgunavailable");
        Assert.Equal(0, r.GetProperty("nodes").GetInt32());
        Assert.Contains("no run within five minutes", r.GetProperty("text").GetString(), StringComparison.Ordinal);
    }
}
