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
/// #12276 part 4: the PostgreSQL Timeline tab's helpers, run as shipped in <c>pg-timeline-model.js</c> under Node (skipped when Node is not
/// installed). One run prints everything, so the facts share one process: the strips and marker rows laid out from read answers, the
/// sentence each status word gets in place of a chart, and the window parameters a brush gives <c>get_pg_top_queries</c>.
/// </summary>
public sealed class PgTimelinePageTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "pg-timeline-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped web script cannot be run.");
            throw; // not reached: Assert.Skip throws
        }

        using (proc)
        {
            /* Both pipes are read at once: node waits when one is full, and a Windows pipe holds 4 KB (#13223). */
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            Assert.True(proc.WaitForExit(30000), "the timeline harness did not finish in 30 s");
            Assert.True(proc.ExitCode == 0, "the timeline harness failed: " + error.GetAwaiter().GetResult());
            return JsonDocument.Parse(output.Split('\n')[0]).RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement list) => list.EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void TheStripsAndRows_AreLaidOutFromTheReadAnswers_AndEachKeepsItsOwnSentence()
    {
        var r = Run();

        Assert.Equal(new[] { "waits", "cpu", "tps", "temp", "checkpoints" }, Strings(r.GetProperty("stripKeys")));
        Assert.Equal(new[] { "blocking", "deadlocks", "config", "schema", "restarts", "logs", "autovacuum", "events", "alerts" }, Strings(r.GetProperty("rowKeys")));

        /* The wait load is one line per class, the busiest first, from the one read's classes array. */
        Assert.Equal(new[] { "IO", "Lock" }, Strings(r.GetProperty("wait").GetProperty("labels")));
        Assert.Equal(2, r.GetProperty("wait").GetProperty("points").GetInt32());

        /* A read that answered not_collected draws no line: its own sentence stands where the chart would be. */
        var cpu = r.GetProperty("cpu");
        Assert.Equal(0, cpu.GetProperty("points").GetInt32());
        Assert.Equal("This server is not Aurora or RDS, so it has no Performance Insights CPU.", cpu.GetProperty("note").GetString());

        /* Two strips share the one server-trend read, and a null checkpoint count is no point rather than a zero. */
        Assert.Equal(new[] { 100.0, 120.0 }, r.GetProperty("tps").EnumerateArray().Select(e => e.GetDouble()).ToArray());
        Assert.Equal(new[] { 0.0, 2048.0 }, r.GetProperty("temp").EnumerateArray().Select(e => e.GetDouble()).ToArray());
        Assert.Equal(2, r.GetProperty("checkpoints").GetProperty("timed").GetInt32());
        Assert.Equal(1, r.GetProperty("checkpoints").GetProperty("requested").GetInt32());

        /* Restarts come from both trends' flags, each named for what it says. */
        Assert.Equal(new[] { "Postmaster restart", "Stats reset or crash restart" }, Strings(r.GetProperty("restarts")));
        Assert.Equal(new[] { "Root PID 77, 3 blocked", "Prepared transaction, 1 blocked" }, Strings(r.GetProperty("blocking")));
        /* #12904: the runs come from the log events, oldest first, and a cut page says so. */
        Assert.Equal(new[] { "app.public.orders", "Autovacuum run", "app.public.items (analyze)" }, Strings(r.GetProperty("autovacuum")));
        Assert.Equal("newest 100 shown", r.GetProperty("autovacuumCapNote").GetString());
        Assert.Contains("logged", r.GetProperty("autovacuumNone").GetString(), System.StringComparison.Ordinal);
        /* #12809: oldest first, and a size jump and a cut list are drawn too. */
        Assert.Equal(new[] { "Size jump index public.orders_pkey on public.orders", "Altered table public.orders", "Not all listed" }, Strings(r.GetProperty("schema")));
        Assert.Equal(1, r.GetProperty("logs").GetProperty("n").GetInt32());

        /* An answered true negative says none; a failed read and an unavailable collector each say their own thing, never an empty row. */
        Assert.Equal("None in this window.", r.GetProperty("deadlocks").GetProperty("note").GetString());
        Assert.Equal("configuration changes could not be read: boom", r.GetProperty("config").GetProperty("note").GetString());
        Assert.Equal("The collector for instance events did not run in this window.", r.GetProperty("events").GetProperty("note").GetString());
        /* #13135: an answer with the signals beside an empty event list says why the list is empty. */
        Assert.Equal("The collector did not run in this range.", r.GetProperty("eventsUnwatched").GetString());
        Assert.Equal("None reported in this window.", r.GetProperty("eventsQuiet").GetString());
        Assert.All(Strings(r.GetProperty("eventsFailed")), note => Assert.Contains("failed", note, System.StringComparison.Ordinal));
        Assert.DoesNotContain("failed", r.GetProperty("eventsFailedPart").GetString(), System.StringComparison.Ordinal);
    }

    /// <summary>#13957: only a sampler's answer is called sampled. Measured, failed and unread are not.</summary>
    [Fact]
    public void TheWaitStrip_IsCalledSampled_OnlyWhenASamplerAnswered()
    {
        Assert.Equal(new[] { "Sampled wait load by class", "Wait load by class", "Wait load by class", "Wait load by class" },
            Strings(Run().GetProperty("waitTitles")));
    }

    /// <summary>#13553: the wait load starts where the sampler changed inside the window, and the strip names that time.</summary>
    [Fact]
    public void TheWaitStrip_NamesWhereTheSamplerChanged_AndSaysNothingWithoutAChange()
    {
        var switched = Run().GetProperty("switched");

        Assert.Contains(switched.GetProperty("time").GetString()!, switched.GetProperty("note").GetString(), System.StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, switched.GetProperty("none").ValueKind);
    }

    /// <summary>#13296: a class with no wait in a watched bucket reads 0 there, and only a server that made restart points gets a line for them.</summary>
    [Fact]
    public void AQuietBucketReadsZero_AndAStandbyGetsItsRestartPoints()
    {
        var r = Run();
        double[] Values(string list, string label) => r.GetProperty(list).EnumerateArray().Single(s => s.GetProperty("label").GetString() == label)
            .GetProperty("values").EnumerateArray().Select(v => v.GetDouble()).ToArray();

        Assert.Equal(new[] { 1.0, 3.0, 0.0 }, Values("sparseWaits", "Lock"));
        Assert.Equal(new[] { 4.0, 6.0, 4.0 }, Values("sparseWaits", "IO"));
        Assert.Equal(new[] { 0.0, 2.0 }, Values("standby", "Restart points"));
        Assert.Equal(2, r.GetProperty("primary").GetArrayLength());
    }

    /// <summary>#13525: a cut list of blocking, deadlocks or configuration changes says how many rows it holds, and a whole one says nothing.</summary>
    [Fact]
    public void ACutListOfBlockingDeadlocksOrChanges_NamesTheLimitThePageAskedFor()
    {
        var capped = Run().GetProperty("cappedLists");
        var cut = capped.GetProperty("cut").EnumerateArray().ToArray();
        var limits = capped.GetProperty("limits").EnumerateArray().ToArray();

        Assert.Equal(3, cut.Length);
        for (var i = 0; i < cut.Length; i++)
        {
            Assert.Equal(JsonValueKind.Number, limits[i].ValueKind);
            Assert.Contains(limits[i].GetRawText(), cut[i].GetString() ?? "", System.StringComparison.Ordinal);
        }

        Assert.All(capped.GetProperty("whole").EnumerateArray(), note => Assert.Equal(JsonValueKind.Null, note.ValueKind));
    }

    /// <summary>#13525: the page asks for one chain per root and marks each root of the reply at its worst sample.</summary>
    [Fact]
    public void ABlockingRootIsMarkedOnce_AtItsWorstSample()
    {
        Assert.True(Run().GetProperty("asksOnePerRoot").GetBoolean());
        Assert.Equal(
            new[] { "4: Root PID 77, 3 blocked", "6: Prepared transaction, 2 blocked", "7: Root PID 88, 1 blocked", "9: Root PID 77, 5 blocked" },
            Strings(Run().GetProperty("sampledRoots")));
    }

    [Fact]
    public void TheAlertsRow_KeepsOnlyAlertsInsideTheStartExclusiveEndInclusiveWindow_AndNamesEachWithItsSeverity()
    {
        var r = Run();

        /* #12339: the alert read takes whole hours, so the row itself keeps (start, end]: the alert on the start instant and ones before it or
           after the end are dropped, the one on the end instant stays. Oldest first, as every row is; a null severity adds no suffix. */
        Assert.Equal(new[] { "No Severity", "High CPU (critical)", "On The End (warning)" }, Strings(r.GetProperty("alerts")));

        /* A window whose only alert sits on the start instant is an answered true negative, not a status sentence. */
        var onlyOnStart = r.GetProperty("alertsOnlyOnStart");
        Assert.Equal(0, onlyOnStart.GetProperty("n").GetInt32());
        Assert.Equal("None in this window.", onlyOnStart.GetProperty("note").GetString());
    }

    [Fact]
    public void AnAlertsPageOfExactlyTheLimit_ThatHeldEverything_GetsNoCapNote()
    {
        /* #12339: 100 alerts in the window with truncated false is the whole answer: the old mark count read it as a cut. */
        var exact = Run().GetProperty("alertsCap").GetProperty("exact");
        Assert.Equal(100, exact.GetProperty("n").GetInt32());
        Assert.Equal(JsonValueKind.Null, exact.GetProperty("capNote").ValueKind);
    }

    [Fact]
    public void AnAlertsPageTheReadSaidWasCut_GetsTheCapNote_EvenWhenTheWindowFilterLeftFewerRowsThanTheLimit()
    {
        /* #12339: truncated true with two of three rows outside (start, end] leaves one mark, and the note still shows. */
        var cut = Run().GetProperty("alertsCap").GetProperty("cut");
        Assert.Equal(1, cut.GetProperty("n").GetInt32());
        Assert.Equal("newest 100 shown", cut.GetProperty("capNote").GetString());
    }

    [Fact]
    public void AnAlertsReadThatAnswersANonOkStatus_ShowsItsSentence_InPlaceOfMarks()
    {
        var text = Run().GetProperty("alertsUnavailable").GetString();
        Assert.Contains("alerts", text, StringComparison.Ordinal);
        Assert.Contains("did not run", text, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryStatusWord_GetsASentence_AndAnAnswerWithDataGetsNone()
    {
        var s = Run().GetProperty("sentences");

        Assert.Equal("Nothing was recorded for log errors in this window.", s.GetProperty("empty").GetString());
        Assert.Equal("The collector for log errors did not run in this window.", s.GetProperty("unavailable").GetString());
        Assert.Equal("This server does not collect log errors.", s.GetProperty("not_collected").GetString());
        Assert.Equal("Collecting log errors needs a setup step on the monitored server first.", s.GetProperty("precondition").GetString());
        Assert.Equal("log errors answered something_new.", s.GetProperty("something_new").GetString());
        Assert.Equal("Nothing here.", s.GetProperty("ownText").GetString());
        Assert.Equal("log errors could not be read: boom", s.GetProperty("error").GetString());
        Assert.Equal(JsonValueKind.Null, s.GetProperty("data").ValueKind);
    }

    [Fact]
    public void ABrush_GivesTheTopQueriesReadItsWindow_HalfOpenAndInsideTheAxis()
    {
        var brush = Run().GetProperty("brush");
        var a = brush.GetProperty("a");
        var b = brush.GetProperty("b");

        Assert.Equal("2026-12-20T10:00:00Z", a.GetProperty("window_start").GetString());
        Assert.Equal("2026-12-20T10:10:00Z", a.GetProperty("window_end").GetString());
        /* (start, end]: brushes that meet at one instant share its stamp, so a sample at that instant is counted by the earlier range only. */
        Assert.Equal(a.GetProperty("window_end").GetString(), b.GetProperty("window_start").GetString());
        Assert.Equal("2026-12-20T10:20:00Z", b.GetProperty("window_end").GetString());

        /* A drag right to left is the same span, a span with no width opens nothing, and a drag past the axis is held to it. */
        Assert.Equal("2026-12-20T10:10:00Z", brush.GetProperty("backwards").GetProperty("window_end").GetString());
        Assert.Equal(JsonValueKind.Null, brush.GetProperty("none").ValueKind);
        Assert.Equal("2026-12-20T10:00:00Z", brush.GetProperty("clamped").GetProperty("window_start").GetString());
        Assert.Equal("2026-12-20T11:00:00Z", brush.GetProperty("clamped").GetProperty("window_end").GetString());
        Assert.Equal(JsonValueKind.Null, brush.GetProperty("outside").ValueKind);
    }

    /// <summary>#13399: "none" needs a read that can see a clean restart, and a cloud restart or failover is a mark.</summary>
    [Fact]
    public void Restarts_ClaimNoneOnlyFromAReadThatSeesThem_AndMarkTheCloudOnes()
    {
        var r = Run();
        Assert.Equal("Checkpoints were not read.", r.GetProperty("restartsUnmeasured").GetString());
        Assert.Equal("Checkpoints were not read.", r.GetProperty("restartsQuiet").GetString());
        Assert.Equal("Checkpoints were not read.", r.GetProperty("restartsOtherEvent").GetString());
        Assert.Equal(new[] { 120000, 240000 }, r.GetProperty("restartsCloud").EnumerateArray().Select(e => e.GetInt32()).ToArray());
    }
}
