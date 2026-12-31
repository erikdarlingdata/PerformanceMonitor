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
/// #12898: four small faults on the web PostgreSQL screens, run as shipped under Node (<c>web-pg-polish-harness.mjs</c>) on a fake DOM.
/// Node is skipped when it is not installed.
/// </summary>
public sealed class WebPgPolishTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-polish-harness.mjs"));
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
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            Assert.True(proc.WaitForExit(30000), "the polish harness did not finish in 30 s");
            Assert.True(proc.ExitCode == 0, "the polish harness failed: " + error.Result);
            return JsonDocument.Parse(output.Split('\n')[0]).RootElement.Clone();
        }
    }

    [Fact]
    public void ACloudPanelOnRds_GivesTheReasonAwsWasNotAsked_OverRowsToo()
    {
        var r = Run();

        Assert.Equal("Events after the last read are not here yet: AWS refused.", r.GetProperty("cloudStopped").GetString());
        Assert.Equal("Events after the last read are not here yet: Azure refused.", r.GetProperty("cloudStoppedOnAzure").GetString());
        Assert.Equal(JsonValueKind.Null, r.GetProperty("cloudReading").ValueKind);
        Assert.Equal("AWS refused.", r.GetProperty("cloudMaintenance").GetString());
        Assert.Equal("The role lacks it.", r.GetProperty("cloudMaintenanceRefused").GetString());
        Assert.DoesNotContain("pending_maintenance", r.GetProperty("cloudMaintenanceFailed").GetString(), StringComparison.Ordinal);
        Assert.All(r.GetProperty("cloudRefusedRange").EnumerateArray(), note =>
            Assert.EndsWith(" so nothing was watched. The last run in this range read nothing: AWS refused.", note.GetString(), StringComparison.Ordinal));
        /* #13345: no short note shows a collector's internal name. */
        Assert.All(r.GetProperty("cloudShortNotes").EnumerateArray(), note => Assert.DoesNotContain("_", note.GetString(), StringComparison.Ordinal));
    }

    [Fact]
    public void AReadThatFoundNothing_ShowsAShortLineWithItsTextOnHover_AndAReadThatCouldNotLookStillSaysSo()
    {
        var r = Run();

        var deadlocks = r.GetProperty("deadlocks");
        Assert.Equal("None reported in this window.", deadlocks.GetProperty("shown").GetString());
        Assert.StartsWith("No deadlock was reported.", deadlocks.GetProperty("hover").GetString(), StringComparison.Ordinal);

        /* A window the store covers only in part is not a clean "none", and a server logs only the runs its settings ask for (#12904). */
        Assert.Contains("does not cover", r.GetProperty("config").GetProperty("shown").GetString(), StringComparison.Ordinal);
        Assert.Equal("None logged in this window.", r.GetProperty("vacuum").GetProperty("shown").GetString());
        Assert.Equal("No log event in that family was stored.", r.GetProperty("vacuum").GetProperty("hover").GetString());

        var blocking = r.GetProperty("blocking");
        Assert.Equal("None reported in this window.", blocking.GetProperty("shown").GetString());
        Assert.Equal("No capture held a blocked session.", blocking.GetProperty("hover").GetString());

        /* A trend answers "empty" when nothing was measured, so the strip and the Restarts row keep the read's sentence. */
        Assert.Equal("No CPU sample was stored for this server.", r.GetProperty("cpu").GetProperty("shown").GetString());
        Assert.DoesNotContain("None", r.GetProperty("restarts").GetString(), StringComparison.Ordinal);

        Assert.Equal("The collector did not run.", r.GetProperty("events").GetString());
        Assert.Equal("Log capture needs a setup step.", r.GetProperty("logs").GetString());
        Assert.Equal("This server does not collect server counters.", r.GetProperty("tps").GetString());
    }

    [Fact]
    public void TimeLabels_NeverTouch_AtAnyWidthAndSpan()
    {
        var r = Run();

        Assert.Empty(r.GetProperty("touching").EnumerateArray().Select(e => e.GetString()));
        Assert.True(r.GetProperty("fewest").GetInt32() >= 2);
    }

    [Fact]
    public void AdviceCells_NameTheTab_NotTheMcpTool()
    {
        var r = Run();

        foreach (var key in new[] { "advice", "finding" })
        {
            var text = string.Join(" ", r.GetProperty(key).EnumerateArray().Select(e => e.GetString()));
            Assert.Contains("tab", text, StringComparison.Ordinal);
            Assert.DoesNotContain("get_pg_", text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void SessionEndingsOfDashes_SayWhy_AndTellAMissingSampleFromMissingCounters()
    {
        var r = Run();

        var noSample = r.GetProperty("noSample").GetString();
        var noCounters = r.GetProperty("noCounters").GetString();
        Assert.Contains("samples", noSample, StringComparison.Ordinal);
        Assert.Contains("14", noCounters, StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, r.GetProperty("someFigures").ValueKind);
        Assert.Equal(JsonValueKind.Null, r.GetProperty("noRows").ValueKind);
    }

    /// <summary>#13399: a count is whole, a ratio keeps its decimals, and a note that only repeats the subtitle is not drawn.</summary>
    [Fact]
    public void CountsAreWhole_AndARepeatedClusterNoteIsNotDrawn()
    {
        var r = Run();
        Assert.Matches(@"^1\D?200$", r.GetProperty("distinct")[0].GetString()!);
        Assert.Contains("25", r.GetProperty("distinct")[1].GetString()!, StringComparison.Ordinal);
        Assert.Equal("12", r.GetProperty("signals")[0].GetString());
        Assert.Contains("4", r.GetProperty("signals")[1].GetString()!, StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, r.GetProperty("repeatedNote").ValueKind);
        Assert.Equal("raw", r.GetProperty("emptyNote").GetString());
    }
}
