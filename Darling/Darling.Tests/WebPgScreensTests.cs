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

/// <summary>#12836: the web PostgreSQL screens' scripts, run as shipped under Node (skipped when Node is not installed).</summary>
public sealed class WebPgScreensTests
{
    private static readonly System.Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-screens-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped web scripts cannot be run.");
            throw; // not reached: Assert.Skip throws
        }

        using (proc)
        {
            /* Both pipes are read at once: node waits when one is full, and a Windows pipe holds 4 KB (#13223). */
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            Assert.True(proc.WaitForExit(30000), "the harness did not finish in 30 s");
            Assert.True(proc.ExitCode == 0, "the harness failed: " + error.GetAwaiter().GetResult());
            return JsonDocument.Parse(output.Split('\n')[0]).RootElement.Clone();
        }
    }

    [Fact]
    public void TheCeilingIsDrawnOnlyWhenUseComesNearIt_AndTheCaptionGivesIt()
    {
        var r = Run();

        Assert.All(r.GetProperty("ceilingFar").EnumerateArray(), e => Assert.Equal(JsonValueKind.Null, e.ValueKind));
        Assert.All(r.GetProperty("ceilingNear").EnumerateArray(), e => Assert.Equal(1000, e.GetInt32()));
        Assert.Contains("1,000", r.GetProperty("caption").GetString());
    }

    [Fact]
    public void TheConnectionCharts_SayWhereTheirDataStarts()
    {
        var r = Run();

        Assert.Equal(JsonValueKind.String, r.GetProperty("stateNote").ValueKind);
        Assert.Equal(JsonValueKind.String, r.GetProperty("sessionNote").ValueKind);
    }

    [Fact]
    public void SecondsAndBytes_PrintAsADurationAndASize_AndTheAdviceBasisIsASentence()
    {
        var r = Run();

        Assert.Equal(r.GetProperty("longestExpected").GetString(), r.GetProperty("longest").GetString());
        Assert.Equal(129600, r.GetProperty("longestSort").GetInt32());
        Assert.EndsWith("B", r.GetProperty("tempAxis")[0].GetString(), System.StringComparison.Ordinal);
        Assert.StartsWith("The advice", r.GetProperty("basis").GetString(), System.StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, r.GetProperty("noBasis").ValueKind);
    }

    [Fact]
    public void ThePgBouncerPanels_HideWithNoAddress_AndWordTheirRows()
    {
        var r = Run();
        string?[] Texts(string name) => r.GetProperty(name).EnumerateArray().Select(e => e.GetString()).ToArray();

        Assert.Equal(Enumerable.Repeat<string?>("none", 6), Texts("bouncerShown"));
        Assert.Equal(new[] { "session, paused", "transaction" }, Texts("bouncerModes"));
        var failed = Texts("bouncerFailed");
        Assert.Equal(7, failed.Length);
        Assert.Contains("failure line", failed[0], StringComparison.Ordinal);
        Assert.Contains("failure detail", failed[0], StringComparison.Ordinal);
        Assert.Contains("1 of 40", failed[3], StringComparison.Ordinal);
        Assert.Contains("shared port", failed[4], StringComparison.Ordinal);
        Assert.Contains("1 of 30", failed[4], StringComparison.Ordinal);
        Assert.Contains("No client", failed[5], StringComparison.Ordinal);
        Assert.Contains("counts", failed[5], StringComparison.Ordinal);
        Assert.Contains("could not be read", failed[6], StringComparison.Ordinal);
        var intros = Texts("bouncerIntros");
        Assert.Null(intros[0]);
        Assert.Contains("one process line", intros[1], StringComparison.Ordinal);
        Assert.All(new[] { "failure line", "failure detail", "one process line", "one process detail" },
            part => Assert.Contains(part, intros[2], StringComparison.Ordinal));
        Assert.Equal(new[] { "sev-Warning", null, null }, Texts("bouncerWaits"));
        Assert.Equal(new[] { "All other groups", "active" }, Texts("bouncerStates"));
        Assert.Equal(
            new[] { "Database|PgBouncer", "Database|PgBouncer", "State|PgBouncer" },
            r.GetProperty("bouncerFirst").EnumerateArray().Select(p => p[0].GetString() + "|" + p[1].GetString()).ToArray());
    }
}
