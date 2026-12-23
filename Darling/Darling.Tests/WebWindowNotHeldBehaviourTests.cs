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
/// #12933: no panel, tile or timeline row draws an all-clear for a window the store does not hold. These run the shipped <c>util.js</c>,
/// <c>panels.js</c> and the PostgreSQL tab scripts under Node (<c>web-window-not-held-harness.mjs</c>); skipped when Node is not installed.
/// </summary>
public sealed class WebWindowNotHeldBehaviourTests
{
    private static readonly string[] AllClears =
        ["Nothing held the horizon.", "No holder to list.", "No session held one.", "No sessions to list.", "None reported"];

    private static JsonElement Run()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-window-not-held-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped panel script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the window-not-held harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the window-not-held harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n')[0]);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Texts(JsonElement answer) =>
        new[] { "horizon", "sessions" }.SelectMany(k => answer.GetProperty(k).EnumerateArray().Select(e => e.GetString()!))
            .Append(answer.GetProperty("tile").GetString()!).Append(answer.GetProperty("blockingRow").GetString()!).ToArray();

    [Theory]
    [InlineData("pastWindow", "The store holds no data for this window")]
    [InlineData("nothingKept", "Nothing was read for this window.")]
    public void AWindowThatIsNotHeld_SaysSo_AndDrawsNoAllClear(string shape, string sentence)
    {
        var answer = Run().GetProperty(shape);
        foreach (var text in Texts(answer))
        {
            Assert.All(AllClears, clear => Assert.DoesNotContain(clear, text, StringComparison.Ordinal));
        }

        foreach (var first in new[] { answer.GetProperty("horizon")[0], answer.GetProperty("sessions")[0], answer.GetProperty("tile"), answer.GetProperty("blockingRow") })
        {
            Assert.StartsWith(sentence, first.GetString()!, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void APartlyHeldWindow_KeepsTheAllClear_WithTheNoteOnTheAllClearOnly()
    {
        var answer = Run().GetProperty("partly");
        foreach (var first in new[] { answer.GetProperty("horizon")[0], answer.GetProperty("sessions")[0], answer.GetProperty("tile") })
        {
            Assert.StartsWith("Only the newer part of the window was read.", first.GetString()!, StringComparison.Ordinal);
        }

        Assert.EndsWith("Nothing held the horizon.", answer.GetProperty("horizon")[0].GetString()!, StringComparison.Ordinal);
        Assert.EndsWith("No session held one.", answer.GetProperty("sessions")[0].GetString()!, StringComparison.Ordinal);
        Assert.Equal("No holder to list.", answer.GetProperty("horizon")[1].GetString());
        Assert.Equal("No sessions to list.", answer.GetProperty("sessions")[1].GetString());
        Assert.StartsWith("None reported", answer.GetProperty("blockingRow").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void AHeldWindowWithNothingInIt_KeepsTheShortAllClear()
    {
        var answer = Run().GetProperty("held");
        Assert.Equal("Nothing held the horizon.", answer.GetProperty("horizon")[0].GetString());
        Assert.Equal("Nothing held the horizon.", answer.GetProperty("tile").GetString());
        Assert.Equal("No session held one.", answer.GetProperty("sessions")[0].GetString());
        Assert.Equal("None reported in this window.", answer.GetProperty("blockingRow").GetString());
    }
}
