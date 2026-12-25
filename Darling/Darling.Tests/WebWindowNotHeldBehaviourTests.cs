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

    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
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
    [InlineData("pastWindow", "This panel's data starts at ")]
    [InlineData("nothingKept", "Nothing was read for this window.")]
    [InlineData("nothingWatched", "Nothing was read for this window.")]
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
            Assert.DoesNotContain(" UTC", first.GetString()!, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void APartlyHeldWindow_DrawsTheNote_InPlaceOfThePanelsAllClear()
    {
        var answer = Run().GetProperty("partly");
        foreach (var first in new[] { answer.GetProperty("horizon")[0], answer.GetProperty("sessions")[0], answer.GetProperty("tile") })
        {
            Assert.StartsWith("Only the newer part of the window was read.", first.GetString()!, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("Nothing held the horizon.", answer.GetProperty("horizon")[0].GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("No session held one.", answer.GetProperty("sessions")[0].GetString()!, StringComparison.Ordinal);
        Assert.Equal("No holder to list.", answer.GetProperty("horizon")[1].GetString());
        Assert.Equal("Only the newer part of the window was read.", answer.GetProperty("sessions")[1].GetString());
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

    /// <summary>#12948: each place that says "nothing happened" in its own words says it only for a range that was watched to its end.</summary>
    [Theory]
    [InlineData("held", null)]
    [InlineData("partway", "was watched, and nothing was found in it.")]
    [InlineData("failed", "ran 24 times in this range and no run succeeded")]
    [InlineData("purged", "its rows are no longer stored.")]
    public void EveryPlace_SaysNothingHappened_OnlyForARangeWatchedToItsEnd(string state, string? sentence)
    {
        string[] ownWords = ["ALLCLEAR", "No blocking or deadlocks in this window.", "No findings in this window.", "No writes in this window.", "No deadlocks in this window.", "No deadlock wait times in this window.", "No blocking in this window."];
        var places = Run().GetProperty("claims").GetProperty(state).EnumerateObject().ToArray();
        Assert.Equal(15, places.Length);
        foreach (var place in places)
        {
            var text = place.Value.GetString()!;
            if (sentence is null)
            {
                Assert.True(ownWords.Any(w => text.Contains(w, StringComparison.Ordinal)), place.Name + ": " + text);
                Assert.DoesNotContain("watched", text, StringComparison.Ordinal);
                continue;
            }

            Assert.True(text.Contains(sentence, StringComparison.Ordinal), place.Name + ": " + text);
            Assert.All(ownWords, w => Assert.False(text.Contains(w, StringComparison.Ordinal), place.Name + ": " + text));
        }
    }

    /// <summary>#12948: the reply's own reason comes first, and a range nobody could judge is no all-clear.</summary>
    [Fact]
    public void AReplysOwnReason_IsShown_AndAnUnknownRangeIsNoAllClear()
    {
        var reasons = Run().GetProperty("reasons");
        Assert.Equal("Not on this engine.", reasons.GetProperty("gate").GetString());
        Assert.Equal("Tool finding.", reasons.GetProperty("finding").GetString());
        Assert.Equal("It is not known whether this whole range was watched.", reasons.GetProperty("unknown").GetString());
    }
}
