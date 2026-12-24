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
/// #13014: after a refused save the web form brings its message into view, once, and typing afterwards scrolls nothing. The shipped
/// forms run under Node on a stand-in DOM (<c>WebHarness/refusal-in-view.mjs</c>). Skipped when Node is not installed.
/// </summary>
public sealed class WebRefusalInViewTests
{
    private static JsonElement Run(string form)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "WebHarness", "refusal-in-view.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(form);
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
                Assert.Fail("the harness did not finish in 20 s for form " + form);
            }

            Assert.True(proc.ExitCode == 0, "the harness failed for form " + form + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    [Theory]
    [InlineData("muteBanner", "refused this save")]
    [InlineData("muteField", "refused this save")]
    [InlineData("muteServerId", "refused this save")]
    [InlineData("muteExists", "refused this save")]
    [InlineData("muteEmpty", "every alert")]
    [InlineData("knownPattern", "refused this save")]
    [InlineData("queryTag", "refused this save")]
    [InlineData("serverTag", "refused this save")]
    [InlineData("slackToken", "xoxb-")]
    [InlineData("route", "refused this save")]
    [InlineData("routeStale", "refused this save")]
    [InlineData("dailyReport", "refused this save")]
    [InlineData("settingsEditor", "refused this save")]
    [InlineData("scheduleEditor", "refused this save")]
    [InlineData("person", "sign-in key")]
    [InlineData("serverAction", "refused this save")]
    [InlineData("serverActionQuestion", "Turn on: ")]
    [InlineData("agentUndo", "refused this save")]
    public void ARefusedSave_BringsItsMessageIntoView_Once(string form, string message)
    {
        var scroll = Assert.Single(Run(form).GetProperty("scrolls").EnumerateArray());

        Assert.Contains(message, scroll.GetProperty("text").GetString(), StringComparison.OrdinalIgnoreCase);
        Assert.True(scroll.GetProperty("onPage").GetBoolean());
        Assert.True(scroll.GetProperty("alert").GetBoolean());
        Assert.Equal("nearest", scroll.GetProperty("block").GetString());
        Assert.Equal("nearest", scroll.GetProperty("inline").GetString());
    }

    /// <summary>A mute rule form closed while its save was out has nowhere to draw the refusal, so nothing is drawn and nothing fails.</summary>
    [Fact]
    public void ARefusalAfterCancel_DrawsNothing() => Assert.Empty(Run("muteCancelled").GetProperty("scrolls").EnumerateArray());

    /// <summary>A refusal of what was typed leaves the tab as it is. A route changed elsewhere is read again, with the page's place kept.</summary>
    [Theory]
    [InlineData("slackToken", new bool[0])]
    [InlineData("route", new bool[0])]
    [InlineData("routeStale", new[] { true })]
    public void ARefusedRoutesTabSave_RepaintsOnlyWhenTheRouteChangedElsewhere(string form, bool[] keptPlace) =>
        Assert.Equal(keptPlace, Run(form).GetProperty("repaints").EnumerateArray().Select(r => r.GetBoolean()));
}
