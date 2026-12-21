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
/// A panel handed an object where its heading takes a string draws "[object Object]", and the dashboard walk flags that on every page it reaches. This runs the
/// shipped <c>server-tabs.js</c> under Node (<c>web-tab-bad-text-harness.mjs</c>), builds every server tab against empty replies, and reads back the panels
/// whose drawn text carries a value that was never turned into words. Skipped when Node is not installed.
/// </summary>
public sealed class WebTabBadTextBehaviourTests
{
    private static JsonElement Run()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-tab-bad-text-harness.mjs"));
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
            if (!proc.WaitForExit(60000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the tab bad-text harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the tab bad-text harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n')[0]);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void NoServerTabPanel_DrawsAnObjectOrAMissingValueAsText()
    {
        var result = Run();

        // The harness must have reached the tab the walk failed on, or an empty list proves nothing.
        var built = result.GetProperty("built").EnumerateArray().Select(e => e.GetString()).ToList();
        Assert.Contains("pg:activity", built);
        var headings = result.GetProperty("headings").EnumerateArray().Select(e => e.GetString()!).ToList();
        Assert.Contains(headings, h => h.StartsWith("pg:activity: Disk Usage and WAL Archiving", StringComparison.Ordinal));

        var bad = result.GetProperty("bad").EnumerateArray()
            .Select(b => b.GetProperty("tab").GetString() + " / " + b.GetProperty("heading").GetString() + " / " + b.GetProperty("around").GetString())
            .ToList();
        Assert.True(bad.Count == 0, "panels drew an object or a missing value as text: " + string.Join(" | ", bad));
    }
}
