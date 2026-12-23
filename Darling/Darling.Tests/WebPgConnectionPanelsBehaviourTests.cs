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

/// <summary>#12769: the web Activity tab's connection charts and grids, run from the shipped scripts under Node. Skipped without Node.</summary>
public sealed class WebPgConnectionPanelsBehaviourTests
{
    [Fact]
    public async System.Threading.Tasks.Task TheConnectionPanels_DrawTheCeiling_TheRate_TheGrids_AndTheRedactionNote()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-connections-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process? proc = null;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page cannot be run.");
        }

        using (proc!)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEndAsync();
            if (!proc.WaitForExit(60000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the connection panels harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the connection panels harness failed: " + await error);
            using var doc = JsonDocument.Parse((await output).Trim());
            var normal = doc.RootElement.GetProperty("normal");

            var states = normal.GetProperty("charts").GetProperty("Connections by State");
            Assert.Contains("Usable ceiling", Labels(states));
            Assert.Equal(12, states.GetProperty("points")[0].GetProperty("usable_ceiling").GetInt32());
            Assert.Equal(["New sessions/min"], Labels(normal.GetProperty("charts").GetProperty("New Sessions per Minute")));

            var grid = normal.GetProperty("breakdown").GetString()!;
            Assert.Contains("User", grid);
            Assert.Contains("app_rw", grid);
            Assert.DoesNotContain("pg_read_all_stats", grid);

            var endings = normal.GetProperty("endings").GetString()!;
            Assert.Contains("appdb", endings);
            Assert.Contains("Abandoned", endings);

            Assert.Contains("pg_read_all_stats", doc.RootElement.GetProperty("redacted").GetProperty("breakdown").GetString());

            var noCeiling = doc.RootElement.GetProperty("noCeiling").GetProperty("charts").GetProperty("Connections by State");
            Assert.DoesNotContain("Usable ceiling", Labels(noCeiling));
            Assert.Contains("Idle", Labels(noCeiling));

            var noRates = doc.RootElement.GetProperty("noRates");
            Assert.False(noRates.GetProperty("charts").TryGetProperty("New Sessions per Minute", out _));
            Assert.Contains("PostgreSQL 14", noRates.GetProperty("rates").GetString());
        }
    }

    private static string[] Labels(JsonElement chart) => chart.GetProperty("series").EnumerateArray().Select(s => s.GetString()!).ToArray();
}
