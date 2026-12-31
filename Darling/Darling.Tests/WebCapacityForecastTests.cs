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
using System.Threading.Tasks;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>#12770: the web Capacity Forecast rows and the fleet card's chip words, from the shipped modules under Node. Skipped without Node.</summary>
public sealed class WebCapacityForecastTests
{
    [Fact]
    public async Task TheRows_ShowEveryThingForecast_AndAnAbsentValueIsNotZero()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-capacity-forecast-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process? proc = null;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped modules cannot be run.");
        }

        using (proc!)
        {
            var error = proc.StandardError.ReadToEndAsync(TestContext.Current.CancellationToken);
            var output = (await proc.StandardOutput.ReadToEndAsync(TestContext.Current.CancellationToken)).Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the capacity harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the capacity harness failed: " + await error);
            using var doc = JsonDocument.Parse(output);
            var r = doc.RootElement;

            var dated = r.GetProperty("dated").EnumerateArray().ToList();
            Assert.Equal(["Disk", "Disk", "XIDs", "MultiXacts", "Sequence", "Connections"], dated.Select(x => x.GetProperty("resource").GetString()));
            Assert.Equal("2027-01-03", dated[0].GetProperty("runs_out").GetString());
            Assert.True(r.GetProperty("runsOutShown").GetBoolean());
            Assert.True(r.GetProperty("saysShown").GetBoolean());
            Assert.Equal(JsonValueKind.Null, dated[1].GetProperty("runs_out").ValueKind);
            /* A server that freezes normally has days left and no date. */
            Assert.Equal(JsonValueKind.Null, dated[2].GetProperty("runs_out").ValueKind);
            Assert.Equal(40, dated[2].GetProperty("days_left").GetDouble());
            Assert.Equal(100000, dated[2].GetProperty("limit").GetInt32());
            Assert.Equal("more than a year", dated[5].GetProperty("runs_out").GetString());

            /* The read takes no hours, so the panel sends the custom range's end itself. */
            Assert.Equal("2026-01-02T10:30:00.000Z", r.GetProperty("rangeEnd").GetString());
            Assert.Equal(JsonValueKind.Null, r.GetProperty("otherServerEnd").ValueKind);
            Assert.Equal(JsonValueKind.Null, r.GetProperty("noRangeEnd").ValueKind);

            var aurora = r.GetProperty("aurora")[0];
            Assert.Equal("Aurora storage grows by itself, so there is no disk date.", aurora.GetProperty("says").GetString());
            Assert.Equal(JsonValueKind.Null, aurora.GetProperty("used").ValueKind);
            Assert.Equal("\u2014", r.GetProperty("nullUsed").GetString());
            Assert.Equal("s", r.GetProperty("growth")[0].GetProperty("says").GetString());
            Assert.Equal("Disk in 12 days", r.GetProperty("chipValue").GetString());
            Assert.Equal("/data, 2027-01-03", r.GetProperty("chipDetail").GetString());
            Assert.Equal(JsonValueKind.Null, r.GetProperty("noChip").ValueKind);
        }
    }
}
