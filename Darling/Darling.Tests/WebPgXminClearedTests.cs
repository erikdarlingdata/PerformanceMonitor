/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #13180: what the web pages say when no source holds the xmin horizon now. The real <c>get_pg_xmin_horizon</c> writes the answer and the shipped
/// page scripts draw it under Node (<c>web-pg-xmin-cleared-harness.mjs</c>). Gated by DARLING_TEST_PG; skipped when Node is not installed.
/// </summary>
[Collection("live-postgres")]
public sealed class WebPgXminClearedTests
{
    private const string Collector = "pg_xmin_horizon";
    private static readonly string[] Panels = ["xmin Horizon", "What Holds the Horizon", "Horizon Holders", "Notebook table"];
    private static readonly string[] ViewPanels = ["View table", "View stat"];

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AHolderThatLetGo_IsNamedOnEveryPanel_InPlaceOfTheAllClear()
    {
        const string Name = "xmin-cleared-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, Name, Collector, "held", end, [Collector], TestContext.Current.CancellationToken);
            await SeedHolderAsync(c, Name, end.AddHours(-9), 90_000, "slot_a");
            await SeedHolderAsync(c, Name, end.AddHours(-8), 40_000, "slot_b");

            var drawn = await DrawAsync(ds, Name, end);
            foreach (var panel in Panels.Concat(ViewPanels))
            {
                Assert.DoesNotContain("in this window.", drawn[panel], StringComparison.Ordinal);
                Assert.Contains("replication slot", drawn[panel], StringComparison.Ordinal);
                Assert.Contains("slot_b", drawn[panel], StringComparison.Ordinal);
                Assert.Contains("90,000", drawn[panel], StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task AWatchedRangeWithNoHolder_KeepsTheAllClear()
    {
        const string Name = "xmin-quiet-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, Name, Collector, "held", end, [Collector], TestContext.Current.CancellationToken);

            var drawn = await DrawAsync(ds, Name, end);
            foreach (var panel in Panels)
            {
                Assert.Contains("in this window.", drawn[panel], StringComparison.Ordinal);
                Assert.DoesNotContain("earlier", drawn[panel], StringComparison.Ordinal);
            }
        });
    }

    /// <summary>The collector stopped halfway, so no panel may say that nothing held the horizon in the window.</summary>
    [Fact]
    public async Task ARangeNotWatchedToItsEnd_GetsNoAllClearOnAnyPanel()
    {
        const string Name = "xmin-stopped-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, Name, Collector, "stopped", end, [Collector], TestContext.Current.CancellationToken);

            var drawn = await DrawAsync(ds, Name, end);
            foreach (var panel in Panels)
            {
                Assert.DoesNotContain("in this window.", drawn[panel], StringComparison.Ordinal);
            }
        });
    }

    /// <summary>The holder let go before the collector stopped: the panel says which part was watched, and not that nothing was found in it.</summary>
    [Fact]
    public async Task AHolderThatLetGo_InARangeNotWatchedToItsEnd_IsNotFollowedByNothingFound()
    {
        const string Name = "xmin-cleared-stopped-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, Name, Collector, "stopped", end, [Collector], TestContext.Current.CancellationToken);
            await SeedHolderAsync(c, Name, end.AddHours(-14), 90_000, "slot_a");

            var drawn = await DrawAsync(ds, Name, end);
            foreach (var panel in Panels.Concat(ViewPanels))
            {
                Assert.Contains("slot_a", drawn[panel], StringComparison.Ordinal);
                Assert.Contains("was watched.", drawn[panel], StringComparison.Ordinal);
                Assert.DoesNotContain("nothing was found", drawn[panel], StringComparison.Ordinal);
            }
        });
    }

    private static Task RunAsync(string name, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionString, [Collector], [name], [Collector], body);

    private static Task SeedHolderAsync(NpgsqlConnection c, string name, DateTime at, long age, string holder) =>
        DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
            "INSERT INTO pg_xmin_horizon (collection_id, collection_time, server_id, server_name, source, xmin_age, holder, detail, is_winner) VALUES ($1, $2, $3, $4, 'replication_slot', $5, $6, NULL, TRUE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerIdHelper.GetDeterministicHashCode(name), name, age, holder);

    /// <summary>Each panel's text by its title, from the tool's own answer for the 24 hours up to <paramref name="end"/>.</summary>
    private static async Task<Dictionary<string, string>> DrawAsync(NpgsqlDataSource postgres, string name, DateTime end)
    {
        var answer = await DarlingMcpPgXminTools.GetPgXminHorizon(postgres, name, 24, as_of: WebDataStartNote.FormatWindowEnd(end));
        Assert.Equal("empty", WindowFloorLiveHarness.Parse(answer).GetProperty("status").GetString());

        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-xmin-cleared-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.Environment["HARNESS_INPUT"] = answer;
        psi.Environment["LC_ALL"] = "en_US.UTF-8";
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page scripts cannot be run.");
            return [];
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEndAsync();
            if (!proc.WaitForExit(60000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the xmin cleared harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the xmin cleared harness failed: " + await error);
            var drawn = JsonSerializer.Deserialize<Dictionary<string, string>>(await output)!;
            Assert.Equal(Panels.Concat(ViewPanels).Order(), drawn.Keys.Order());
            return drawn;
        }
    }
}
