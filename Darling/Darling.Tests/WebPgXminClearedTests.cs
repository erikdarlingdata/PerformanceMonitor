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

    /// <summary>The server was added inside the range: every panel of the range gives the answer, and not only the start of the data. The Overview card is about now.</summary>
    [Fact]
    public async Task ARangeWhoseDataStartsInside_SaysWhatWasFoundOnEveryPanelOfTheRange()
    {
        const string Name = "xmin-late-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            var ct = TestContext.Current.CancellationToken;
            await WindowFloorLiveHarness.SeedServerAsync(c, Name, end.AddHours(-8), Collector, end.AddHours(-8), 10, end, [Collector], ct);
            await WindowFloorLiveHarness.SeedRunAsync(c, Name, "pg_server_properties", "SUCCESS", end.AddMinutes(-1), ct);

            var drawn = await DrawAsync(ds, Name, end, asThePageGetsIt: true);
            foreach (var panel in Panels.Skip(1))
            {
                Assert.Contains("Data starts", drawn[panel], StringComparison.Ordinal);
                Assert.Contains("Nothing was found", drawn[panel], StringComparison.Ordinal);
            }
        });
    }

    /// <summary>The holder let go before the collector stopped: the panel says which part was watched, and not that nothing was found in it.
    /// The same for a range with a gap in its middle (#13971).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AHolderThatLetGo_InARangeNotWatchedToItsEnd_IsNotFollowedByNothingFound(bool gapInside)
    {
        const string Name = "xmin-cleared-stopped-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            var ct = TestContext.Current.CancellationToken;
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, Name, Collector, gapInside ? "held" : "stopped", end, [Collector], ct);
            await SeedHolderAsync(c, Name, end.AddHours(-14), 90_000, "slot_a");
            if (gapInside)
            {
                await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collection_log WHERE server_id = $1 AND collector_name = $2 AND collection_time > $3 AND collection_time < $4",
                    ServerIdHelper.GetDeterministicHashCode(Name), Collector, DarlingMcpTestData.Naive(end.AddHours(-10)), DarlingMcpTestData.Naive(end.AddHours(-6)));
            }

            var drawn = await DrawAsync(ds, Name, end);
            foreach (var panel in Panels.Concat(ViewPanels))
            {
                Assert.Contains("slot_a", drawn[panel], StringComparison.Ordinal);
                Assert.Contains("was watched", drawn[panel], StringComparison.Ordinal);
                Assert.DoesNotContain("nothing was found", drawn[panel], StringComparison.OrdinalIgnoreCase);
            }

            Assert.DoesNotContain("nothing was found", await AnswerAsync(ds, Name, end), StringComparison.OrdinalIgnoreCase);
        });
    }

    /// <summary>The server went offline after the holder let go. With <paramref name="connectDown"/> the last run is minutes old and only the failed connect says so.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AHolderThatLetGo_OnAServerThatThenWentOffline_IsStillNamed(bool connectDown)
    {
        const string Name = "xmin-cleared-offline-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var id = ServerIdHelper.GetDeterministicHashCode(Name);
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, Name, Collector, connectDown ? "held" : "stopped", end, [Collector], ct);
            await SeedHolderAsync(c, Name, end.AddHours(-14), 90_000, "slot_a");
            await DarlingMcpTestData.ExecAsync(c, ct, connectDown
                ? "DELETE FROM collection_log WHERE server_id = $1 AND collection_time > $2"
                : "DELETE FROM collection_log WHERE server_id = $1 AND collection_time > $2 AND collector_name = 'pg_server_properties'", id, DarlingMcpTestData.Naive(end.AddMinutes(-2)));
            if (connectDown)
            {
                await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET connect_down_since = $2, last_connect_error = 'refused' WHERE server_id = $1", id, DarlingMcpTestData.Naive(end.AddMinutes(-1)));
            }

            var drawn = await DrawAsync(ds, Name, end);
            foreach (var panel in Panels.Concat(ViewPanels))
            {
                Assert.Contains("slot_a", drawn[panel], StringComparison.Ordinal);
                Assert.Contains("The server is offline, and nothing after its last collection at ", drawn[panel], StringComparison.Ordinal);
                Assert.DoesNotContain("Nothing was recorded", drawn[panel], StringComparison.Ordinal);
            }

            var root = WindowFloorLiveHarness.Parse(await AnswerAsync(ds, Name, end));
            Assert.Equal("partly_watched", root.GetProperty("hints").GetProperty("window_state").GetString());
            Assert.Contains("nothing after its last collection at ", root.GetProperty("finding").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain("Vacuum is free", root.GetProperty("finding").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AHolderThatLetGo_WhileAnotherStillHolds_IsNamedAboveTheHolders()
    {
        const string Name = "xmin-cleared-beside-web";
        await RunAsync(Name, async (c, ds, end) =>
        {
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, Name, Collector, "held", end, [Collector], TestContext.Current.CancellationToken);
            await SeedHolderAsync(c, Name, end.AddHours(-9), 90_000, "slot_a");
            await SeedHolderAsync(c, Name, end, 5_000, "pid-4242", "session");

            var panel = (await DrawAsync(ds, Name, end, "holder_present"))["Horizon Holders"];
            Assert.Contains("Held earlier in this window and let go: replication slot (last holder slot_a", panel, StringComparison.Ordinal);
            Assert.Contains("pid-4242", panel, StringComparison.Ordinal);
        });
    }

    private static Task RunAsync(string name, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionString, [Collector], [name], [Collector], body);

    private static Task SeedHolderAsync(NpgsqlConnection c, string name, DateTime at, long age, string holder, string source = "replication_slot") =>
        DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
            "INSERT INTO pg_xmin_horizon (collection_id, collection_time, server_id, server_name, source, xmin_age, holder, detail, is_winner) VALUES ($1, $2, $3, $4, $7, $5, $6, NULL, TRUE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerIdHelper.GetDeterministicHashCode(name), name, age, holder, source);

    private static Task<string> AnswerAsync(NpgsqlDataSource postgres, string name, DateTime end) =>
        DarlingMcpPgXminTools.GetPgXminHorizon(postgres, name, 24, as_of: WebDataStartNote.FormatWindowEnd(end));

    /// <summary>Each panel's text by its title, from the tool's own answer for the 24 hours up to <paramref name="end"/>.</summary>
    private static async Task<Dictionary<string, string>> DrawAsync(NpgsqlDataSource postgres, string name, DateTime end, string status = "empty", bool asThePageGetsIt = false)
    {
        var answer = await AnswerAsync(postgres, name, end);
        if (asThePageGetsIt)
        {
            answer = await WebDataStartNote.AddAsync(postgres, "get_pg_xmin_horizon", name, 24, WebDataStartNote.FormatWindowEnd(end), answer, null, TestContext.Current.CancellationToken);
        }

        Assert.Equal(status, WindowFloorLiveHarness.Parse(answer).GetProperty("status").GetString());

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
