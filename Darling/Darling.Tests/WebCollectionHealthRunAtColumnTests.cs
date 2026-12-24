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
using System.Linq;
using System.Diagnostics;
using System.Text.Json;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using PerformanceMonitor.Darling.Storage;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #4938: the web Collection Health tab shows a collector's run time beside "Every (min)" when one is set, and no
/// column when no row has one. The Heaviest Collectors table is fed by <c>sweep_pressure.heaviest_collectors</c> from
/// <c>get_collection_health</c>, so the tool's rows carry <c>run_at</c> and the table lists it as a column that is left
/// out unless a row fills it.
/// </summary>
public sealed class WebCollectionHealthRunAtColumnTests
{
    private static string Slice(string source, string start, string end)
    {
        var from = source.IndexOf(start, StringComparison.Ordinal);
        Assert.True(from >= 0, $"anchor not found: {start}");
        var to = source.IndexOf(end, from, StringComparison.Ordinal);
        Assert.True(to > from, $"anchor not found after {start}: {end}");
        return source[from..to];
    }


    [Fact]
    public void TheToolsHeaviestCollectorRows_CarryTheRunTime()
    {
        /* #6384: the rows the tool answers with, not the text that builds them. A collector with a run time carries it
           as run_at, a collector without one carries the key as null, and the rows keep the cadence beside it. */
        var rows = new[]
        {
            new CollectorHealth { CollectorName = "wait_stats", AvgDurationMs = 900, P95DurationMs = 1_500, EffectiveFrequencyMinutes = 1 },
            new CollectorHealth { CollectorName = "perfmon_stats", AvgDurationMs = 300, P95DurationMs = 400, EffectiveFrequencyMinutes = 1 },
        };
        var runTimes = new Dictionary<string, CollectorRunTimeReading>(StringComparer.OrdinalIgnoreCase)
        {
            ["wait_stats"] = new CollectorRunTimeReading("03:15", null),
        };

        var json = JsonSerializer.Serialize(DarlingMcpDataTools.HeaviestCollectorRows(rows, runTimes));
        var heaviest = JsonDocument.Parse(json).RootElement.EnumerateArray().ToDictionary(r => r.GetProperty("collector").GetString()!);

        Assert.Equal("03:15", heaviest["wait_stats"].GetProperty("run_at").GetString());
        Assert.Equal(JsonValueKind.Null, heaviest["perfmon_stats"].GetProperty("run_at").ValueKind);
        Assert.Equal(1, heaviest["wait_stats"].GetProperty("frequency_minutes").GetInt32());
    }



    [Fact]
    public void TheShippedHeaviestColumns_ShowTheRunTimeWhenARowHasOne_AndNoColumnWhenNoneDoes()
    {
        var js = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js");
        var literal = Slice(js, "const HEAVIEST_COLUMNS = ", "];") + "]";
        literal = literal["const HEAVIEST_COLUMNS = ".Length..];

        var script = """
            const m = await import(process.argv[1]);
            const columns = new Function("return " + process.argv[2])();
            const keys = (rows) => m.visibleColumns(columns, rows).map((c) => c.key).join(",");
            console.log(JSON.stringify({
              set: keys([{ collector: "index_object_stats", frequency_minutes: 1440, run_at: "02:00" }, { collector: "wait_stats", frequency_minutes: 1, run_at: null }]),
              none: keys([{ collector: "wait_stats", frequency_minutes: 1, run_at: null }, { collector: "query_stats", frequency_minutes: 1 }]),
            }));
            """;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add("--input-type=module");
        psi.ArgumentList.Add("-e");
        psi.ArgumentList.Add(script);
        psi.ArgumentList.Add(new Uri(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "panels.js")).AbsoluteUri);
        psi.ArgumentList.Add(literal);

        Process proc;
        try { proc = Process.Start(psi)!; }
        catch (Win32Exception) { Assert.Skip("Node is not installed, so the shipped page script cannot be run."); throw; } // The source pins above still hold the change in place.

        using (proc)
        {
            var output = proc.StandardOutput.ReadToEnd().Trim();
            var error = proc.StandardError.ReadToEnd();
            Assert.True(proc.WaitForExit(20000) && proc.ExitCode == 0, "node failed: " + error);
            using var doc = JsonDocument.Parse(output);
            Assert.Contains("frequency_minutes,run_at,", doc.RootElement.GetProperty("set").GetString() + ",", StringComparison.Ordinal);
            Assert.DoesNotContain("run_at", doc.RootElement.GetProperty("none").GetString(), StringComparison.Ordinal);
            Assert.Contains("frequency_minutes", doc.RootElement.GetProperty("none").GetString(), StringComparison.Ordinal);
        }
    }
}
