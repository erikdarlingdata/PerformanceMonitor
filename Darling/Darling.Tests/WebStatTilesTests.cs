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
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The web stat tiles keep their shape when the data lands (#12839). The shipped <c>panels.js</c> runs under Node
/// (<c>web-stat-tiles-harness.mjs</c>) with a ResizeObserver that has not fired, which is the state a new grid is first painted in.
/// Row height needs a layout, so it is measured by <c>tools/ui-smoke/layout-stability.mjs</c>. Skipped when Node is not installed.
/// </summary>
public sealed class WebStatTilesTests
{
    private const string Edition = "Enterprise Edition: Core-based Licensing (64-bit)";

    [Fact]
    public void A_loaded_stat_grid_has_its_loading_columns_before_the_observer_fires_and_keeps_a_long_edition_on_one_line()
    {
        if (!TryRun(out var output)) return;

        using var doc = JsonDocument.Parse(output);
        var loading = doc.RootElement.GetProperty("loading");
        Assert.True(loading.GetProperty("loading").GetBoolean());
        var columns = loading.GetProperty("columns").GetString();
        Assert.Equal("repeat(5, minmax(0, 1fr))", columns);

        Assert.True(doc.RootElement.GetProperty("swapped").GetProperty("newGrid").GetBoolean(), "the poll's swap did not happen");

        foreach (var way in new[] { "loaded", "shown", "swapped" })
        {
            var grid = doc.RootElement.GetProperty(way);
            Assert.False(grid.GetProperty("loading").GetBoolean(), way);
            Assert.Equal(loading.GetProperty("tiles").GetInt32(), grid.GetProperty("tiles").GetInt32());
            Assert.True(columns == grid.GetProperty("columns").GetString(), way + " has no columns yet: " + grid.GetProperty("columns"));
            Assert.Equal(Edition, grid.GetProperty("value").GetString());
            Assert.Equal(Edition, grid.GetProperty("title").GetString());
            Assert.Contains("cut", grid.GetProperty("valueClass").GetString()!.Split(' '));
        }

        /* A sentence that says why a value is missing wraps: it is not cut to one line. */
        var sentence = doc.RootElement.GetProperty("sentence");
        Assert.Equal("This server does not report its memory state.", sentence.GetProperty("value").GetString());
        Assert.DoesNotContain("cut", sentence.GetProperty("valueClass").GetString()!.Split(' '));
    }

    [Fact]
    public void Panels_swapped_in_one_batch_read_every_stat_grid_before_they_write_any()
    {
        if (!TryRun(out var output)) return;

        using var doc = JsonDocument.Parse(output);
        var batch = doc.RootElement.GetProperty("batch");
        Assert.True(batch.GetProperty("swapped").GetBoolean(), "the two swaps did not happen");
        Assert.All(batch.GetProperty("columns").EnumerateArray(), c => Assert.Equal("repeat(5, minmax(0, 1fr))", c.GetString()));
        var ops = batch.GetProperty("ops").GetString()!;
        Assert.Contains('r', ops);
        Assert.Equal(2, ops.Count(c => c == 'w'));
        Assert.True(ops.LastIndexOf('r') < ops.IndexOf('w'), "a layout read came after a write: " + ops);
    }

    [Fact]
    public void Text_made_by_display_is_not_cut_to_one_line()
    {
        if (!TryRun(out var output)) return;

        using var doc = JsonDocument.Parse(output);
        var made = doc.RootElement.GetProperty("display");
        Assert.Equal("failed: This server does not report its memory state.", made.GetProperty("value").GetString());
        Assert.DoesNotContain("cut", made.GetProperty("valueClass").GetString()!.Split(' '));
    }

    private static bool TryRun(out string output)
    {
        output = "";
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-stat-tiles-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return false;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            output = proc.StandardOutput.ReadToEnd().Trim();
            proc.WaitForExit();
            Assert.True(proc.ExitCode == 0, "the stat tiles harness failed: " + error.Result);
            return true;
        }
    }
}
