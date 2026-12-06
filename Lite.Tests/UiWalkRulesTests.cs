/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Drawing;
using System.Linq;
using UiWalk;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10500: the UI walk driver's two pure rules. The strip walk reads the tab list again before every step, so a tab that appears in
/// the middle of the strip must be taken once. The cut-off check must not list a child that lies wholly outside its parent (a
/// recycled grid row read before its rectangles settled), and must still list a child that overlaps its parent and reaches past it.
/// </summary>
public sealed class UiWalkRulesTests
{
    /// <summary>Runs the walk's loop over a strip that gains tabs: <paramref name="strips"/> is what each read of the strip returns.</summary>
    private static List<string> Walk(params string[][] strips)
    {
        var handled = new Dictionary<string, int>();
        var visited = new List<string>();
        foreach (var read in strips)
        {
            var i = StripOrder.NextUnvisited(read, handled);
            if (i < 0) break;
            handled[read[i]] = handled.GetValueOrDefault(read[i]) + 1;
            visited.Add(read[i]);
        }

        return visited;
    }

    [Fact]
    public void A_tab_added_in_the_middle_after_the_walk_passed_that_position_is_visited_once_and_the_current_one_is_not_repeated()
    {
        // The viewer's Availability Groups tab lands before FinOps. Here it lands after the walk visited Overview, Servers and Queries
        // (so it is at index 2 and the tab that was at index 2 is now at index 3).
        var visited = Walk(
            ["Overview", "Servers", "Queries", "FinOps"],
            ["Overview", "Servers", "Queries", "FinOps"],
            ["Overview", "Servers", "Queries", "FinOps"],
            ["Overview", "Servers", "Availability Groups", "Queries", "FinOps"],
            ["Overview", "Servers", "Availability Groups", "Queries", "FinOps"],
            ["Overview", "Servers", "Availability Groups", "Queries", "FinOps"]);

        // Queries was visited at the third read, so the new tab is next, then FinOps, with no repeat of Queries.
        Assert.Equal(new[] { "Overview", "Servers", "Queries", "Availability Groups", "FinOps" }, visited);
    }

    [Fact]
    public void A_tab_added_before_the_walk_reaches_its_position_is_visited_in_its_place()
    {
        var visited = Walk(
            ["Overview", "Servers", "FinOps"],
            ["Overview", "Servers", "FinOps"],
            ["Overview", "Servers", "Availability Groups", "FinOps"],
            ["Overview", "Servers", "Availability Groups", "FinOps"]);

        Assert.Equal(new[] { "Overview", "Servers", "Availability Groups", "FinOps" }, visited);
    }

    [Fact]
    public void Two_tabs_with_one_name_are_two_visits_and_a_handled_strip_ends_the_walk()
    {
        var strip = new[] { "Same", "Other", "Same" };
        var handled = new Dictionary<string, int>();
        var order = new List<int>();
        for (var step = 0; step < 6; step++)
        {
            var i = StripOrder.NextUnvisited(strip, handled);
            if (i < 0) break;
            handled[strip[i]] = handled.GetValueOrDefault(strip[i]) + 1;
            order.Add(i);
        }

        Assert.Equal(new[] { 0, 1, 2 }, order);
        Assert.Equal(-1, StripOrder.NextUnvisited(strip, handled));
    }

    /// <summary>Runs the walk's loop over tabs read as (automation id, name) pairs, keyed the way the walker keys them. Returns the
    /// index taken at each step.</summary>
    private static List<int> WalkTabs(params (string? Id, string? Name)[][] strips)
    {
        var handled = new Dictionary<string, int>();
        var taken = new List<int>();
        foreach (var read in strips)
        {
            var keys = read.Select(t => StripOrder.Key(t.Id, t.Name)).ToList();
            var i = StripOrder.NextUnvisited(keys, handled);
            if (i < 0) break;
            handled[keys[i]] = handled.GetValueOrDefault(keys[i]) + 1;
            taken.Add(i);
        }

        return taken;
    }

    [Fact]
    public void A_tab_renamed_while_the_walk_runs_keeps_its_automation_id_and_is_not_visited_again()
    {
        // The Collection Health header gains "(stopped)" or "(N no permission)" on a refresh (#10500). Its x:Name is the automation id.
        var taken = WalkTabs(
            [("OverviewTab", "Overview"), ("CollectionHealthTab", "Collection Health"), ("FinOpsTab", "FinOps")],
            [("OverviewTab", "Overview"), ("CollectionHealthTab", "Collection Health"), ("FinOpsTab", "FinOps")],
            [("OverviewTab", "Overview"), ("CollectionHealthTab", "Collection Health (2 no permission)"), ("FinOpsTab", "FinOps")],
            [("OverviewTab", "Overview"), ("CollectionHealthTab", "Collection Health (2 no permission)"), ("FinOpsTab", "FinOps")]);

        Assert.Equal(new[] { 0, 1, 2 }, taken);
    }

    [Fact]
    public void A_tab_without_an_automation_id_is_keyed_by_its_name()
    {
        Assert.Equal("Server One", StripOrder.Key(null, "Server One"));
        Assert.Equal("Server One", StripOrder.Key("  ", "Server One"));
        Assert.Equal("CollectionHealthTab", StripOrder.Key("CollectionHealthTab", "Collection Health (stopped)"));
        Assert.Equal("", StripOrder.Key(null, " "));

        // Two server tabs with no automation id and different names are two visits.
        var taken = WalkTabs(
            [(null, "Server One"), (null, "Server Two")],
            [(null, "Server One"), (null, "Server Two")],
            [(null, "Server One"), (null, "Server Two")]);
        Assert.Equal(new[] { 0, 1 }, taken);
    }

    [Fact]
    public void An_empty_strip_has_nothing_to_visit()
    {
        Assert.Equal(-1, StripOrder.NextUnvisited(new string[0], new Dictionary<string, int>()));
    }

    [Fact]
    public void A_child_wholly_above_its_parent_is_not_a_cut_off_finding()
    {
        // Run 5: "Text 'pg_deadlocks' reaches 110px past the top of its parent Custom 'pg_io_stats'", a recycled row read mid-scroll.
        var parent = new Rectangle(100, 400, 600, 20);
        var child = new Rectangle(110, 290, 80, 16);

        Assert.Empty(CutOffGeometry.Parts(child, parent));
    }

    [Fact]
    public void A_child_wholly_below_or_beside_its_parent_or_unreadable_is_not_a_finding()
    {
        var parent = new Rectangle(100, 400, 600, 20);

        Assert.Empty(CutOffGeometry.Parts(new Rectangle(110, 520, 80, 16), parent));
        Assert.Empty(CutOffGeometry.Parts(new Rectangle(720, 402, 80, 16), parent));
        Assert.Empty(CutOffGeometry.Parts(Rectangle.Empty, parent));
    }

    [Fact]
    public void A_grid_that_reaches_eleven_pixels_past_the_bottom_of_its_parent_is_still_a_finding()
    {
        // Run 5, issue #10499: "DataGrid 'CoverageDataGrid' reaches 11px past the bottom of its parent Custom 'StoreHealthContent'".
        var parent = new Rectangle(0, 120, 1280, 600);
        var child = new Rectangle(20, 300, 1200, 431);

        var parts = CutOffGeometry.Parts(child, parent);

        Assert.Equal(new[] { "11px past the bottom" }, parts);
    }

    [Fact]
    public void A_child_inside_its_parent_or_within_the_tolerance_is_not_a_finding()
    {
        var parent = new Rectangle(0, 0, 500, 300);

        Assert.Empty(CutOffGeometry.Parts(new Rectangle(10, 10, 100, 100), parent));
        Assert.Empty(CutOffGeometry.Parts(new Rectangle(10, 10, 492, 292), parent));
        Assert.Empty(CutOffGeometry.Parts(new Rectangle(-2, -2, 504, 304), parent));
        Assert.Single(CutOffGeometry.Parts(new Rectangle(10, 10, 493, 100), parent));
    }

    [Fact]
    public void A_child_reaching_past_two_edges_names_both()
    {
        var parent = new Rectangle(100, 100, 200, 100);

        var parts = CutOffGeometry.Parts(new Rectangle(90, 150, 220, 40), parent);

        Assert.Equal(new[] { "10px past the right", "10px past the left" }, parts);
    }

    // #10505: the window and the grid are the visible areas, as Analysis collects them from the cell's ancestors.
    private static readonly Rectangle s_window = new(0, 0, 1920, 1080);
    private static readonly Rectangle s_grid = new(1000, 200, 920, 600);

    [Fact]
    public void A_cell_below_the_grids_last_visible_row_and_past_the_window_edge_is_not_a_finding()
    {
        // The Index Analysis Recommendations grid: a realized row below the grid's bottom (800), its cell reaching past the window's
        // right edge (1920), and a value 157px wider than its 220px column, which a DataGridCell clips by design.
        var cell = new Rectangle(1850, 820, 220, 24);
        var text = new Rectangle(1856, 824, 220 + 157, 16);

        Assert.NotEmpty(CutOffGeometry.Parts(text, cell));
        Assert.Empty(CutOffGeometry.Parts(text, cell, new[] { s_window, s_grid }));
    }

    [Fact]
    public void A_cell_past_the_window_edge_inside_the_grid_rows_is_not_a_finding()
    {
        // Wholly right of the window: nothing of the cell shows, whatever the grid says.
        var cell = new Rectangle(1930, 300, 220, 24);
        var text = new Rectangle(1936, 304, 220 + 157, 16);

        Assert.Empty(CutOffGeometry.Parts(text, cell, new[] { s_window, new Rectangle(1000, 200, 1200, 600) }));
    }

    [Fact]
    public void A_visible_cell_whose_text_runs_past_its_bottom_edge_is_still_a_finding()
    {
        // The #10504 shape: the cell is inside the grid and the window, and its text reaches 9px past the cell's bottom.
        var cell = new Rectangle(1100, 300, 220, 24);
        var text = new Rectangle(1106, 306, 120, 27);

        var parts = CutOffGeometry.Parts(text, cell, new[] { s_window, s_grid });

        Assert.Equal(new[] { "9px past the bottom" }, parts);
    }

    [Fact]
    public void A_cell_cut_by_the_window_edge_is_judged_on_what_shows()
    {
        // The cell starts inside the window and runs 100px past its right edge, and its text runs 157px past the cell. Clipped to
        // the window both end at the window's edge, so the part the user cannot see gives no finding.
        var cell = new Rectangle(1820, 300, 200, 24);
        var text = new Rectangle(1826, 304, 200 + 157, 16);

        Assert.Empty(CutOffGeometry.Parts(text, cell, new[] { s_window, s_grid }));
    }

    [Theory]
    [InlineData("Loading the fleet.", true)]
    [InlineData("Loading...", true)]
    [InlineData("Loading recommendations.", true)]
    [InlineData("  loading data", true)]
    [InlineData("Loaded 3 servers", false)]
    [InlineData("Download queue", false)]
    [InlineData("", false)]
    public void A_text_starting_with_Loading_means_the_page_is_still_loading(string text, bool expected)
    {
        // #10506: the walker waits while this is true, so it must not wait on "Loaded 3 servers" nor stop at "Loading...".
        Assert.Equal(expected, LoadingRule.StillLoading(new[] { "Servers", text }));
    }

    [Fact]
    public void A_page_with_no_texts_or_a_Loading_text_among_others_reads_as_expected()
    {
        Assert.False(LoadingRule.StillLoading(new string[0]));
        Assert.True(LoadingRule.StillLoading(new[] { "Overview", "Loading the fleet.", "Refresh" }));
        Assert.False(LoadingRule.StillLoading(new[] { "Overview", "Loaded 3 servers" }));
    }
}
