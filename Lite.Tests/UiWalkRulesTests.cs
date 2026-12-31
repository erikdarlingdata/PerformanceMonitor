/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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

    // #10505: the ancestor chain the walk reads for a cell of a grid on a tab page, as UI Automation lists it. The selected
    // TabItem holds the whole page as descendants under a header-sized rectangle (34px tall), and a DataGridRow's bottom is its cells' bottom.
    private static readonly Rectangle s_tabHeader = new(20, 40, 120, 34);

    private static CutOffGeometry.Ancestor Item(Rectangle rect, string type, string cls, int parent) => new(rect, type, cls, parent);

    /// <summary>window > (TabItem) > DataGrid > DataGridRow at <paramref name="rowTop"/> > DataGridCell > Text. The text is the last
    /// element. The grid is <see cref="s_grid"/>, 200 to 800 tall.</summary>
    private static List<CutOffGeometry.Ancestor> GridChain(int rowTop, Rectangle text, bool withTab)
    {
        var frame = new List<CutOffGeometry.Ancestor> { Item(s_window, "Window", "Window", -1) };
        if (withTab) frame.Add(Item(s_tabHeader, "TabItem", "TabItem", 0));
        frame.Add(Item(s_grid, "DataGrid", "DataGrid", frame.Count - 1));
        frame.Add(Item(new Rectangle(1000, rowTop, 920, 24), "DataItem", "DataGridRow", frame.Count - 1));
        frame.Add(Item(new Rectangle(1100, rowTop, 220, 24), "Custom", "DataGridCell", frame.Count - 1));
        frame.Add(Item(text, "Text", "TextBlock", frame.Count - 1));
        return frame;
    }

    /// <summary>What the cut-off check says of the last element of <paramref name="frame"/> against its parent.</summary>
    private static List<string> LastElementParts(List<CutOffGeometry.Ancestor> frame)
    {
        var child = frame[^1];
        return CutOffGeometry.Parts(child.Rect, frame[child.Parent].Rect, CutOffGeometry.VisibleAreas(frame, child.Parent));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_visible_cell_whose_text_runs_past_its_bottom_edge_is_still_a_finding(bool onATabPage)
    {
        // The #10504 shape: the cell is inside the grid and the window, and its text reaches 9px past the cell's bottom. The cell's own
        // row ends where the cell does, and the TabItem above the grid is header sized: neither is a viewport for the cell.
        var frame = GridChain(300, new Rectangle(1106, 306, 120, 27), onATabPage);

        Assert.Equal(new[] { "9px past the bottom" }, LastElementParts(frame));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_cell_in_a_row_below_the_grids_last_visible_row_is_not_a_finding(bool onATabPage)
    {
        // #10505: a realized row below the grid's bottom (800), its text 157px wider than its 220px column, which a DataGridCell clips.
        var frame = GridChain(820, new Rectangle(1106, 824, 220 + 157, 16), onATabPage);

        Assert.Empty(LastElementParts(frame));
    }

    [Fact]
    public void An_element_cut_off_by_its_parent_panel_on_a_tab_page_is_still_a_finding()
    {
        // window > TabItem (header sized) > panel > a child 30px past the panel's bottom, both well below the header.
        var frame = new List<CutOffGeometry.Ancestor>
        {
            Item(s_window, "Window", "Window", -1),
            Item(s_tabHeader, "TabItem", "TabItem", 0),
            Item(new Rectangle(0, 100, 1000, 400), "Custom", "Grid", 1),
            Item(new Rectangle(10, 450, 200, 80), "Custom", "Border", 2),
        };

        Assert.Equal(new[] { "30px past the bottom" }, LastElementParts(frame));
    }

    [Fact]
    public void A_child_running_past_a_panel_flush_with_the_window_edge_is_a_finding()
    {
        // The panel's right edge is the window's (1920), so the window cuts nothing of the panel. A child
        // 180px past it is cut by the panel, and the child is not clipped to the window before it is measured.
        var panel = new Rectangle(1000, 200, 920, 300);
        var child = new Rectangle(1100, 220, 1000, 40);

        Assert.Equal(new[] { "180px past the right" }, CutOffGeometry.Parts(child, panel, new[] { s_window }));
    }

    [Fact]
    public void A_child_past_the_window_is_reported_by_its_real_overflow_of_an_inset_panel()
    {
        // The panel is inset 8px from the window's right edge. A grid 300px past the window is 308px past the panel, not the 8px gap.
        var panel = new Rectangle(1000, 200, 912, 300);
        var child = new Rectangle(1000, 220, 912 + 308, 40);

        Assert.Equal(new[] { "308px past the right" }, CutOffGeometry.Parts(child, panel, new[] { s_window }));
    }

    [Fact]
    public void A_cell_cut_by_the_window_edge_is_judged_on_what_shows()
    {
        // The cell starts inside the window and runs 100px past its right edge, and its text runs 157px past the cell. The window
        // cuts the cell's own right edge, so nothing is judged on that side.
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

    // ---- the server list read (#10507) ----------------------------------------------------------------------------------

    /// <summary>A list of <paramref name="count"/> rows of which <paramref name="viewport"/> are realized at a time, as a virtualizing
    /// ListBox shows them. One page of scrolling moves <paramref name="page"/> rows, to a last position of <paramref name="maxTop"/>.</summary>
    private sealed class FakePicker(int count, int viewport, int page, int maxTop)
    {
        public int Top { get; private set; }
        public int Scrolls { get; private set; }

        public IReadOnlyList<string> Visible() =>
            Enumerable.Range(Top, Math.Min(viewport, count - Top)).Select(i => "Server " + i.ToString("00")).ToList();

        public bool Scroll()
        {
            Scrolls++;
            var next = Math.Min(Top + page, maxTop);
            var moved = next != Top;
            Top = next;
            return moved;
        }
    }

    [Fact]
    public void A_list_taller_than_its_viewport_is_read_to_the_last_row_once_each_in_list_order()
    {
        // 45 rows, 12 realized at a time, 10 rows a page (so each page overlaps the last): the last position shows rows 33 to 44.
        var picker = new FakePicker(45, 12, 10, 33);

        var names = PickerRows.Collect(picker.Visible, picker.Scroll);

        Assert.Equal(Enumerable.Range(0, 45).Select(i => "Server " + i.ToString("00")), names);
        Assert.Equal(33, picker.Top);
    }

    [Fact]
    public void A_list_whose_scroll_position_stops_moving_early_ends_the_read_with_the_rows_seen()
    {
        // The control reports it cannot scroll past row 20, so rows 0 to 31 were realized and the rest never are.
        var picker = new FakePicker(45, 12, 10, 20);

        var names = PickerRows.Collect(picker.Visible, picker.Scroll);

        Assert.Equal(Enumerable.Range(0, 32).Select(i => "Server " + i.ToString("00")), names);
        Assert.Equal(3, picker.Scrolls);
    }

    [Fact]
    public void A_stop_that_adds_no_new_name_ends_the_read()
    {
        // A scroll that reports movement while the same rows stay realized must not loop to the step cap.
        var reads = 0;

        var names = PickerRows.Collect(() => { reads++; return new[] { "A", "B" }; }, () => true);

        Assert.Equal(new[] { "A", "B" }, names);
        Assert.Equal(2, reads);
    }

    [Fact]
    public void The_step_cap_ends_a_read_that_keeps_finding_new_rows_and_says_so()
    {
        var reads = 0;
        var stops = new List<string>();

        PickerRows.Collect(() => new[] { "Server " + reads++ }, () => true, maxSteps: 7, stopped: stops.Add);

        Assert.Equal(8, reads);
        Assert.Single(stops);
    }

    [Fact]
    public void A_read_that_throws_mid_scroll_keeps_the_rows_read_before_it_and_says_why()
    {
        // #10507: the third read of the list throws (a row goes stale mid-scroll). The first two reads' names are not lost.
        var reads = 0;
        var stops = new List<string>();

        var names = PickerRows.Collect(() =>
        {
            reads++;
            if (reads == 3) throw new InvalidOperationException("the row went stale");
            return reads == 1 ? new[] { "A", "B" } : new[] { "B", "C" };
        }, () => true, stopped: stops.Add);

        Assert.Equal(new[] { "A", "B", "C" }, names);
        Assert.Contains("the row went stale", Assert.Single(stops));
    }

    [Fact]
    public void A_read_that_reaches_the_end_of_the_list_says_nothing()
    {
        var picker = new FakePicker(45, 12, 10, 33);
        var stops = new List<string>();

        PickerRows.Collect(picker.Visible, picker.Scroll, stopped: stops.Add);

        Assert.Empty(stops);
    }

    [Fact]
    public void A_row_below_the_realized_ones_is_found_by_scrolling_and_a_realized_row_costs_no_scroll()
    {
        var picker = new FakePicker(45, 12, 10, 33);

        Assert.True(PickerRows.ScrollUntil(() => picker.Visible().Contains("Server 05"), picker.Scroll));
        Assert.Equal(0, picker.Scrolls);

        Assert.True(PickerRows.ScrollUntil(() => picker.Visible().Contains("Server 40"), picker.Scroll));
        Assert.Equal(3, picker.Scrolls);
    }

    [Fact]
    public void A_row_that_is_not_in_the_list_ends_the_scroll_at_the_end_of_the_range()
    {
        var picker = new FakePicker(45, 12, 10, 33);

        Assert.False(PickerRows.ScrollUntil(() => picker.Visible().Contains("Server 99"), picker.Scroll));
        Assert.Equal(33, picker.Top);
    }

    [Fact]
    public void A_row_that_is_never_realized_gives_up_after_exactly_the_step_cap_and_checks_the_last_page()
    {
        var scrolls = 0;
        Assert.False(PickerRows.ScrollUntil(() => false, () => { scrolls++; return true; }, maxSteps: 5));
        Assert.Equal(5, scrolls);

        // A row that the fifth scroll realizes is found, not given up on.
        scrolls = 0;
        Assert.True(PickerRows.ScrollUntil(() => scrolls == 5, () => { scrolls++; return true; }, maxSteps: 5));
        Assert.Equal(5, scrolls);
    }

    [Theory]
    [InlineData("Servers: 57", 57)]
    [InlineData("Servers: 9 of 57", 9)]
    [InlineData("Servers: 0", 0)]
    [InlineData("Collectors: 3", null)]
    [InlineData("", null)]
    [InlineData(null, null)]
    public void The_sidebar_label_is_read_as_the_number_of_rows_shown(string? text, int? expected)
    {
        Assert.Equal(expected, PickerRows.ShownCount(text));
    }

    /// <summary>A walk of two sizes that stops at the second: one tab reached, one not opened (its nested tab is known from the first
    /// size), and a second server never started (#14197).</summary>
    [Fact]
    public void A_walk_that_stops_early_lists_the_screens_and_the_servers_it_did_not_reach()
    {
        var plan = new WalkPlan(new[] { "max", "1280x800" }, new[] { "a", "b" });
        var cpu = WalkPlan.Key("", "Cpu");
        var nested = WalkPlan.Key(cpu, "Detail");

        plan.Start("max", "a");
        foreach (var (key, name) in new[] { ("Home", "Home"), (cpu, "CPU"), (nested, "CPU > Detail") })
        {
            plan.See(key, name);
            plan.Reach(key);
        }

        plan.Start("max", "b");
        plan.Start("1280x800", "a");
        plan.See("Home", "Home");
        plan.See(cpu, "CPU");
        plan.Reach("Home");

        Assert.Equal(
            new[]
            {
                "Screens not reached: at least 2 planned screens, 1 server walk not started", "",
                "- 1280x800", "  - a: 2 screens", "    - CPU", "    - CPU > Detail", "  - b: not started",
            },
            WalkPlan.Describe(plan.Missed()));
    }

    /// <summary>The parent's own frames were cut short, so its nested tabs are planned at this size and known from the other. One nested
    /// tab is reached, one is not, and the second of two tabs with one name is not.</summary>
    [Fact]
    public void A_missed_screen_is_listed_once_and_a_reached_one_is_not_listed()
    {
        var plan = new WalkPlan(new[] { "max", "1280x800" }, new[] { "a" });
        var same = WalkPlan.Occurrences(new[] { "Same", "Other", "Same" });
        var one = WalkPlan.Key("Cpu", "One");
        var two = WalkPlan.Key("Cpu", "Two");
        var screens = new[] { (same[0], "Same"), (same[1], "Other"), (same[2], "Same"), ("Cpu", "CPU"), (one, "CPU > One"), (two, "CPU > Two") };

        plan.Start("max", "a");
        foreach (var (key, name) in screens)
        {
            plan.See(key, name);
            plan.Reach(key);
        }

        plan.Start("1280x800", "a");
        foreach (var (key, name) in screens) plan.See(key, name);
        foreach (var key in new[] { same[0], same[1], one }) plan.Reach(key);

        Assert.Equal(new[] { "Same", "CPU", "CPU > Two" }, Assert.Single(plan.Missed()).Screens);
    }

    [Fact]
    public void A_walk_that_reached_every_screen_says_so_in_one_line()
    {
        var plan = new WalkPlan(new[] { "max" }, Array.Empty<string>());
        plan.SetServers("max", new[] { "a" });
        plan.Start("max", "a");
        plan.See("Home", "Home");
        plan.Reach("Home");

        Assert.Equal(new[] { "Every planned screen was reached." }, WalkPlan.Describe(plan.Missed()));
    }
}
