/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitorLite.Helpers;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9853 - the start-up timeline writes each phase in the order it was marked, with the time since the mark before it, and a
/// total that is the sum of the phases. A fake clock gives the timings, so no test waits.
/// </summary>
public sealed class StartupTimelineTests
{
    [Fact]
    public void Format_names_each_phase_in_mark_order_with_its_own_duration_and_the_sum_as_total()
    {
        long now = 5_000;
        var timeline = new StartupTimeline(14_000, "process start to OnStartup", () => now);

        now += 120;
        timeline.Mark("logger initialize");
        now += 7_300;
        timeline.Mark("MainWindow InitializeComponent");
        now += 40;
        timeline.Mark("ServerManager load");

        Assert.Equal(
            "Startup phases: process start to OnStartup 14000 ms, logger initialize 120 ms, "
            + "MainWindow InitializeComponent 7300 ms, ServerManager load 40 ms, total 21460 ms",
            timeline.Format());
    }

    [Fact]
    public void A_clock_that_reads_earlier_than_the_last_mark_gives_a_zero_phase_not_a_negative_one()
    {
        long now = 1_000;
        var timeline = new StartupTimeline(0, "first", () => now);

        now = 900;
        timeline.Mark("second");

        Assert.Equal("Startup phases: first 0 ms, second 0 ms, total 0 ms", timeline.Format());
    }

    [Fact]
    public void Report_returns_the_line_once_and_nothing_marks_or_reports_after_it()
    {
        StartupTimeline.Begin("process start to OnStartup");
        StartupTimeline.MarkPhase("logger initialize");

        var first = StartupTimeline.Report();
        StartupTimeline.MarkPhase("a reset's store open");
        var second = StartupTimeline.Report();

        Assert.NotNull(first);
        Assert.StartsWith("Startup phases: process start to OnStartup ", first);
        Assert.Contains(" ms, logger initialize ", first);
        Assert.DoesNotContain("a reset's store open", first);
        Assert.Null(second);
    }

    [Fact]
    public void MarkPhase_before_Begin_does_nothing()
    {
        Assert.Null(StartupTimeline.Report());
        StartupTimeline.MarkPhase("never begun");
        Assert.Null(StartupTimeline.Report());
    }

    /// <summary>
    /// #9995 - a windowed start raises Loaded inside Show(), and the store open can finish there, so the line is written
    /// before Show() returns. The sequence is the one that start produces: the mark before the Show call, the Loaded handler's
    /// first mark, the store phases, and nothing after.
    /// </summary>
    [Fact]
    public void A_windowed_start_that_writes_the_line_inside_Show_names_the_time_up_to_the_call_and_the_show_itself()
    {
        long now = 1_000;
        var timeline = new StartupTimeline(14_000, "process start to OnStartup", () => now);

        now += 90;
        timeline.Mark("MainWindow route store, profile and schedule managers, timers");
        now += 15;
        timeline.Mark(StartupTimeline.BeforeWindowShowPhase);
        now += 600;
        timeline.Mark(StartupTimeline.LoadedPhase(headless: false));
        now += 30;
        timeline.Mark("store init before the first DuckDB open");
        now += 200;
        timeline.Mark("first DuckDB open (native library load)");
        now += 400;
        timeline.Mark("store schema check, migrations and sentinel open");

        Assert.Equal(
            "Startup phases: process start to OnStartup 14000 ms, "
            + "MainWindow route store, profile and schedule managers, timers 90 ms, "
            + "main window created, up to the Show call 15 ms, "
            + "main window Show, up to the Loaded event 600 ms, "
            + "store init before the first DuckDB open 30 ms, "
            + "first DuckDB open (native library load) 200 ms, "
            + "store schema check, migrations and sentinel open 400 ms, total 15335 ms",
            timeline.Format());
    }

    [Fact]
    public void A_headless_start_keeps_its_line_with_no_window_phase()
    {
        long now = 1_000;
        var timeline = new StartupTimeline(14_000, "process start to OnStartup", () => now);

        now += 90;
        timeline.Mark("MainWindow route store, profile and schedule managers, timers");
        now += 40;
        timeline.Mark(StartupTimeline.LoadedPhase(headless: true));
        now += 30;
        timeline.Mark("store init before the first DuckDB open");

        Assert.Equal(
            "Startup phases: process start to OnStartup 14000 ms, "
            + "MainWindow route store, profile and schedule managers, timers 90 ms, "
            + "Loaded event after window Show 40 ms, "
            + "store init before the first DuckDB open 30 ms, total 14160 ms",
            timeline.Format());
    }

    [Fact]
    public void A_windowed_line_written_before_Show_returns_carries_the_show_and_ignores_a_mark_after_it()
    {
        StartupTimeline.Begin("process start to OnStartup");
        StartupTimeline.MarkPhase(StartupTimeline.BeforeWindowShowPhase);
        StartupTimeline.MarkPhase(StartupTimeline.LoadedPhase(headless: false));
        StartupTimeline.MarkPhase("store schema check, migrations and sentinel open");
        var line = StartupTimeline.Report();

        /* The mark that follows Show() returning, which finds no timeline once the line is written. */
        StartupTimeline.MarkPhase("main window Show");
        var second = StartupTimeline.Report();

        Assert.NotNull(line);
        var (phases, total) = ParseLine(line);
        Assert.Equal(
            new[]
            {
                "process start to OnStartup",
                StartupTimeline.BeforeWindowShowPhase,
                "main window Show, up to the Loaded event",
                "store schema check, migrations and sentinel open",
            },
            phases.Select(phase => phase.Name));
        Assert.Equal(phases.Sum(phase => phase.Ms), total);
        Assert.Null(second);
    }

    private static (List<(string Name, long Ms)> Phases, long Total) ParseLine(string line)
    {
        const string prefix = "Startup phases: ";
        Assert.StartsWith(prefix, line);
        var totalMatch = Regex.Match(line, @", total (?<ms>\d+) ms$");
        Assert.True(totalMatch.Success, line);
        var body = line.Substring(prefix.Length, totalMatch.Index - prefix.Length) + ", ";
        var phases = Regex.Matches(body, @"(?<name>.+?) (?<ms>\d+) ms, ")
            .Select(match => (match.Groups["name"].Value, long.Parse(match.Groups["ms"].Value)))
            .ToList();
        return (phases, long.Parse(totalMatch.Groups["ms"].Value));
    }
}
