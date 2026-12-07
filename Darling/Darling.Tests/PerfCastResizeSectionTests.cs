/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10534: the resize section of get_headroom_projection through <see cref="DarlingMcpHeadroomResizeSection.Build"/>, from v1's CPU
/// projection and a resize read, as the reply carries it. The lookback is the 28 days before <see cref="AsOf"/>, every CPU hour has 60
/// sampled minutes, and every series is deterministic.
/// </summary>
public sealed class PerfCastResizeSectionTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Start = AsOf.AddDays(-28);
    private const int Hours = 28 * 24;

    private static CpuProjectionRequest ProjectionRequest(
        IReadOnlyList<CpuHourSample> cpu, IReadOnlyList<CpuCountSample> counts, double multiplier = 1.0, IReadOnlyList<LoadHourSample>? load = null, bool allowQuiet = false) =>
        new(cpu, counts, load ?? Array.Empty<LoadHourSample>(), AsOf, LookaheadDays: 28, QueriesMultiplier: multiplier, AllowQuiet: allowQuiet);

    private static PerfCastResizeRead Read(IReadOnlyList<CpuCountSample> counts, IReadOnlyList<QueryStatsHour>? queryHours = null) =>
        new(queryHours ?? Array.Empty<QueryStatsHour>(), counts, "test", "raw");

    private static List<CpuHourSample> Flat(double mean, double p95) =>
        Enumerable.Range(0, Hours).Select(i => new CpuHourSample(Start.AddHours(i), 60, mean, p95)).ToList();

    private static JsonElement Section(CpuProjectionRequest request, PerfCastResizeRead read, int maxBytes = DarlingMcpHeadroomResizeSection.SectionBytes) =>
        JsonSerializer.SerializeToElement(DarlingMcpHeadroomResizeSection.Build(request, CpuHeadroomEngine.Project(request), read, maxBytes).Node, McpHelpers.JsonOptions);

    private static int Bytes(object node) => JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length;

    /// <summary>Batch requests per second by hour of the day, 10 to 125, with one 170/sec hour on day 16 so the load check offers up to 1.36x.</summary>
    private static double Load(DateTime hour) => hour == Start.AddDays(16).AddHours(23) ? 170.0 : 10.0 + 5.0 * hour.Hour;

    /// <summary>Mean CPU 14.8 + 0.4 x load and the 95th percentile 5.204 over it, so both move 0.4 points per batch request/sec: 70.004%
    /// at 1x for the 23:00 hour (load 125) and 85.004% at 1.3x.</summary>
    private static (List<CpuHourSample> Cpu, List<LoadHourSample> Load) LoadDrivenServer()
    {
        var hours = Enumerable.Range(0, Hours).Select(i => Start.AddHours(i)).ToList();
        return (
            hours.Select(h => new CpuHourSample(h, 60, 14.8 + 0.4 * Load(h), 14.8 + 0.4 * Load(h) + 5.204)).ToList(),
            hours.Select(h => new LoadHourSample(h, Load(h))).ToList());
    }

    [Fact]
    public void ACpuCountChange_GivesTwoSides_EachFromItsOwnHoursOnly()
    {
        /* 336 hours on 8 CPUs at 70%, then 16 CPUs at 35% from hour 336, counted on the hour, so hour 335 holds the change and is left
           out. Query hours: 1,000 s and 10,000 executions an hour on 8 CPUs, 1,100 s and 20,000 on 16, and 9,999 s in the change hour. */
        const int SwitchHour = 336;
        var cpu = Enumerable.Range(0, Hours).Select(i => i < SwitchHour - 1
            ? new CpuHourSample(Start.AddHours(i), 60, 60.0, 70.0)
            : i == SwitchHour - 1 ? new CpuHourSample(Start.AddHours(i), 60, 99.0, 99.0)
            : new CpuHourSample(Start.AddHours(i), 60, 30.0, 35.0)).ToList();
        var counts = Enumerable.Range(0, Hours).Select(i => new CpuCountSample(Start.AddHours(i), i < SwitchHour ? 8 : 16)).ToList();
        var queries = Enumerable.Range(0, Hours).Select(i => i < SwitchHour - 1
            ? new QueryStatsHour(Start.AddHours(i), 1000.0, 10000.0, 60.0)
            : i == SwitchHour - 1 ? new QueryStatsHour(Start.AddHours(i), 9999.0, 99999.0, 60.0)
            : new QueryStatsHour(Start.AddHours(i), 1100.0, 20000.0, 60.0)).ToList();

        var section = Section(ProjectionRequest(cpu, counts), Read(counts, queries));

        Assert.Equal(ResizeEngine.StateResizeMeasured, section.GetProperty("state").GetString());
        Assert.Equal(JsonValueKind.Null, section.GetProperty("gap").ValueKind);
        Assert.Equal(JsonValueKind.Null, section.GetProperty("today_gap").ValueKind);
        Assert.Equal(JsonValueKind.Null, section.GetProperty("gap_asked_at_multiplier").ValueKind);
        Assert.Equal(1, section.GetProperty("hours_left_out").GetProperty("cpu_count_change").GetInt32());
        var resize = section.GetProperty("resize");
        Assert.Equal("2026-11-16T00:00:00.0000000Z", resize.GetProperty("changed_at_utc").GetString());
        var before = resize.GetProperty("before");
        var after = resize.GetProperty("after");
        Assert.Equal(8, before.GetProperty("cpu_count").GetInt32());
        Assert.Equal("2026-11-02T00:00:00.0000000Z", before.GetProperty("window_start_utc").GetString());
        Assert.Equal("2026-11-15T23:00:00.0000000Z", before.GetProperty("window_end_utc").GetString());
        Assert.Equal(335, before.GetProperty("hours").GetInt32());
        Assert.Equal(70.0, before.GetProperty("sqlserver_cpu_p95_percent_of_box").GetDouble());
        Assert.Equal(60.0, before.GetProperty("sqlserver_cpu_mean_percent_of_box").GetDouble());
        Assert.Equal(10000.0, before.GetProperty("executions_per_hour").GetDouble());
        Assert.Equal(1000.0, before.GetProperty("query_cpu_seconds_per_hour").GetDouble());
        Assert.Equal(100.0, before.GetProperty("cpu_ms_per_execution").GetDouble());
        Assert.Equal(16, after.GetProperty("cpu_count").GetInt32());
        Assert.Equal("2026-11-16T00:00:00.0000000Z", after.GetProperty("window_start_utc").GetString());
        Assert.Equal("2026-11-30T00:00:00.0000000Z", after.GetProperty("window_end_utc").GetString());
        Assert.Equal(336, after.GetProperty("hours").GetInt32());
        Assert.Equal(35.0, after.GetProperty("sqlserver_cpu_p95_percent_of_box").GetDouble());
        Assert.Equal(30.0, after.GetProperty("sqlserver_cpu_mean_percent_of_box").GetDouble());
        Assert.Equal(20000.0, after.GetProperty("executions_per_hour").GetDouble());
        Assert.Equal(1100.0, after.GetProperty("query_cpu_seconds_per_hour").GetDouble());
        Assert.Equal(336 * 60.0, after.GetProperty("query_collected_minutes").GetDouble());
        Assert.Empty(resize.GetProperty("older_changes").EnumerateArray());
        Assert.Equal(0, resize.GetProperty("older_changes_left_off").GetInt32());
    }

    [Fact]
    public void NoResize_WithTheLoadCheckPassedAt13x_GivesTheCoresGapAt13x_LabeledABestCase()
    {
        var (cpu, load) = LoadDrivenServer();
        var counts = new List<CpuCountSample> { new(Start, 4) };

        var section = Section(ProjectionRequest(cpu, counts, multiplier: 1.3, load: load), Read(counts));

        Assert.Equal(ResizeEngine.StateCoresGap, section.GetProperty("state").GetString());
        Assert.Equal(1.3, section.GetProperty("gap_asked_at_multiplier").GetDouble());
        var gap = section.GetProperty("gap");
        Assert.Equal(1.3, gap.GetProperty("queries_multiplier").GetDouble());
        Assert.Equal(4, gap.GetProperty("today_cpu_count").GetInt32());
        Assert.Equal(85.0, gap.GetProperty("projected_peak_percent").GetDouble());
        Assert.Equal(5, gap.GetProperty("cores_needed").GetInt32());
        Assert.Equal(1, gap.GetProperty("gap_cores").GetInt32());
        Assert.True(gap.GetProperty("best_case").GetBoolean());
        Assert.Equal(JsonValueKind.Null, section.GetProperty("today_gap").ValueKind);
        Assert.Equal(JsonValueKind.Null, section.GetProperty("resize").ValueKind);
        Assert.Contains("At 1.3x queries, projected SQL Server CPU needs about 1 more core", section.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.Contains("This is a best case", section.GetProperty("sentence").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AFailedLoadCheckAt13x_IsCannotBeSized_WithTodaysGapAt1xBesideIt_NeverAsThe13xGap()
    {
        // No load hours, so the load check fails and the projection is at 1x: 100% of 8 CPUs needs 10 at today's queries.
        var counts = new List<CpuCountSample> { new(Start, 8) };

        var section = Section(ProjectionRequest(Flat(90.0, 100.0), counts, multiplier: 1.3), Read(counts));

        Assert.Equal(ResizeEngine.StateCannotBeSized, section.GetProperty("state").GetString());
        Assert.Equal(1.3, section.GetProperty("gap_asked_at_multiplier").GetDouble());
        Assert.Equal(JsonValueKind.Null, section.GetProperty("gap").ValueKind);
        var today = section.GetProperty("today_gap");
        Assert.Equal(1.0, today.GetProperty("queries_multiplier").GetDouble());
        Assert.Equal(10, today.GetProperty("cores_needed").GetInt32());
        Assert.Equal(2, today.GetProperty("gap_cores").GetInt32());
        Assert.True(today.GetProperty("best_case").GetBoolean());
        Assert.Contains("The capacity gap in cores at 1.3x queries cannot be sized from this data", section.GetProperty("sentence").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AMultiplierPastTheHighestLoadShown_KeepsTheAskedAndTheAppliedMultipliersApart()
    {
        // The load check offers up to 1.36x, so 2x asked is applied at the highest load shown: the gap is sized there, and 2x is what was asked.
        var (cpu, load) = LoadDrivenServer();
        var counts = new List<CpuCountSample> { new(Start, 4) };
        var request = ProjectionRequest(cpu, counts, multiplier: 2.0, load: load);
        var projection = CpuHeadroomEngine.Project(request);
        Assert.True(projection.Multiplier!.Passed);
        double applied = projection.QueriesMultiplierApplied;
        Assert.InRange(applied, 1.3, 1.5);

        var section = JsonSerializer.SerializeToElement(DarlingMcpHeadroomResizeSection.Build(request, projection, Read(counts)).Node, McpHelpers.JsonOptions);

        Assert.Equal(ResizeEngine.StateCoresGap, section.GetProperty("state").GetString());
        Assert.Equal(2.0, section.GetProperty("gap_asked_at_multiplier").GetDouble());
        Assert.Equal(applied, section.GetProperty("gap").GetProperty("queries_multiplier").GetDouble(), 2);
    }

    [Fact]
    public void AFailedLoadCheckAt1x_SizesTheGapItself()
    {
        var counts = new List<CpuCountSample> { new(Start, 8) };

        var section = Section(ProjectionRequest(Flat(90.0, 100.0), counts), Read(counts));

        Assert.Equal(ResizeEngine.StateCoresGap, section.GetProperty("state").GetString());
        Assert.Equal(1.0, section.GetProperty("gap_asked_at_multiplier").GetDouble());
        var gap = section.GetProperty("gap");
        Assert.Equal(1.0, gap.GetProperty("queries_multiplier").GetDouble());
        Assert.Equal(10, gap.GetProperty("cores_needed").GetInt32());
        Assert.Equal(2, gap.GetProperty("gap_cores").GetInt32());
        Assert.Equal(JsonValueKind.Null, section.GetProperty("today_gap").ValueKind);
    }

    [Theory]
    [InlineData(10.0, 20.0)]
    [InlineData(60.0, 75.0)]
    public void TheGapIsZero_WhenNoLimitIsReached_AndNeverBelowZero(double mean, double p95)
    {
        // A 20% peak needs 2 of 8 CPUs and a 75% peak 8: neither is sized as a shrink, and neither is a gap.
        var counts = new List<CpuCountSample> { new(Start, 8) };

        var section = Section(ProjectionRequest(Flat(mean, p95), counts), Read(counts));

        Assert.Equal(ResizeEngine.StateNoGap, section.GetProperty("state").GetString());
        var gap = section.GetProperty("gap");
        Assert.Equal(0, gap.GetProperty("gap_cores").GetInt32());
        Assert.Equal(8, gap.GetProperty("cores_needed").GetInt32());
    }

    [Fact]
    public void AQuietProjection_GivesTheSameResizeRequestAsALoudOne_AndStillCarriesTheSection()
    {
        // A flat 15% peak on 8 CPUs over 4 full weeks: the band stays under half the limit, so the live projection is quiet.
        var cpu = Flat(10.0, 15.0);
        var counts = new List<CpuCountSample> { new(Start, 8) };
        var read = Read(counts);
        var quietRequest = ProjectionRequest(cpu, counts, allowQuiet: true);
        var loudRequest = ProjectionRequest(cpu, counts, allowQuiet: false);
        var quiet = CpuHeadroomEngine.Project(quietRequest);
        var loud = CpuHeadroomEngine.Project(loudRequest);
        Assert.NotNull(quiet.Summary.QuietSentence);
        Assert.Empty(quiet.Hours);
        Assert.NotEmpty(loud.Hours);

        var fromQuiet = DarlingMcpHeadroomResize.BuildRequest(quietRequest, quiet, read);
        var fromLoud = DarlingMcpHeadroomResize.BuildRequest(loudRequest, loud, read);

        Assert.Equal(fromLoud.Hours, fromQuiet.Hours);
        Assert.Equal(fromLoud.CpuCounts, fromQuiet.CpuCounts);
        Assert.Equal(fromLoud, fromQuiet with { Hours = fromLoud.Hours, CpuCounts = fromLoud.CpuCounts });

        var section = JsonSerializer.SerializeToElement(DarlingMcpHeadroomResizeSection.Build(quietRequest, quiet, read).Node, McpHelpers.JsonOptions);
        Assert.Equal(ResizeEngine.StateNoGap, section.GetProperty("state").GetString());
        Assert.Equal(15.0, section.GetProperty("gap").GetProperty("projected_peak_percent").GetDouble());
    }

    [Fact]
    public void ManyOlderCountChanges_AreCutToTheSectionBytes_NewestKept_AndTheSentenceGivesTheirCountOnly()
    {
        // The count, sampled hourly, flips between 8 and 16 every 3 hours: the last hour of each run holds a change, so 224 runs of
        // counted hours give 222 older changes behind the newest.
        var cpu = Flat(30.0, 40.0);
        var counts = Enumerable.Range(0, Hours).Select(i => new CpuCountSample(Start.AddHours(i), i / 3 % 2 == 0 ? 8 : 16)).ToList();
        var request = ProjectionRequest(cpu, counts);
        var projection = CpuHeadroomEngine.Project(request);

        var whole = DarlingMcpHeadroomResizeSection.Build(request, projection, Read(counts), int.MaxValue);
        var cut = DarlingMcpHeadroomResizeSection.Build(request, projection, Read(counts));

        var result = Assert.IsType<ResizeResult>(cut.Result);
        int older = Assert.IsType<ResizeComparison>(result.Resize).OlderChanges.Count;
        Assert.Equal(222, older);
        Assert.True(Bytes(whole.Node) > DarlingMcpHeadroomResizeSection.SectionBytes, $"{Bytes(whole.Node)} bytes uncut");
        Assert.True(Bytes(cut.Node) <= DarlingMcpHeadroomResizeSection.SectionBytes, $"{Bytes(cut.Node)} bytes cut");

        var node = JsonSerializer.SerializeToElement(cut.Node, McpHelpers.JsonOptions);
        var resize = node.GetProperty("resize");
        var listed = resize.GetProperty("older_changes").EnumerateArray().ToList();
        Assert.Equal(older, listed.Count + resize.GetProperty("older_changes_left_off").GetInt32());
        Assert.True(resize.GetProperty("older_changes_left_off").GetInt32() > 0);
        // The newest are kept: the last listed is the change just before the compared one.
        var lastOlder = result.Resize!.OlderChanges[^1];
        Assert.Equal(lastOlder.ChangedAtUtc.ToString("o", System.Globalization.CultureInfo.InvariantCulture), listed[^1].GetProperty("changed_at_utc").GetString());
        string sentence = node.GetProperty("sentence").GetString()!;
        Assert.Contains("222 older CPU count changes are not compared: only the newest is.", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain(" by ", sentence[sentence.IndexOf("222 older", StringComparison.Ordinal)..], StringComparison.Ordinal);
        Assert.Contains("older_changes_left_off counts", resize.GetProperty("older_changes_note").GetString(), StringComparison.Ordinal);

        // With no room for any, none is listed and the note says so in plain words.
        var none = JsonSerializer.SerializeToElement(DarlingMcpHeadroomResizeSection.Fitted(result, cut.GapAskedAt, 0), McpHelpers.JsonOptions).GetProperty("resize");
        Assert.Empty(none.GetProperty("older_changes").EnumerateArray());
        Assert.Equal("The reply budget listed none of the 222 older CPU count changes, so older_changes_left_off counts 222 left off the list.",
            none.GetProperty("older_changes_note").GetString());
    }

    [Fact]
    public void OneOlderChangeUnderATightBudget_IsNeverCutToALargerNode()
    {
        // 8 CPUs, 16 from hour 224 and 8 again from hour 448: the newest change is compared, with one older change behind it.
        var cpu = Flat(30.0, 40.0);
        var counts = Enumerable.Range(0, Hours).Select(i => new CpuCountSample(Start.AddHours(i), i >= 224 && i < 448 ? 16 : 8)).ToList();
        var request = ProjectionRequest(cpu, counts);
        var whole = DarlingMcpHeadroomResizeSection.Build(request, CpuHeadroomEngine.Project(request), Read(counts), int.MaxValue);
        var result = Assert.IsType<ResizeResult>(whole.Result);
        Assert.Single(Assert.IsType<ResizeComparison>(result.Resize).OlderChanges);
        int wholeBytes = Bytes(whole.Node);

        // One byte under the whole node: the note that would replace the one change takes more bytes than the change, so the node stays whole.
        var tight = DarlingMcpHeadroomResizeSection.Fitted(result, whole.GapAskedAt, wholeBytes - 1);
        Assert.True(Bytes(tight) <= wholeBytes, $"{Bytes(tight)} bytes cut, {wholeBytes} bytes whole");
    }
}
