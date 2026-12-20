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
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #5562 (lane L4): the per-read reach the web picker reads. <see cref="WebReadReach"/> is the one table; these tests
/// pin that it covers every windowed web read (a census that fails when a read is added without a row), that the
/// catalog serves it as <c>max_hours</c> on the read's <c>hours</c> param, that only bucketed trends reach past
/// <see cref="McpHelpers.MaxHoursBack"/>, that the validator of each such read takes its ceiling from the table, and
/// that the <c>ValidateWindow</c> overload refuses (never clamps) beyond the ceiling it is handed.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class WebReadReachTests
{
    private static string[] WindowedReads() =>
        DarlingWebEndpoints.CatalogDescriptors
            .Where(kv => kv.Value.Params.Any(p => p.Name == "hours"))
            .Select(kv => kv.Key)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

    private static JsonObject HoursParam(JsonObject catalog, string read) =>
        catalog["reads"]!.AsArray()
            .Single(r => r!["name"]!.GetValue<string>() == read)!["params"]!.AsArray()
            .Single(p => p!["name"]!.GetValue<string>() == "hours")!.AsObject();

    /* ───────────── the census ───────────── */

    [Fact]
    public void EveryWindowedWebRead_HasARowInTheReachTable()
    {
        var missing = WindowedReads().Where(n => !WebReadReach.All.ContainsKey(n)).ToArray();
        Assert.True(
            missing.Length == 0,
            "These web reads take an hours param but have no row in WebReadReach.All (#5562: add the read's reach and main collector): "
            + string.Join(", ", missing));
    }

    [Fact]
    public void EveryRowInTheReachTable_NamesAWindowedWebRead()
    {
        var windowed = WindowedReads().ToHashSet(StringComparer.Ordinal);
        var orphans = WebReadReach.All.Keys.Where(n => !windowed.Contains(n)).OrderBy(n => n, StringComparer.Ordinal).ToArray();
        Assert.True(
            orphans.Length == 0,
            "These WebReadReach rows name no windowed web read (renamed or removed read, or a read with no hours param): "
            + string.Join(", ", orphans));
    }

    [Fact]
    public void EveryRow_NamesACollectorTheDefaultsKnow_OrNone()
    {
        foreach (var (read, reach) in WebReadReach.All)
        {
            if (reach.Collector is not null)
            {
                Assert.True(
                    CollectorScheduleDefaults.All.ContainsKey(reach.Collector),
                    $"{read} names collector '{reach.Collector}', which CollectorScheduleDefaults does not know.");
            }
        }
    }

    /* ───────────── what reaches past 168 hours ───────────── */

    [Fact]
    public void OnlyBucketedTrends_ReachPastTheDefault_AndNoneReachesPastTheirRollup()
    {
        foreach (var (read, reach) in WebReadReach.All)
        {
            if (reach.MaxHours > McpHelpers.MaxHoursBack)
            {
                /* Alert History is the one list that reaches past a week (ruling R8): its reach is the alert table's retention, capped by its row limit. */
                Assert.True(
                    reach.Shape == ReadShape.BucketedTrend || read == "get_alert_history",
                    $"{read} reaches {reach.MaxHours} h but is a {reach.Shape}; lists and rankings stay at {McpHelpers.MaxHoursBack}.");
                Assert.True(reach.MaxHours <= WebReadReach.RollupTrendHours, $"{read} reaches past the hourly rollup's 90 days.");
            }
            else
            {
                Assert.Equal(McpHelpers.MaxHoursBack, reach.MaxHours);
            }
        }

        Assert.Equal(
            new[]
            {
                "get_alert_history", "get_blocking_stats", "get_blocking_trend", "get_cpu_utilization", "get_deadlock_trend", "get_file_io_trend",
                "get_lock_wait_trend", "get_memory_trend", "get_perfmon_trend", "get_pg_checkpoint_trend", "get_pg_cpu_utilization", "get_pg_database_trend", "get_pg_io_trend", "get_pg_server_trend",
                "get_procedure_duration_trend", "get_query_duration_trend", "get_query_fleet_summary", "get_query_store_duration_trend", "get_query_trend", "get_tempdb_trend",
                "get_wait_trend",
            },
            WebReadReach.All.Where(kv => kv.Value.MaxHours > McpHelpers.MaxHoursBack).Select(kv => kv.Key).OrderBy(n => n, StringComparer.Ordinal).ToArray());
        Assert.Equal(2160, WebReadReach.RollupTrendHours);
        Assert.Equal(720, WebReadReach.RawTrendHours);
        Assert.Equal(2160, WebReadReach.AlertHistoryHours);

        /* #5574: get_perfmon_trend joined the raised set once its compressed data was re-grouped by counter (11.2 s to 1.3 s cold at 30 days); get_query_heatmap (raw query_stats, four days on a TimescaleDB store) stays at a week. */
        Assert.Equal(WebReadReach.RawTrendHours, WebReadReach.MaxHoursFor("get_perfmon_trend"));
        Assert.Equal(McpHelpers.MaxHoursBack, WebReadReach.MaxHoursFor("get_query_heatmap"));
    }

    /// <summary>
    /// Review r1 M1: a read's reach never exceeds its table's retention on EITHER store type. The test above checks the
    /// collector's default retention (plain PostgreSQL); a TimescaleDB store drops the three raw tiers at four days. A read of
    /// one of those raw tables (not a rollup-routed trend, whose reach is the rollup's) stays at <see cref="McpHelpers.MaxHoursBack"/>
    /// or less, and the four days is named so a change to it surfaces here.
    /// </summary>
    [Fact]
    public void NoRawTierTableRead_ReachesPastTheTimescaleRawRetention()
    {
        Assert.Equal("4 days", PerformanceMonitor.Darling.Storage.TimescaleSupport.RawRetentionInterval);
        var rawTierTables = PerformanceMonitor.Darling.Storage.TimescaleSupport.RawRelations.ToHashSet(StringComparer.Ordinal);
        foreach (var (read, reach) in WebReadReach.All)
        {
            if (reach.Collector is null || reach.MaxHours == WebReadReach.RollupTrendHours)
            {
                continue;
            }

            var table = CollectorCatalog.All.SingleOrDefault(c => c.Name == reach.Collector)?.TargetTable;
            if (table is not null && rawTierTables.Contains(table))
            {
                Assert.True(
                    reach.MaxHours <= McpHelpers.MaxHoursBack,
                    $"{read} reads raw {table}, which a TimescaleDB store drops after four days, but reaches {reach.MaxHours} h.");
            }
        }
    }

    /// <summary>
    /// Review r1 M6, as moved by r3: no MCP tool states a reach its <see cref="WebReadReach"/> row does not hold, so raising or
    /// lowering a row cannot leave a description stating the old ceiling. The number is not in the <c>hours_back</c> parameter's
    /// description (that line is in every <c>tools/list</c> answer, and <c>McpToolsListBudgetTests</c> holds it at "Hours of history.
    /// Default N."): a raised tool that has a reading guide states it there, as "hours_back reaches N", after its
    /// <c>&lt;&lt;GUIDE&gt;&gt;</c> marker (get_tool_guide serves it); a raised tool with no guide states none, because a guide would cost
    /// every <c>tools/list</c> answer a pointer sentence, and its refusal past the row names the ceiling. A tool that never capped
    /// (<c>ValidateUncappedWindow</c>) states no ceiling and is skipped.
    /// </summary>
    [Fact]
    public void EveryRaisedTool_StatesItsRowsNumberInTheGuideTail_NeverInTheHead_AndNoToolClaimsMoreThanItsRow()
    {
        var tools = typeof(WebReadReach).Assembly.GetTypes()
            .SelectMany(t => t.GetMethods(System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic))
            .Select(m => (Method: m, Attr: (ModelContextProtocol.Server.McpServerToolAttribute?)Attribute.GetCustomAttribute(m, typeof(ModelContextProtocol.Server.McpServerToolAttribute))))
            .Where(x => x.Attr?.Name is not null)
            .ToDictionary(x => x.Attr!.Name!, x => x.Method, StringComparer.Ordinal);
        var uncapped = new[] { "get_blocking_stats" };
        var raised = 0;
        var guided = 0;
        foreach (var (read, reach) in WebReadReach.All)
        {
            if (!tools.TryGetValue(read, out var method))
            {
                continue;
            }

            var hoursBack = method.GetParameters().SingleOrDefault(p => p.Name == "hours_back");
            var description = hoursBack is null ? null
                : ((System.ComponentModel.DescriptionAttribute?)Attribute.GetCustomAttribute(hoursBack, typeof(System.ComponentModel.DescriptionAttribute)))?.Description;
            if (description is null || Array.IndexOf(uncapped, read) >= 0)
            {
                continue;
            }

            var toolDescription = ((System.ComponentModel.DescriptionAttribute?)Attribute.GetCustomAttribute(method, typeof(System.ComponentModel.DescriptionAttribute)))?.Description ?? string.Empty;
            var marker = toolDescription.IndexOf(McpToolGuide.Marker, StringComparison.Ordinal);

            /* The head (the parameter line, and the tool's text before its marker) states no reach: it is in every tools/list answer. */
            var head = description + " " + (marker >= 0 ? toolDescription[..marker] : toolDescription);
            Assert.False(
                Regex.Matches(head, @"(?:up to|reaches) (?<n>\d+)").Any(m => int.Parse(m.Groups["n"].Value, System.Globalization.CultureInfo.InvariantCulture) > McpHelpers.MaxHoursBack),
                $"{read}: the tools/list head states a reach ('{description}'); move it after the tool's <<GUIDE>> marker.");

            var claim = marker >= 0 ? Regex.Match(toolDescription[marker..], @"hours_back reaches (?<n>\d+)") : Match.Empty;
            if (reach.MaxHours > McpHelpers.MaxHoursBack)
            {
                raised++;
                if (marker >= 0)
                {
                    guided++;
                    Assert.True(claim.Success && claim.Groups["n"].Value == reach.MaxHours.ToString(System.Globalization.CultureInfo.InvariantCulture),
                        $"{read}: its guide tail says '{(claim.Success ? claim.Value : "nothing")}' but its WebReadReach row holds {reach.MaxHours}.");
                }
            }
            else if (claim.Success)
            {
                Assert.True(int.Parse(claim.Groups["n"].Value, System.Globalization.CultureInfo.InvariantCulture) <= reach.MaxHours,
                    $"{read}: its guide tail says '{claim.Value}' but its WebReadReach row holds only {reach.MaxHours}.");
            }
        }

        Assert.True(raised >= 14, $"Only {raised} raised tools had an hours_back description to check; the reflection missed them.");
        Assert.True(guided >= 7, $"Only {guided} raised tools carry their reach in a guide tail.");
    }

    /// <summary>
    /// #5562 L4b, rule 4: a raw-table read never reaches past its table's retention. A read over a table that keeps
    /// less than 30 days (<c>waiting_tasks</c>, 7) stays at 168; the rollup-routed duration trends are the only reads whose
    /// reach is the rollup's, not the raw table's, so they are skipped here.
    /// </summary>
    [Fact]
    public void NoRawTableRead_ReachesPastItsCollectorsDefaultRetention()
    {
        foreach (var (read, reach) in WebReadReach.All)
        {
            if (reach.Collector is null || reach.MaxHours > WebReadReach.RawTrendHours)
            {
                continue;
            }

            Assert.True(
                CollectorScheduleDefaults.All[reach.Collector].RetentionDays * 24 >= reach.MaxHours,
                $"{read} reaches {reach.MaxHours} h but its collector {reach.Collector} keeps {CollectorScheduleDefaults.All[reach.Collector].RetentionDays} days.");
        }

        Assert.Equal(168, WebReadReach.MaxHoursFor("get_current_waits_trend"));
    }

    /// <summary>
    /// #5574: the perfmon re-group drain covers exactly what the 30-day perfmon trend reads. The trend is fast over a
    /// chunk only once that chunk is re-grouped by counter, so the drain's reach in days must be the trend's reach in
    /// hours divided by 24: raising one without the other would leave part of the window on the 11.2 s shape, or
    /// re-group chunks no read ever reaches.
    /// </summary>
    [Fact]
    public void ThePerfmonReGroupDrainsReach_IsThePerfmonTrendsReachInDays()
    {
        Assert.Equal(PerformanceMonitor.Darling.Storage.TimescaleSupport.PerfmonRegroupReachDays, WebReadReach.RawTrendHours / 24);
        Assert.Equal(PerformanceMonitor.Darling.Storage.TimescaleSupport.PerfmonRegroupReachDays, WebReadReach.MaxHoursFor("get_perfmon_trend") / 24);
    }

    /// <summary>
    /// #10007: the aggregate recompress covers exactly what the rollup trend reads reach (90 days): a chunk older than the oldest window any
    /// read asks for is never read, and a window that reaches past the drain would read chunks still in the old order.
    /// </summary>
    [Fact]
    public void TheAggregateRecompressReach_IsTheRollupTrendsReachInDays()
    {
        Assert.Equal(PerformanceMonitor.Darling.Storage.TimescaleSupport.AggregateRecompressReachDays, WebReadReach.RollupTrendHours / 24);
    }

    /// <summary>
    /// The validator of each opted-in read takes its ceiling from the table, and no other tool does: a row that says
    /// 2,160 with a validator still on the 168-hour overload would advertise a window the read then refuses, and a
    /// validator that opts in with no row would reach further than the picker was told.
    /// </summary>
    [Fact]
    public void EveryOptedInValidator_NamesAReadWhoseRowReachesPast168_AndEveryRowThatDoesIsOptedIn()
    {
        var serviceDir = PathTo("Darling", "PerformanceMonitor.Darling.Service");
        var optedIn = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var file in System.IO.Directory.EnumerateFiles(serviceDir, "*.cs", System.IO.SearchOption.AllDirectories))
        {
            if (file.EndsWith("WebReadReach.cs", StringComparison.Ordinal)
                || file.Contains($"{System.IO.Path.DirectorySeparatorChar}obj{System.IO.Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                || file.Contains($"{System.IO.Path.DirectorySeparatorChar}bin{System.IO.Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            {
                continue;
            }

            foreach (Match m in Regex.Matches(System.IO.File.ReadAllText(file), @"WebReadReach\.MaxHoursFor\(""(?<read>[a-z_0-9]+)""\)"))
            {
                var read = m.Groups["read"].Value;
                optedIn[read] = optedIn.GetValueOrDefault(read) + 1;
            }
        }

        /* A read the MCP deliberately never capped (ValidateUncappedWindow) keeps its validator: the table row only tells the page how far to offer. */
        var uncapped = new[] { "get_blocking_stats" };
        var dataTools = System.IO.File.ReadAllText(System.IO.Path.Combine(serviceDir, "Mcp", "DarlingMcpDataTools.cs"));
        foreach (var read in uncapped)
        {
            Assert.True(WebReadReach.All[read].MaxHours > McpHelpers.MaxHoursBack);
            Assert.DoesNotContain($"MaxHoursFor(\"{read}\")", dataTools);
            Assert.Matches($@"Name = ""{read}""[\s\S]*?ValidateUncappedWindow", dataTools);
            optedIn[read] = 1;
        }

        foreach (var read in optedIn.Keys)
        {
            Assert.True(
                WebReadReach.All.TryGetValue(read, out var reach) && reach.MaxHours > McpHelpers.MaxHoursBack,
                $"{read}'s validator takes its ceiling from the table, but its row does not reach past {McpHelpers.MaxHoursBack}.");
        }

        foreach (var (read, reach) in WebReadReach.All.Where(kv => kv.Value.MaxHours > McpHelpers.MaxHoursBack))
        {
            Assert.True(optedIn.GetValueOrDefault(read) == 1, $"{read} reaches {reach.MaxHours} h in the table but {optedIn.GetValueOrDefault(read)} validator(s) read that ceiling (want exactly one).");
        }
    }

    [Fact]
    public void MaxHoursFor_ThrowsForAReadWithNoRow_AndAnswersTheTableForOne()
    {
        Assert.Equal(2160, WebReadReach.MaxHoursFor("get_query_duration_trend"));
        Assert.Equal(168, WebReadReach.MaxHoursFor("get_top_queries_by_cpu"));
        Assert.Throws<InvalidOperationException>(() => WebReadReach.MaxHoursFor("get_no_such_read"));
    }

    /* ───────────── the catalog ───────────── */

    [Fact]
    public void Catalog_EveryHoursParam_CarriesMaxHoursFromTheTable()
    {
        var catalog = DarlingWebEndpoints.BuildCatalogNode();
        foreach (var read in WindowedReads())
        {
            var hours = HoursParam(catalog, read);
            var reach = WebReadReach.All[read];
            Assert.Equal(reach.MaxHours, hours["max_hours"]!.GetValue<int>());
            Assert.Equal(reach.Collector, hours["collector"]?.GetValue<string>());
            Assert.NotNull(hours["shape"]);
        }

        Assert.Equal(2160, HoursParam(catalog, "get_query_store_duration_trend")["max_hours"]!.GetValue<int>());
        Assert.Equal(720, HoursParam(catalog, "get_wait_trend")["max_hours"]!.GetValue<int>());
        Assert.Equal(720, HoursParam(catalog, "get_perfmon_trend")["max_hours"]!.GetValue<int>());
        Assert.Equal(168, HoursParam(catalog, "get_server_trend")["max_hours"]!.GetValue<int>());
        Assert.Equal(2160, HoursParam(catalog, "get_alert_history")["max_hours"]!.GetValue<int>());
        Assert.Equal("bucketed_trend", HoursParam(catalog, "get_wait_trend")["shape"]!.GetValue<string>());
        Assert.Equal("latest_snapshot", HoursParam(catalog, "get_active_queries")["shape"]!.GetValue<string>());
    }

    [Fact]
    public void Catalog_OnlyTheHoursParamCarriesReach()
    {
        var catalog = DarlingWebEndpoints.BuildCatalogNode();
        foreach (var read in catalog["reads"]!.AsArray())
        {
            foreach (var p in read!["params"]!.AsArray())
            {
                var isHours = p!["name"]!.GetValue<string>() == "hours";
                Assert.Equal(isHours, p.AsObject().ContainsKey("max_hours"));
            }
        }
    }

    [Fact]
    public void Catalog_CollectorInterval_IsTheShippedDefaultUntilTheStoreHoldsASchedule()
    {
        var plain = HoursParam(DarlingWebEndpoints.BuildCatalogNode(), "get_query_store_duration_trend");
        Assert.Equal("query_store", plain["collector"]!.GetValue<string>());
        Assert.Equal(5, plain["collector_interval_minutes"]!.GetValue<int>());
        Assert.Equal(5, plain["collector_default_interval_minutes"]!.GetValue<int>());

        var oneMinute = HoursParam(DarlingWebEndpoints.BuildCatalogNode(), "get_wait_trend");
        Assert.Equal(1, oneMinute["collector_interval_minutes"]!.GetValue<int>());

        var noCollector = HoursParam(DarlingWebEndpoints.BuildCatalogNode(), "get_analysis_findings");
        Assert.Null(noCollector["collector"]);
        Assert.Null(noCollector["collector_interval_minutes"]);
        Assert.Null(noCollector["collector_default_interval_minutes"]);
    }

    [Fact]
    public void Catalog_CollectorInterval_FollowsTheScheduleInForce_PerServerOverFleetOverDefault()
    {
        var schedules = new[]
        {
            new ScheduleOverride(null, "query_store", 15, null, null),
            new ScheduleOverride(7, "query_store", 30, null, null),
            new ScheduleOverride(7, "wait_stats", 2, null, null),
        };

        /* No server: the fleet-wide row, and only it. */
        var fleet = DarlingWebEndpoints.BuildCatalogNode(null, schedules);
        Assert.Equal(15, HoursParam(fleet, "get_query_store_duration_trend")["collector_interval_minutes"]!.GetValue<int>());
        Assert.Equal(1, HoursParam(fleet, "get_wait_trend")["collector_interval_minutes"]!.GetValue<int>());

        /* Server 7: its own row wins over the fleet's, a column it does not set falls through, the default stays visible. */
        var server = DarlingWebEndpoints.BuildCatalogNode(7, schedules);
        var qs = HoursParam(server, "get_query_store_duration_trend");
        Assert.Equal(30, qs["collector_interval_minutes"]!.GetValue<int>());
        Assert.Equal(5, qs["collector_default_interval_minutes"]!.GetValue<int>());
        Assert.Equal(2, HoursParam(server, "get_wait_trend")["collector_interval_minutes"]!.GetValue<int>());

        /* Another server sees the fleet's row, not server 7's. */
        Assert.Equal(15, HoursParam(DarlingWebEndpoints.BuildCatalogNode(8, schedules), "get_query_store_duration_trend")["collector_interval_minutes"]!.GetValue<int>());
    }

    /* ───────────── the McpHelpers overload ───────────── */

    [Fact]
    public void ValidateWindow_WithACeiling_AcceptsUpToItAndRefusesBeyondWithoutClamping()
    {
        Assert.Null(McpHelpers.ValidateWindow(2160, null, 2160, out _));
        Assert.Null(McpHelpers.ValidateWindow(1, null, 2160, out _));

        var over = McpHelpers.ValidateWindow(2161, null, 2160, out _);
        Assert.NotNull(over);
        var message = McpHelpers.ErrorMessageOf(over!);
        Assert.Contains("2161", message);
        Assert.Contains("maximum of 2160 hours (90 days)", message);

        var zero = McpHelpers.ErrorMessageOf(McpHelpers.ValidateWindow(0, null, 2160, out _)!);
        Assert.Contains("(1-2160)", zero);
    }

    [Fact]
    public void ValidateWindow_WithACeiling_ChecksTheSpanBeforeTheAnchor_AndStillResolvesAsOf()
    {
        var spanFirst = McpHelpers.ValidateWindow(3000, "not a date", 2160, out _);
        Assert.Contains("hours_back", spanFirst!);

        var anchorBad = McpHelpers.ValidateWindow(2000, "not a date", 2160, out _);
        Assert.NotNull(anchorBad);
        Assert.Contains("as_of", anchorBad!);

        var asOf = new DateTime(2026, 9, 1, 12, 0, 0, DateTimeKind.Utc);
        Assert.Null(McpHelpers.ValidateWindow(2000, asOf.ToString("o"), 2160, out var end));
        Assert.Equal(asOf, end);
    }

    [Fact]
    public void ValidateWindow_WithoutACeiling_StaysAt168_AndSaysTheSameWords()
    {
        Assert.Equal(168, McpHelpers.MaxHoursBack);
        Assert.Null(McpHelpers.ValidateWindow(168, null, out _));
        Assert.NotNull(McpHelpers.ValidateWindow(169, null, out _));
        Assert.Equal(McpHelpers.ValidateHoursBack(169), McpHelpers.ValidateHoursBack(169, 168));
        Assert.Equal(McpHelpers.ValidateWindow(169, null, out _), McpHelpers.ValidateWindow(169, null, 168, out _));
        Assert.Contains("exceeds maximum of 168 hours (7 days)", McpHelpers.ErrorMessageOf(McpHelpers.ValidateHoursBack(169)!));
        Assert.Contains("(1-168)", McpHelpers.ErrorMessageOf(McpHelpers.ValidateHoursBack(0)!));
    }

    [Fact]
    public void ACeilingThatIsNotWholeDays_IsSpelledInHours()
    {
        Assert.Contains("maximum of 100 hours. Use", McpHelpers.ErrorMessageOf(McpHelpers.ValidateHoursBack(101, 100)!));
    }

    /// <summary>
    /// #8550: a server's id is a hash of its name, and -1 is one of the ids it can be. A read with no server resolves from the
    /// fleet-wide schedule row and the shipped default, never from the row of a server whose id is -1, and that server's own
    /// read takes its own row.
    /// </summary>
    [Fact]
    public void AReadWithNoServer_ResolvesFromTheFleetRow_NotFromTheRowOfAServerWhoseIdIsMinusOne()
    {
        const string collector = "running_jobs";
        var shipped = CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes<ScheduleOverride>(collector, 7, null);
        Assert.NotNull(shipped);
        Assert.NotEqual(45, shipped);

        var serverRowOnly = new[] { new ScheduleOverride(-1, collector, 45, null, null) };
        Assert.Equal(45, WebReadReach.CollectorIntervalMinutes(collector, -1, serverRowOnly));
        Assert.Equal(shipped, WebReadReach.CollectorIntervalMinutes(collector, null, serverRowOnly));

        var both = new[] { new ScheduleOverride(null, collector, 20, null, null), new ScheduleOverride(-1, collector, 45, null, null) };
        Assert.Equal(45, WebReadReach.CollectorIntervalMinutes(collector, -1, both));
        Assert.Equal(20, WebReadReach.CollectorIntervalMinutes(collector, null, both));
    }
}
