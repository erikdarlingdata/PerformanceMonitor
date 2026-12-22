/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch TimescaleDB database, because it materialises continuous aggregates. */

/// <summary>
/// <c>get_resource_use_by_tag</c> (#5983) on a TimescaleDB store, where the plan-cache and procedures sections route by retention
/// tier: what each says about how far back it reached, and the two hourly statements read by column name.
/// </summary>
public sealed class QueryTagRollupRoutingLiveTests
{
    private const int ServerId = -598301;
    private const string ServerName = "a5983-tag-routing";
    private const int ServerTwoId = -598302;
    private const string ServerTwoName = "a5983-tag-routing-two";

    /* A window far in the past: Hourly tier by age, whatever the clock says. Aligned to the hour so no partial-hour edge muddies the pin. */
    private static readonly DateTime WindowEnd = new(2026, 1, 5, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime At = WindowEnd.AddHours(-10).AddMinutes(30);

    private static Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object?[] args) =>
        DarlingMcpTestData.ExecAsync(connection, ct, sql, args);

    private static async Task TagAsync(NpgsqlConnection connection, CancellationToken ct, string name, string kind, string key)
    {
        await ExecAsync(connection, ct, "INSERT INTO config.query_tags (name) VALUES ($1)", name);
        await ExecAsync(connection, ct,
            "INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source) SELECT $1, $2, $3, id, 'hand_hash' FROM config.query_tags WHERE name = $4",
            ServerId, kind, key, name);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, CancellationToken ct, string view, DateTime from, DateTime to)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static JsonElement Section(JsonDocument doc, string name)
    {
        foreach (var s in doc.RootElement.GetProperty("sections").EnumerateArray())
        {
            if (s.GetProperty("section").GetString() == name)
            {
                return s;
            }
        }

        throw new InvalidOperationException("no section " + name);
    }

    /// <summary>A 168-hour ask on a store whose raw tier keeps four days and whose io rollup holds nothing: both stats sections fall to raw
    /// over a window raw does not hold, and each says how far it reached (the raw floor), not the 7 days that were asked.</summary>
    [Fact]
    public Task ASevenDayAsk_FallingToRaw_NamesTheRawFloor_PerSection() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var floor = DarlingMcpTestData.TruncateToSeconds(now.AddDays(-4));
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, floor, "QFLOOR", 1_000, 1_000, 7, 1);
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, now.AddHours(-2), "QNEW", 1_000, 1_000, 7, 1);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, floor, "PFLOOR", 1_000, 1_000, 7, 1);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, now.AddHours(-2), "PNEW", 1_000, 1_000, 7, 1);
            /* The interval-honest hourly view is refreshed so the retention tier for a 7-day window is Hourly; the io rollup is left empty,
               so the io route is unavailable and the section reads raw. */
            await RefreshAsync(connection, ct, TimescaleSupport.QueryStatsIntervalHourlyView, now.AddDays(-5), now.AddHours(1));
            await RefreshAsync(connection, ct, TimescaleSupport.ProcedureStatsIntervalHourlyView, now.AddDays(-5), now.AddHours(1));

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var doc = JsonDocument.Parse(
                await DarlingMcpQueryTagRollupTools.GetResourceUseByTagCore(source, ServerName, 168, null, 25, null, null, ct));

            foreach (var name in new[] { "plan_cache", "procedures" })
            {
                var section = Section(doc, name);
                Assert.Equal("raw", section.GetProperty("tier").GetString());
                Assert.True(section.GetProperty("window_truncated").GetBoolean(), name + " reached back 4 days of the 7 asked");
                Assert.Equal(
                    McpHelpers.FormatEffectiveStart(floor), section.GetProperty("effective_start").GetString());
                Assert.False(string.IsNullOrEmpty(section.GetProperty("truncation_note").GetString()));
            }
        });

    /// <summary>A window the hourly rollup serves: the section's window_end is the served end (the materialisation ceiling), not the end asked.</summary>
    [Fact]
    public Task AnHourlyServedWindow_ReportsTheMaterialisationCeiling_AsItsWindowEnd() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, At, "QHOUR", 4_000_000, 6_000_000, 11, 3);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, At, "PHOUR", 4_000_000, 6_000_000, 11, 3);
            /* Materialised only to three hours before the end asked, so the ceiling is an edge. */
            var through = WindowEnd.AddHours(-3);
            foreach (var view in new[]
                     {
                         TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
                         TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
                     })
            {
                await RefreshAsync(connection, ct, view, WindowEnd.AddHours(-30), through);
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
            var planCeiling = coverage.HourlyEndCeiling(TimescaleSupport.QueryStatsIoHourlyView, WindowEnd.AddHours(-24));
            var procCeiling = coverage.HourlyEndCeiling(TimescaleSupport.ProcedureStatsIoHourlyView, WindowEnd.AddHours(-24));
            Assert.True(planCeiling is not null && planCeiling < WindowEnd, "the seed must leave the ceiling before the end asked");

            await using var fresh = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRollupTools.GetResourceUseByTagCore(
                fresh, ServerName, 24, null, 25, WindowEnd.ToString("o", CultureInfo.InvariantCulture), null, ct));

            var plan = Section(doc, "plan_cache");
            var procedures = Section(doc, "procedures");
            Assert.Equal("hourly", plan.GetProperty("tier").GetString());
            Assert.Equal(McpHelpers.FormatEffectiveStart(planCeiling!.Value), plan.GetProperty("window_end").GetString());
            Assert.Equal("hourly", procedures.GetProperty("tier").GetString());
            Assert.Equal(McpHelpers.FormatEffectiveStart(procCeiling!.Value), procedures.GetProperty("window_end").GetString());
            Assert.Contains("materialized only to", plan.GetProperty("window_edges_note").GetString(), StringComparison.Ordinal);
            /* #6831: the same edges as fields, for the page's own words. */
            Assert.Equal(McpHelpers.FormatEffectiveStart(planCeiling!.Value), plan.GetProperty("materialized_to").GetString());
            Assert.True(plan.TryGetProperty("served_start", out _));
            Assert.True(plan.TryGetProperty("start_dropped_from", out _));
            Assert.False(plan.GetProperty("end_hour_counted_whole").GetBoolean());
        });

    /// <summary>#6794: seeds one plan-cache and one procedure row 30 hours back (so the io rollup's floor reaches a 24-hour window's start)
    /// and one each at <paramref name="recent"/>, then materializes both io rollups to one hour before now, as the refresh policy does
    /// (end_offset one hour). Returns the cpu_ms the recent rows carry.</summary>
    private static async Task<double> SeedRecentAsync(NpgsqlConnection connection, CancellationToken ct, DateTime now, DateTime recent)
    {
        await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, now.AddHours(-30), "QOLD", 1_000, 1_000, 7, 1);
        await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, recent, "QNEW", 4_000_000, 6_000_000, 11, 3);
        await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, now.AddHours(-30), "POLD", 1_000, 1_000, 7, 1);
        await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, recent, "PNEW", 4_000_000, 6_000_000, 11, 3);
        foreach (var view in new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await RefreshAsync(connection, ct, view, now.AddHours(-32), now.AddHours(-1));
        }

        return 4_000;
    }

    private static Task<string> FleetAsync(ScratchPostgres scratch, int hoursBack, CancellationToken ct) =>
        ReadAsync(scratch, null, hoursBack, ct);

    private static async Task<string> ReadAsync(ScratchPostgres scratch, string? server, int hoursBack, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await DarlingMcpQueryTagRollupTools.GetResourceUseByTagCore(source, server, hoursBack, null, 25, null, null, ct);
    }

    /// <summary>#6794: on a store with two servers a 24-hour window is inside raw retention, so a one-server read takes raw. A fleet read
    /// (no server) takes the hourly io rollup there, because raw would be every server's raw rows for the whole window, and says so with
    /// the hourly route's own words: tier hourly, the served window_end and the edges note. The figures are the rollup's, which equal raw's
    /// over the whole hours.</summary>
    [Fact]
    public Task AFleetRead_InsideRawRetention_TakesTheHourlyRollup_AndSaysSo_WhileOneServerKeepsRaw() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerTwoId, ServerTwoName, ct);
            var now = DateTime.UtcNow;
            var cpu = await SeedRecentAsync(connection, ct, now, now.AddHours(-3));

            using var fleet = JsonDocument.Parse(await FleetAsync(scratch, 24, ct));
            foreach (var name in new[] { "plan_cache", "procedures" })
            {
                var section = Section(fleet, name);
                Assert.Equal("hourly", section.GetProperty("tier").GetString());
                Assert.Contains("hourly rollup", section.GetProperty("source").GetString(), StringComparison.Ordinal);
                Assert.Equal(JsonValueKind.String, section.GetProperty("window_end").ValueKind);
                Assert.False(string.IsNullOrEmpty(section.GetProperty("window_edges_note").GetString()));
                Assert.Equal(cpu, section.GetProperty("fleet_total").GetProperty("cpu_ms").GetDouble());
            }

            using var one = JsonDocument.Parse(await ReadAsync(scratch, ServerName, 24, ct));
            foreach (var name in new[] { "plan_cache", "procedures" })
            {
                var section = Section(one, name);
                Assert.Equal("raw", section.GetProperty("tier").GetString());
                Assert.Equal(cpu, section.GetProperty("total").GetProperty("cpu_ms").GetDouble());
            }
        });

    /// <summary>#6794 review: a one-hour fleet window starts at or after the io rollup's materialization ceiling (the refresh policy stops
    /// one hour before now), so the hourly route would serve no bucket and answer "empty" for a window raw holds. The fleet read stays on
    /// raw there and returns the raw rows.</summary>
    [Fact]
    public Task AShortFleetRead_BelowTheRollupsCeiling_IsServedFromRaw_NotEmpty() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerTwoId, ServerTwoName, ct);
            var now = DateTime.UtcNow;
            var cpu = await SeedRecentAsync(connection, ct, now, now.AddMinutes(-20));

            using var fleet = JsonDocument.Parse(await FleetAsync(scratch, 1, ct));
            foreach (var name in new[] { "plan_cache", "procedures" })
            {
                var section = Section(fleet, name);
                Assert.Equal("raw", section.GetProperty("tier").GetString());
                Assert.Equal("ok", section.GetProperty("status").GetString());
                Assert.Equal(cpu, section.GetProperty("fleet_total").GetProperty("cpu_ms").GetDouble());
            }
        });

    /// <summary>#7240: the io rollups' floors are cached from a probe made while the rollups were 20 hours behind, then the refresh policy
    /// catches up to one hour before now. The next fleet read of 24 hours takes the hourly rollup for both sections, because the probe reads
    /// the ceiling fresh instead of serving the one cached with the floor. With the old ceiling the rollup served 4 of the 24 hours and both
    /// sections read every server's raw rows.</summary>
    [Fact]
    public Task AFleetRead_AfterTheRollupCaughtUp_UsesTheFreshCeiling_NotTheOneCachedWithTheFloor() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerTwoId, ServerTwoName, ct);
            var now = DateTime.UtcNow;
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, now.AddHours(-30), "QOLD", 1_000, 1_000, 7, 1);
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, now.AddHours(-3), "QNEW", 4_000_000, 6_000_000, 11, 3);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, now.AddHours(-30), "POLD", 1_000, 1_000, 7, 1);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, now.AddHours(-3), "PNEW", 4_000_000, 6_000_000, 11, 3);
            var views = new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView };
            foreach (var view in views)
            {
                await RefreshAsync(connection, ct, view, now.AddHours(-32), now.AddHours(-20));
            }

            /* The floors are measured now, with the ceiling about 20 hours back. */
            await using (var warm = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                var availability = await TimescaleSupport.DetectRollupsAsync(warm, ct);
                var stale = await TimescaleSupport.DetectRollupCoverageAsync(warm, availability, now, ct);
                await TimescaleSupport.RollupFloorDrainFor(warm);
                foreach (var view in views)
                {
                    Assert.True(stale.CeilingOf(view) < now.AddHours(-19), "the first probe must see the rollup 20 hours behind");
                }
            }

            foreach (var view in views)
            {
                await RefreshAsync(connection, ct, view, now.AddHours(-32), now.AddHours(-1));
            }

            using var fleet = JsonDocument.Parse(await FleetAsync(scratch, 24, ct));
            foreach (var name in new[] { "plan_cache", "procedures" })
            {
                var section = Section(fleet, name);
                Assert.Equal("hourly", section.GetProperty("tier").GetString());
                Assert.Equal(4_000, section.GetProperty("fleet_total").GetProperty("cpu_ms").GetDouble());
            }
        });

    /// <summary>#6794 review: the io rollup's floor is inside the window (it was built or backfilled late) and reaches further back than raw's
    /// oldest row, so the route table answers Io through its partial branch. The fleet read still keeps raw, as the Viewer does, because the
    /// hourly answer would leave out the window's first hours and the section would not name the floor.</summary>
    [Fact]
    public Task AFleetRead_WhoseIoFloorIsInsideTheWindow_KeepsRaw() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerTwoId, ServerTwoName, ct);
            var now = DateTime.UtcNow;
            var early = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc).AddHours(-5).AddMinutes(30);
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, early, "QEARLY", 1_000, 1_000, 7, 1);
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, now.AddHours(-3), "QNEW", 4_000_000, 6_000_000, 11, 3);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, early, "PEARLY", 1_000, 1_000, 7, 1);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, now.AddHours(-3), "PNEW", 4_000_000, 6_000_000, 11, 3);
            foreach (var view in new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await RefreshAsync(connection, ct, view, now.AddHours(-8), now.AddHours(-1));
            }

            using var fleet = JsonDocument.Parse(await FleetAsync(scratch, 24, ct));
            foreach (var name in new[] { "plan_cache", "procedures" })
            {
                Assert.Equal("raw", Section(fleet, name).GetProperty("tier").GetString());
            }
        });

    /// <summary>#6794 review: on a store with one registered server, the read with no server named reads that one server, so it keeps raw
    /// inside retention as a one-server read does: exact to the minute at both edges, and cheap.</summary>
    [Fact]
    public Task AOneServerStore_ReadWithNoServerNamed_KeepsRaw() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var cpu = await SeedRecentAsync(connection, ct, now, now.AddHours(-3));

            using var fleet = JsonDocument.Parse(await FleetAsync(scratch, 24, ct));
            foreach (var name in new[] { "plan_cache", "procedures" })
            {
                var section = Section(fleet, name);
                Assert.Equal("raw", section.GetProperty("tier").GetString());
                Assert.Equal(cpu, section.GetProperty("fleet_total").GetProperty("cpu_ms").GetDouble());
            }
        });

    /// <summary>#6794 review, the Viewer's "Resource use by tag" view on the same three windows. It calls the same rule
    /// (<see cref="QueryTagFleetRoute.ReadsHourlyInsideRaw"/>): two servers over 24 hours read the hourly rollup and say so in Notes, two
    /// servers over one hour read raw and return the raw rows, and a one-server store over 24 hours reads raw.</summary>
    [Theory]
    [InlineData(2, 24, 180, true)]
    [InlineData(2, 1, 20, false)]
    [InlineData(1, 24, 180, false)]
    public Task TheViewersTagView_RoutesByTheSameRule(int servers, int hours, int recentMinutesAgo, bool hourly) =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var ids = servers == 2 ? new[] { ServerId, ServerTwoId } : new[] { ServerId };
            if (servers == 2)
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, ServerTwoId, ServerTwoName, ct);
            }

            var now = DateTime.UtcNow;
            var cpu = await SeedRecentAsync(connection, ct, now, now.AddMinutes(-recentMinutesAgo));

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var data = await viewer.GetQueryTagRollupDataAsync(ids, now.AddHours(-hours), now, ct);
            foreach (var name in new[] { QueryTagRollupSection.PlanCache.Name, QueryTagRollupSection.Procedures.Name })
            {
                var note = data.Notes.TryGetValue(name, out var n) ? n : "";
                Assert.Equal(hourly, note.StartsWith("Read from the hourly rollup", StringComparison.Ordinal));
                /* The facts carry the statement's own unit (microseconds); the view scales them to ms when it renders. */
                Assert.Equal(cpu * 1000, data.Sections[name].Sum(f => f.Values[0]));
            }

            /* The tables the view draws: in the all-servers view every one of them, each server's and the total, carries the note. */
            var scope = ids.Select(id => (id, id == ServerId ? ServerName : ServerTwoName)).ToList();
            var result = QueryTagUsageView.Build(data, scope, allServers: true, tagFilter: null);
            foreach (var name in new[] { QueryTagRollupSection.PlanCache.Name, QueryTagRollupSection.Procedures.Name })
            {
                var tables = result.Tables.Where(t => t.Section == name).ToList();
                Assert.Equal(ids.Length + 1, tables.Count);
                Assert.All(tables, t => Assert.Equal(hourly, t.Note?.StartsWith("Read from the hourly rollup", StringComparison.Ordinal) == true));
            }
        });

    /// <summary>The io hourly statement for the plan cache reads its measures by name: five different figures land on five different measures.</summary>
    [Fact]
    public Task ThePlanCacheHourlyStatement_ReadsEachMeasureByName() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await TagAsync(connection, ct, "A", "hash", TopRankingLiveTests.QueryHash("QHOUR"));
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, At, "QHOUR", 4_000_000, 6_000_000, 11, 3);
            await RefreshAsync(connection, ct, TimescaleSupport.QueryStatsIoHourlyView, WindowEnd.AddHours(-30), WindowEnd);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var facts = await DarlingQueryTagRollupReader.ReadFactsAsync(
                source, QueryTagRollupSql.PlanCacheHourlySql, QueryTagRollupSection.PlanCache, [ServerId], WindowEnd.AddHours(-24), WindowEnd, null, ct);
            var fact = Assert.Single(facts);
            Assert.NotNull(fact.TagId);
            Assert.Equal(new double[] { 4_000_000, 6_000_000, 11, 0, 3 }, fact.Values);
        });

    /// <summary>The io hourly statement for procedures, as above.</summary>
    [Fact]
    public Task TheProceduresHourlyStatement_ReadsEachMeasureByName() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await TagAsync(connection, ct, "A", "object", TopRankingLiveTests.Db + ".dbo." + TopRankingLiveTests.ProcName("PHOUR"));
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, At, "PHOUR", 4_000_000, 6_000_000, 11, 3);
            await RefreshAsync(connection, ct, TimescaleSupport.ProcedureStatsIoHourlyView, WindowEnd.AddHours(-30), WindowEnd);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var facts = await DarlingQueryTagRollupReader.ReadFactsAsync(
                source, QueryTagRollupSql.ProceduresHourlySql, QueryTagRollupSection.Procedures, [ServerId], WindowEnd.AddHours(-24), WindowEnd, null, ct);
            var fact = Assert.Single(facts);
            Assert.NotNull(fact.TagId);
            Assert.Equal(new double[] { 4_000_000, 6_000_000, 11, 0, 3 }, fact.Values);
        });

    /* #11982: the raw window is (start, end] on collection_time and a bucket is [hour, hour + 1), so the rows that decide the routed totals sit on
       the window's edges. Each test seeds one row on every edge it needs, tagged and untagged, for the plan cache and for procedures. */
    private static DateTime ThisHour()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
    }

    /// <summary>Plants one tagged and one untagged group of each source at <paramref name="at"/>, with figures no other row shares.</summary>
    private static async Task PlantPairAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, int n)
    {
        foreach (var kind in new[] { "TAG", "UNT" })
        {
            await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", serverId, serverName, at, "Q" + kind, 1_000 * n, 2_000 * n, 3 * n, n);
            await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", serverId, serverName, at, "P" + kind, 1_000 * n, 2_000 * n, 3 * n, n);
        }
    }

    private static async Task TagTheTaggedGroupsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await TagAsync(connection, ct, "QT", "hash", TopRankingLiveTests.QueryHash("QTAG"));
        await TagAsync(connection, ct, "PT", "object", TopRankingLiveTests.Db + ".dbo." + TopRankingLiveTests.ProcName("PTAG"));
    }

    private static string Shape(System.Collections.Generic.IEnumerable<QueryTagRollupFact> facts) =>
        string.Join("|", facts.OrderBy(f => f.ServerId).ThenBy(f => f.TagId ?? int.MinValue)
            .Select(f => $"{f.ServerId}/{f.TagId?.ToString(CultureInfo.InvariantCulture) ?? "-"}/" + string.Join(",", f.Values.Select(v => v.ToString("R", CultureInfo.InvariantCulture)))));

    private static async Task<(RollupCoverage Coverage, NpgsqlDataSource Source)> CoverageAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, TimescaleSupport.QueryTagFloorViews, ct);
        return (coverage, source);
    }

    /// <summary>The routed read of each stats section against the raw statement, for the same window and servers. Returns the routed shapes.</summary>
    private static async Task AssertRoutedEqualsRawAsync(
        NpgsqlDataSource source, RollupCoverage coverage, int[] servers, DateTime start, DateTime end, CancellationToken ct)
    {
        foreach (var (section, view, raw, mid) in new[]
                 {
                     (QueryTagRollupSection.PlanCache, TimescaleSupport.QueryStatsIoHourlyView, QueryTagRollupSql.PlanCacheRawSql, QueryTagRollupSql.PlanCacheMidSql),
                     (QueryTagRollupSection.Procedures, TimescaleSupport.ProcedureStatsIoHourlyView, QueryTagRollupSql.ProceduresRawSql, QueryTagRollupSql.ProceduresMidSql),
                 })
        {
            var expected = await DarlingQueryTagRollupReader.ReadFactsAsync(source, raw, section, servers, start, end, null, ct);
            var routed = await DarlingQueryTagRollupReader.ReadRawOrMidFactsAsync(source, coverage, view, raw, mid, section, servers, start, end, ct);
            Assert.Contains(expected, f => f.TagId is null);
            Assert.Contains(expected, f => f.TagId is not null);
            Assert.Equal(Shape(expected), Shape(routed));
        }
    }

    /// <summary>#11982: a window whose first and last hours are partial, with a collection on every edge: at the start (raw leaves it out),
    /// just after it, inside the whole hours, at the last whole hour's end (the raw tail owns it), after it, and at the window's end (raw counts
    /// it). The routed totals equal the raw totals for the tagged and the untagged rows of both sections, so each edge is its own arm with
    /// its own bound.</summary>
    [Fact]
    public Task TheRoutedTotals_EqualTheRawTotals_ForAWindowWithBothEdgesPartial() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var t = ThisHour();
            var start = t.AddHours(-6).AddMinutes(20);
            var end = t.AddMinutes(-30);
            await TagTheTaggedGroupsAsync(connection, ct);
            var n = 0;
            foreach (var at in new[]
                     {
                         start.AddHours(-1), start, start.AddMinutes(10), t.AddHours(-5).AddMinutes(30), t.AddHours(-3).AddMinutes(15),
                         t.AddHours(-1), t.AddHours(-1).AddMinutes(10), end, end.AddMinutes(10),
                     })
            {
                await PlantPairAsync(connection, ct, ServerId, ServerName, at, ++n);
            }

            foreach (var view in new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await RefreshAsync(connection, ct, view, t.AddHours(-12), t);
            }

            var (coverage, source) = await CoverageAsync(scratch, ct);
            await using (source)
            {
                Assert.NotNull(QueryTagRollupIoMid.Plan(coverage, TimescaleSupport.QueryStatsIoHourlyView, start, end));
                Assert.NotNull(QueryTagRollupIoMid.Plan(coverage, TimescaleSupport.ProcedureStatsIoHourlyView, start, end));
                await AssertRoutedEqualsRawAsync(source, coverage, [ServerId], start, end, ct);
            }
        });

    /// <summary>#11982: an hour inside the window that raw holds rows for and the rollup lacks (a refresh that never ran over it) keeps the
    /// read on raw, so its rows are counted. The rollup alone reads less than raw there.</summary>
    [Fact]
    public Task AWindowWithAnHourNotBuilt_StaysRaw() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var t = ThisHour();
            var start = t.AddHours(-6).AddMinutes(20);
            var end = t.AddMinutes(-30);
            await TagTheTaggedGroupsAsync(connection, ct);
            var n = 0;
            foreach (var at in new[] { start.AddMinutes(10), t.AddHours(-4).AddMinutes(30), t.AddHours(-3).AddMinutes(15), t.AddHours(-2).AddMinutes(5) })
            {
                await PlantPairAsync(connection, ct, ServerId, ServerName, at, ++n);
            }

            foreach (var view in new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                /* The hour starting 4 hours back is left out: built before it and after it. */
                await RefreshAsync(connection, ct, view, t.AddHours(-12), t.AddHours(-4));
                await RefreshAsync(connection, ct, view, t.AddHours(-3), t);
            }

            var (coverage, source) = await CoverageAsync(scratch, ct);
            await using (source)
            {
                Assert.NotNull(QueryTagRollupIoMid.Plan(coverage, TimescaleSupport.QueryStatsIoHourlyView, start, end));
                var rollupOnly = await DarlingQueryTagRollupReader.ReadFactsAsync(
                    source, QueryTagRollupSql.PlanCacheHourlySql, QueryTagRollupSection.PlanCache, [ServerId], start.AddHours(1), end, null, ct);
                var raw = await DarlingQueryTagRollupReader.ReadFactsAsync(
                    source, QueryTagRollupSql.PlanCacheRawSql, QueryTagRollupSection.PlanCache, [ServerId], start.AddHours(1), end, null, ct);
                Assert.True(rollupOnly.Sum(f => f.Values[4]) < raw.Sum(f => f.Values[4]), "the seed must leave the hour out of the rollup");
                await AssertRoutedEqualsRawAsync(source, coverage, [ServerId], start, end, ct);
            }
        });

    /// <summary>#11982: a fleet call where one server's hours are built and the other's are not. The built server reads the rollup for the
    /// whole hours, the other reads raw, and the answer is the raw answer for both. The second server's rows are written after the refresh, so
    /// the rollup lacks them.</summary>
    [Fact]
    public Task AFleetCall_WithOneServerBuiltAndOneNot_ReadsEachItsOwnWay() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerTwoId, ServerTwoName, ct);
            var t = ThisHour();
            var start = t.AddHours(-6).AddMinutes(20);
            var end = t.AddMinutes(-30);
            await TagTheTaggedGroupsAsync(connection, ct);
            var n = 0;
            foreach (var at in new[] { start.AddMinutes(10), t.AddHours(-4).AddMinutes(30), t.AddHours(-1), end })
            {
                await PlantPairAsync(connection, ct, ServerId, ServerName, at, ++n);
            }

            foreach (var view in new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await RefreshAsync(connection, ct, view, t.AddHours(-12), t);
            }

            await PlantPairAsync(connection, ct, ServerTwoId, ServerTwoName, t.AddHours(-3).AddMinutes(10), ++n);
            await PlantPairAsync(connection, ct, ServerTwoId, ServerTwoName, t.AddHours(-1), ++n);

            var (coverage, source) = await CoverageAsync(scratch, ct);
            await using (source)
            {
                var rollupOnly = await DarlingQueryTagRollupReader.ReadFactsAsync(
                    source, QueryTagRollupSql.PlanCacheHourlySql, QueryTagRollupSection.PlanCache, [ServerTwoId], start.AddHours(1), end, null, ct);
                Assert.Empty(rollupOnly);
                await AssertRoutedEqualsRawAsync(source, coverage, [ServerId, ServerTwoId], start, end, ct);
            }
        });

    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live query-tag routing tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live query-tag routing tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        /* #8083: the roll-up reads no section on a store that defines no tag, so the store defines one. It maps nothing, so no test's rows change. */
        await ExecAsync(connection, ct, "INSERT INTO config.query_tags (name) VALUES ('fixture')");

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture);
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
