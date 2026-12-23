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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreShortOldWindowLiveTests;

namespace Darling.Tests;

/// <summary>
/// #13005: get_plan_force_precheck, a composed Query Store panel and resource use by tag keep their answer for a fixed old window raw has
/// dropped. Every window here ends before the table's <c>applied_through</c>, as on a server still being collected.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test works inside its own ScratchPostgres database. */
[Collection("gap-cache-serial")]
[Trait("Cost", "Slow")]
public sealed class QueryStoreOldWindowReadersLiveTests
{
    private const string Server = "qs-short-old-window";
    private const int SlowServerId = ServerId - 1;
    private const string SlowServer = "qs-slow-old-window";

    private static string Utc(DateTime at) => DateTime.SpecifyKind(at, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /* ---- get_plan_force_precheck --------------------------------------------------------------------------- */

    private static async Task<JsonElement> PrecheckAsync(Rig rig, long queryId, int hours, DateTime asOf, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpPlanForcePrecheckTools.GetPlanForcePrecheck(
            rig.Postgres, "qsA", queryId, queryId * 10, Server, hours_back: hours, as_of: Utc(asOf), cancellationToken: ct)).RootElement;

    private static long Executions(JsonElement answer) =>
        answer.GetProperty("shown").GetProperty("plans")[0].GetProperty("executions").GetInt64();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PlanForcePrecheck_KeepsItsAnswer_AfterRawDropsAnOldWindow(bool timescale)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: timescale);

        var before = await PrecheckAsync(rig, 1, 6, S.AddHours(6), ct);
        Assert.Equal(3, Executions(before));
        await DropDaySFromRawAsync(rig, ct);

        var after = await PrecheckAsync(rig, 1, 6, S.AddHours(6), ct);
        Assert.Equal(3, Executions(after));
        Assert.Equal(before.GetProperty("shown").GetRawText(), after.GetProperty("shown").GetRawText());
        Assert.Equal(before.GetProperty("verdict").GetString(), after.GetProperty("verdict").GetString());
    }

    /// <summary>The table keeps an interval's newest snapshot. One taken after as_of must not answer for it while raw holds the one as of then.</summary>
    [Fact]
    public async Task PlanForcePrecheck_AnswersAsOfTheEnd_ForAnIntervalCollectedAgainAfterIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 3, S.AddHours(25), ct, collectedAfterMinutes: 30, executions: 9);
        await DropDaySFromRawAsync(rig, ct);

        var asOf = S.AddHours(25).AddMinutes(15);
        Assert.Equal(3, Executions(await PrecheckAsync(rig, 3, 24, asOf, ct)));
        Assert.Equal(9, Executions(await PrecheckAsync(rig, 3, 24, asOf.AddMinutes(30), ct)));
    }

    [Fact]
    public async Task PlanForcePrecheck_ReadsRaw_ForARecentAsOf()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var at = await WriteRecentWithRawMarkedAsync(rig, ct);

        Assert.Equal(77, Executions(await PrecheckAsync(rig, 8, 24, at.AddHours(2), ct)));
    }

    /* ---- composed panels ----------------------------------------------------------------------------------- */

    private const string ByQuery = """{"source":"query_store_stats","measure":"qs_executions","aggregate":"sum","topN":10,"groupBy":["query_hash"],"viz":"table"}""";
    private const string ByServer = """{"source":"query_store_stats","measure":"qs_executions","aggregate":"sum","topN":10,"groupBy":["server"],"viz":"table"}""";
    private const string PerMinute = """{"source":"query_store_stats","ratio":"qs_total_cpu_us","timeBucket":"minute","viz":"line"}""";

    private static async Task<JsonArray> PanelAsync(Rig rig, string panel, DateTime start, DateTime end, CancellationToken ct, string? server = Server)
    {
        var body = new JsonObject { ["panel"] = JsonNode.Parse(panel), ["windowStart"] = Utc(start), ["windowEnd"] = Utc(end) };
        if (server is not null)
        {
            body["server"] = server;
        }

        var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(rig.Postgres, body, ct);
        Assert.True(outcome.Payload is not null, outcome.Error);
        return outcome.Payload!["rows"]!.AsArray();
    }

    [Theory]
    [InlineData(6, ByQuery, true)]
    [InlineData(18, ByQuery, true)]
    [InlineData(6, PerMinute, true)]
    [InlineData(6, ByQuery, false)]
    public async Task ComposedPanel_KeepsItsRows_AfterRawDropsAnOldRange(int hours, string panel, bool timescale)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: timescale);

        var before = await PanelAsync(rig, panel, S, S.AddHours(hours), ct);
        Assert.Equal(2, before.Count);
        await DropDaySFromRawAsync(rig, ct);

        var after = await PanelAsync(rig, panel, S, S.AddHours(hours), ct);
        Assert.Equal(before.ToJsonString(), after.ToJsonString());
    }

    [Theory]
    [InlineData(6)]
    [InlineData(18)]
    public async Task ComposedPanel_ReadsRaw_ForARecentRange(int hours)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var at = await WriteRecentWithRawMarkedAsync(rig, ct);

        Assert.Contains("77", Assert.Single(await PanelAsync(rig, ByServer, at.AddHours(-1), at.AddHours(hours - 1), ct))!.ToJsonString(), StringComparison.Ordinal);
    }

    /// <summary>An old range raw still reaches is answered by raw, whose snapshots as of the range's end are exact.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ComposedPanel_ReadsRaw_ForAnOldRangeRawStillHolds(bool timescale)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: timescale);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET execution_count = 77 WHERE server_id = @server_id AND query_id = 1", null, ct);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET execution_count = 0 WHERE server_id = @server_id AND query_id = 2", null, ct);

        Assert.Contains("77", Assert.Single(await PanelAsync(rig, ByServer, S, S.AddHours(6), ct))!.ToJsonString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// One server's table is proven only from after the range. It has nothing to give, and it must not take the other server's rows with it.
    /// </summary>
    [Fact]
    public async Task ComposedPanelAndTags_KeepAServersRows_WhereAnothersTableStartsAfterTheRange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await AddSlowServerAsync(rig, ct);
        await DropDaySFromRawAsync(rig, ct);

        var alone = await PanelAsync(rig, ByServer, S, S.AddHours(6), ct);
        Assert.Single(alone);
        Assert.Equal(alone.ToJsonString(), (await PanelAsync(rig, ByServer, S, S.AddHours(6), ct, server: null)).ToJsonString());

        var tags = await DarlingQueryTagRollupReader.ReadQueryStoreAsync(rig.Postgres, [ServerId, SlowServerId], S, S.AddHours(6), null, ct);
        Assert.Equal([ServerId], tags.Allowed.Keys);
        Assert.Equal([SlowServerId], tags.Refused.Keys);
        Assert.Equal([ServerId], tags.Facts.Select(f => f.ServerId).Distinct());
    }

    /* ---- resource use by tag ------------------------------------------------------------------------------- */

    /// <summary>The section has no raw read behind it, so an old window is answered or it is unavailable, whatever raw holds.</summary>
    [Theory]
    [InlineData(6)]
    [InlineData(24)]
    public async Task ResourceUseByTag_AnswersAnOldWindow_BeforeAndAfterRawDropsIt(int hours)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await ExecAsync(rig, """
            WITH tag AS (INSERT INTO config.query_tags (name) VALUES ('old-window') RETURNING id)
            INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source)
            SELECT @server_id, 'hash', '0x00000001', id, 'hand_hash' FROM tag
            """, null, ct);
        async Task<string> ReadAsync()
        {
            var answer = JsonDocument.Parse(await DarlingMcpQueryTagRollupTools.GetResourceUseByTag(
                rig.Postgres, server_name: Server, hours_back: hours, as_of: Utc(S.AddHours(hours)), cancellationToken: ct)).RootElement;
            var section = answer.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "query_store");
            Assert.Equal("ok", section.GetProperty("status").GetString());
            Assert.Contains("old-window", section.GetRawText(), StringComparison.Ordinal);
            return section.GetRawText();
        }

        var before = await ReadAsync();
        await DropDaySFromRawAsync(rig, ct);

        Assert.Equal(before, await ReadAsync());
    }

    [Fact]
    public async Task ResourceUseByTag_LeavesOutAShortRecentWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var at = await WriteRecentWithRawMarkedAsync(rig, ct);

        var read = await DarlingQueryTagRollupReader.ReadQueryStoreAsync(rig.Postgres, [ServerId], at.AddHours(-2), at.AddHours(2), null, ct);
        Assert.Equal([ServerId], read.Refused.Keys);
        Assert.Empty(read.Facts);
    }

    /* ---- the seed ------------------------------------------------------------------------------------------ */

    /// <summary>Query 8 a day back, with 77 runs in raw and 3 in the table, so its answer names the source that gave it. A later interval keeps
    /// the window's end before the table's applied point.</summary>
    private static async Task<DateTime> WriteRecentWithRawMarkedAsync(Rig rig, CancellationToken ct)
    {
        var at = S.AddDays(5).AddHours(1);
        await WriteAsync(rig, 8, at, ct);
        await WriteAsync(rig, 9, S.AddDays(5).AddHours(20), ct);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET execution_count = 77 WHERE server_id = @server_id AND query_id = 8", null, ct);
        return at;
    }

    /// <summary>A second server with the first one's rows, collected every 61 minutes, so its table is proven only from raw's floor on.</summary>
    private static async Task AddSlowServerAsync(Rig rig, CancellationToken ct)
    {
        foreach (var table in new[] { "collect.query_store_stats", "collect.query_store_interval_wide", "collect.query_store_interval_wide_coverage", "collect.collection_log" })
        {
            await ExecAsync(rig, $$"""
                INSERT INTO {{table}}
                SELECT (jsonb_populate_record(t, '{"server_id": {{SlowServerId}}, "server_name": "{{SlowServer}}"}')).*
                FROM {{table}} AS t WHERE t.server_id = @server_id
                """, null, ct);
        }

        await ExecAsync(rig, $"""
            INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
            VALUES ({SlowServerId}, '{SlowServer}', '{SlowServer}', TRUE, 16, now(), now())
            """, null, ct);
        await ExecAsync(rig, $"INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES ({SlowServerId}, 'query_store', 61)", null, ct);
    }
}
