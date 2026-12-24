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
    private const int HeldServerId = ServerId - 2;
    private const string HeldServer = "qs-held-old-window";

    private static string Utc(DateTime at) => DateTime.SpecifyKind(at, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /* ---- get_plan_force_precheck --------------------------------------------------------------------------- */

    private static async Task<JsonElement> PrecheckAsync(Rig rig, long queryId, int hours, DateTime asOf, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpPlanForcePrecheckTools.GetPlanForcePrecheck(
            rig.Postgres, "qsA", queryId, queryId * 10, Server, hours_back: hours, as_of: Utc(asOf), cancellationToken: ct)).RootElement;

    private static long Executions(JsonElement answer) =>
        answer.GetProperty("shown").GetProperty("plans")[0].GetProperty("executions").GetInt64();

    private static bool Forced(JsonElement answer) =>
        answer.GetProperty("shown").GetProperty("plans")[0].GetProperty("is_forced_plan").GetBoolean();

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

    /// <summary>Raw dropped the snapshot as of the end, so the later one answers. Its last run is after as_of, and its forced state is the later one.</summary>
    [Fact]
    public async Task PlanForcePrecheck_MarksARowCollectedAfterTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 4, S.AddHours(5), ct);
        await WriteAsync(rig, 4, S.AddHours(5), ct, collectedAfterMinutes: 90, executions: 9, lastRunAfterMinutes: 80, forced: true);
        var asOf = S.AddHours(5).AddMinutes(15);

        var before = await PrecheckAsync(rig, 4, 6, asOf, ct);
        Assert.Equal(3, Executions(before));
        Assert.Equal(6, before.GetProperty("shown").GetProperty("minutes_since_query_last_execution").GetDouble());
        Assert.False(Forced(before));
        Assert.DoesNotContain("plan_already_forced", Unknown(before));
        await DropDaySFromRawAsync(rig, ct);

        var after = await PrecheckAsync(rig, 4, 6, asOf, ct);
        Assert.Equal(9, Executions(after));
        Assert.Equal(JsonValueKind.Null, after.GetProperty("shown").GetProperty("minutes_since_query_last_execution").ValueKind);
        Assert.True(Forced(after));
        Assert.Equal("not_blocked", after.GetProperty("verdict").GetString());
        Assert.Contains("plan_already_forced", Unknown(after));

        /* The note says more than the figures' sentence: the plan's forced state is the later one too. */
        var note = after.GetProperty("truncation_note").GetString()!;
        Assert.StartsWith(DarlingMcpQueryStoreRegressionTools.AsOfAfterEndNote(1), note, StringComparison.Ordinal);
        Assert.NotEqual(DarlingMcpQueryStoreRegressionTools.AsOfAfterEndNote(1), note);
    }

    [Fact]
    public async Task PlanForcePrecheck_ReadsRaw_ForARecentAsOf()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var at = await WriteRecentWithRawMarkedAsync(rig, ct);

        Assert.Equal(77, Executions(await PrecheckAsync(rig, 8, 24, at.AddHours(2), ct)));
    }

    /// <summary>#13009: the plan was forced after as_of, so as of then nothing blocks the force.</summary>
    [Fact]
    public async Task PlanForcePrecheck_IgnoresAForceOfThePlanMadeAfterAsOf()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(5), ct);
        await AddPlanCorrectionAsync(rig, 5, S.AddHours(5), "Off", null, ct);
        await WriteAsync(rig, 5, S.AddHours(7), ct, intervalId: 501, forced: true);

        var before = await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct);
        Assert.Equal("not_blocked", before.GetProperty("verdict").GetString());
        Assert.Empty(Codes(before, "blockers"));
        Assert.Empty(Codes(before, "warnings"));

        var after = await PrecheckAsync(rig, 5, 6, S.AddHours(8), ct);
        Assert.Equal("plan_already_forced", Assert.Single(Codes(after, "blockers")));
    }

    /// <summary>#13009: the same with another plan of the query, which is a warning and not a blocker.</summary>
    [Fact]
    public async Task PlanForcePrecheck_IgnoresAForceOfAnotherPlanMadeAfterAsOf()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(5), ct);
        await AddPlanCorrectionAsync(rig, 5, S.AddHours(5), "Off", null, ct);
        await WriteAsync(rig, 5, S.AddHours(7), ct, intervalId: 501, forced: true);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET plan_id = 51 WHERE server_id = @server_id AND query_id = 5 AND collection_time > @at", S.AddHours(7), ct);

        Assert.Empty(Codes(await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct), "warnings"));
        Assert.Contains("already_forced", Codes(await PrecheckAsync(rig, 5, 6, S.AddHours(8), ct), "warnings"));
    }

    /// <summary>#13009: automatic plan correction was turned on, and took the plan up, after as_of.</summary>
    [Fact]
    public async Task PlanForcePrecheck_IgnoresPlanCorrectionStateCollectedAfterAsOf()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(5), ct);
        await AddPlanCorrectionAsync(rig, 5, S.AddHours(3), "Off", null, ct);
        await AddPlanCorrectionAsync(rig, 5, S.AddHours(7), "On", "Verifying", ct);

        /* The newest row as of then is three hours old, so the pass over the whole lookback finds it, not the probe of its last hour. */
        Assert.Empty(Codes(await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct), "warnings"));
        var after = Codes(await PrecheckAsync(rig, 5, 6, S.AddHours(8), ct), "warnings");
        Assert.Contains("apc_owns_it", after);
        Assert.Contains("apc_enabled_for_database", after);
    }

    /// <summary>#13009: raw no longer holds the state as of then. It is reported as not known, not read from a later force.</summary>
    [Fact]
    public async Task PlanForcePrecheck_SaysTheStateIsNotKnown_WhenRawDroppedIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(5), ct);
        await WriteAsync(rig, 5, S.AddHours(25), ct, intervalId: 501, forced: true);
        await DropDaySFromRawAsync(rig, ct);

        var answer = await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct);
        Assert.Equal("not_blocked", answer.GetProperty("verdict").GetString());
        Assert.Contains("state_unavailable", Codes(answer, "warnings"));
    }

    /// <summary>#13009: plan_correction outlives raw, so the state is not empty. The half that raw held is still reported as not known.</summary>
    [Fact]
    public async Task PlanForcePrecheck_SaysTheForcingStateIsNotKnown_WhenOnlyPlanCorrectionIsKept()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(5), ct);
        await AddPlanCorrectionAsync(rig, 5, S.AddHours(5), "Off", null, ct);
        Assert.DoesNotContain("forcing_state", Unknown(await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct)));
        await DropDaySFromRawAsync(rig, ct);

        var answer = await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct);
        Assert.DoesNotContain("state_unavailable", Codes(answer, "warnings"));
        Assert.Contains("forcing_state", Unknown(answer));
    }

    /// <summary>#13009: the plan's own row of the last day is what can say that a force of it failed. A plan that ran before that is reported as
    /// not known, also beside another forced plan, and also without as_of.</summary>
    [Fact]
    public async Task PlanForcePrecheck_SaysTheForcingStateIsNotKnown_WhenThePlanDidNotRunInTheLastDay()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(1), ct);
        await WriteAsync(rig, 5, S.AddHours(30), ct, intervalId: 501, forced: true);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET plan_id = 51 WHERE server_id = @server_id AND query_id = 5 AND collection_time > @at", S.AddHours(30), ct);
        var besideAnother = await PrecheckAsync(rig, 5, 48, S.AddHours(31), ct);
        Assert.Contains("already_forced", Codes(besideAnother, "warnings"));
        Assert.Contains("forcing_state", Unknown(besideAnother));

        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await WriteAsync(rig, 6, now.AddHours(-30), ct);
        await AddPlanCorrectionAsync(rig, 6, now.AddHours(-1), "Off", null, ct);
        var live = JsonDocument.Parse(await DarlingMcpPlanForcePrecheckTools.GetPlanForcePrecheck(
            rig.Postgres, "qsA", 6, 60, Server, hours_back: 48, cancellationToken: ct)).RootElement;
        Assert.Contains("forcing_state", Unknown(live));
    }

    /// <summary>#13009: a row kept from before as_of decides only while the later snapshot of the next interval agrees with it. When the two
    /// differ, the change can lie on either side of as_of.</summary>
    [Fact]
    public async Task PlanForcePrecheck_SaysTheForcedStateIsNotKnown_WhenTheLaterSnapshotDiffers()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        foreach (var (query, forcedThen, forcedLater) in new[] { (5L, false, true), (6L, true, false), (7L, true, true) })
        {
            await WriteAsync(rig, query, S.AddHours(3), ct, forced: forcedThen);
            await WriteAsync(rig, query, S.AddHours(5), ct, intervalId: query * 100 + 1, forced: forcedThen);
            await WriteAsync(rig, query, S.AddHours(5), ct, collectedAfterMinutes: 90, intervalId: query * 100 + 1, forced: forcedLater);
        }

        await DropDaySFromRawAsync(rig, ct);
        var asOf = S.AddHours(5).AddMinutes(15);

        foreach (var query in new[] { 5L, 6L })
        {
            var differs = await PrecheckAsync(rig, query, 6, asOf, ct);
            Assert.Equal("not_blocked", differs.GetProperty("verdict").GetString());
            Assert.Contains("plan_already_forced", Unknown(differs));
        }

        var agrees = await PrecheckAsync(rig, 7, 6, asOf, ct);
        Assert.Equal("plan_already_forced", Assert.Single(Codes(agrees, "blockers")));
        Assert.DoesNotContain("plan_already_forced", Unknown(agrees));
    }

    /// <summary>#13009: a call without as_of has no end, so a row stamped by a clock ahead of the caller's still answers.</summary>
    [Fact]
    public async Task PlanForcePrecheck_WithoutAsOf_ReadsTheNewestRow_WhicheverClockStampedIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await WriteAsync(rig, 5, now.AddHours(-2), ct);
        await WriteAsync(rig, 5, now.AddHours(-1), ct, collectedAfterMinutes: 120, intervalId: 501, forced: true);

        var answer = JsonDocument.Parse(await DarlingMcpPlanForcePrecheckTools.GetPlanForcePrecheck(
            rig.Postgres, "qsA", 5, 50, Server, cancellationToken: ct)).RootElement;
        Assert.Equal("plan_already_forced", Assert.Single(Codes(answer, "blockers")));
    }

    private static string[] Unknown(JsonElement answer) =>
        answer.GetProperty("unknown").EnumerateArray().Select(static u => u.GetProperty("check").GetString()!).ToArray();

    private static string[] Codes(JsonElement answer, string list) =>
        answer.GetProperty(list).EnumerateArray().Select(static f => f.GetProperty("code").GetString()!).ToArray();

    /// <summary>One plan_correction capture for the query's database: the enablement, and with <paramref name="state"/> a recommendation whose
    /// last good plan is the query's plan.</summary>
    private static Task AddPlanCorrectionAsync(Rig rig, long queryId, DateTime at, string enablement, string? state, CancellationToken ct) =>
        ExecAsync(rig, $"""
            INSERT INTO collect.plan_correction
                (collection_id, collection_time, server_id, server_name, database_name, force_last_good_plan_actual_state,
                 recommendation_name, recommendation_state, score, query_id, regressed_plan_id, last_good_plan_id)
            VALUES (1, @at, @server_id, '{Server}', 'qsA', '{enablement}',
                    {(state is null ? "NULL, NULL, NULL, NULL, NULL, NULL" : $"'PR_{queryId}', '{state}', 50, {queryId}, {queryId * 10 + 1}, {queryId * 10}")})
            """, at, ct);

    /* ---- composed panels ----------------------------------------------------------------------------------- */

    private const string ByQuery = """{"source":"query_store_stats","measure":"qs_executions","aggregate":"sum","topN":10,"groupBy":["query_hash"],"viz":"table"}""";
    private const string ByServer = """{"source":"query_store_stats","measure":"qs_executions","aggregate":"sum","topN":10,"groupBy":["server"],"viz":"table"}""";
    private const string PerMinute = """{"source":"query_store_stats","ratio":"qs_total_cpu_us","timeBucket":"minute","viz":"line"}""";

    private static async Task<JsonArray> PanelAsync(Rig rig, string panel, DateTime start, DateTime end, CancellationToken ct, string? server = Server) =>
        (await PayloadAsync(rig, panel, start, end, ct, server))["rows"]!.AsArray();

    private static async Task<JsonObject> PayloadAsync(Rig rig, string panel, DateTime start, DateTime end, CancellationToken ct, JsonNode? server)
    {
        var body = new JsonObject { ["panel"] = JsonNode.Parse(panel), ["windowStart"] = Utc(start), ["windowEnd"] = Utc(end) };
        if (server is not null)
        {
            body["server"] = server;
        }

        var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(rig.Postgres, body, ct);
        Assert.True(outcome.Payload is not null, outcome.Error);
        return outcome.Payload!;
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

    /// <summary>The table keeps an interval's newest snapshot, so one collected again after the range's end has no row in the range. The answer says so.</summary>
    [Fact]
    public async Task ComposedPanel_SaysTheLastIntervalCanBeMissing_WhereTheTableHasPassedTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 4, S.AddHours(5), ct);
        await WriteAsync(rig, 4, S.AddHours(5), ct, collectedAfterMinutes: 90, executions: 9);

        var before = await PayloadAsync(rig, ByQuery, S, S.AddHours(6), ct, Server);
        Assert.Equal(3, before["rows"]!.AsArray().Count);
        Assert.Null(before["query_store_last_interval_may_be_missing"]);
        await DropDaySFromRawAsync(rig, ct);

        var after = await PayloadAsync(rig, ByQuery, S, S.AddHours(6), ct, Server);
        Assert.Equal(2, after["rows"]!.AsArray().Count);
        Assert.True(after["query_store_last_interval_may_be_missing"]?.GetValue<bool>());
        Assert.NotNull(after["notice"]);
    }

    /// <summary>The average of a peak has no rollup form, so the panel reads the table on a store that has rollups. Nothing is missing from it: the
    /// table holds the range, and it was applied through the range's end only.</summary>
    [Fact]
    public async Task ComposedPanel_HasNoNotice_WhereTheTableHoldsTheWholeRange_OnAStoreWithRollups()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await DropDaySFromRawAsync(rig, ct);
        await SetAppliedThroughAsync(rig, S.AddHours(6), ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(rig.Connection, null, ct);
        var (rollups, _) = await ComposeStoreAvailability.GetRollupsAsync(rig.Postgres, ct);
        Assert.NotEqual(RollupAvailability.None, rollups);

        const string peak = """{"source":"query_store_stats","measure":"qs_max_duration_us","aggregate":"avg","topN":10,"groupBy":["server"],"viz":"table"}""";
        var answer = await PayloadAsync(rig, peak, S, S.AddHours(6), ct, Server);
        Assert.Single(answer["rows"]!.AsArray());
        Assert.Null(answer["query_store_last_interval_may_be_missing"]);
        Assert.Null(answer["notice"]);
    }

    /// <summary>The slow server's table is proven only from raw's floor, an hour after the range starts. The panel has lost that hour and says so.</summary>
    [Fact]
    public async Task ComposedPanel_SaysItsHistoryStartsLater_WhereTheTableMissesTheFirstHour()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await SetAppliedThroughAsync(rig, S.AddHours(29), ct);
        await AddSlowServerAsync(rig, ct);
        await DropDaySFromRawAsync(rig, ct);

        var whole = await PayloadAsync(rig, ByServer, S.AddHours(23), S.AddHours(29), ct, Server);
        Assert.Single(whole["rows"]!.AsArray());
        Assert.Null(whole["query_store_history_starts"]);
        Assert.Null(whole["notice"]);

        var cut = await PayloadAsync(rig, ByServer, S.AddHours(23), S.AddHours(29), ct, SlowServer);
        Assert.Single(cut["rows"]!.AsArray());
        Assert.NotNull(cut["query_store_history_starts"]);
        Assert.NotNull(cut["notice"]);
    }

    /// <summary>Two servers are read raw. Raw holds the range for one and has dropped it for the other, and the answer counts only the second as short.</summary>
    [Fact]
    public async Task ComposedPanel_CountsOnlyTheRawServersRawDoesNotReach()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: false);
        await AddServerAsync(rig, SlowServerId, SlowServer, ct);
        await AddServerAsync(rig, HeldServerId, HeldServer, ct);
        await ExecAsync(rig, $"DELETE FROM collect.query_store_stats WHERE collection_time < @at AND server_id <> {HeldServerId}", S.AddDays(1), ct);
        await ExecAsync(rig,
            $"INSERT INTO collect.query_store_interval_wide_pending (server_id, collection_time, database_name, recorded_at) VALUES ({SlowServerId}, @at, 'qsA', @at)", S, ct);

        var held = await PayloadAsync(rig, ByServer, S, S.AddHours(6), ct, new JsonArray(Server, HeldServer));
        Assert.Equal(2, held["rows"]!.AsArray().Count);
        Assert.Null(held["query_store_servers_missing_start"]);

        var all = await PayloadAsync(rig, ByServer, S, S.AddHours(6), ct, server: null);
        Assert.Equal(2, all["rows"]!.AsArray().Count);
        Assert.Equal(1, all["query_store_servers_missing_start"]?.GetValue<int>());

        /* The sentence about the server raw covers is the one it gets alone, so the short server is not in its count. */
        var note = all["query_store_raw_servers_note"]!.GetValue<string>();
        Assert.StartsWith(held["query_store_raw_servers_note"]!.GetValue<string>(), note, StringComparison.Ordinal);
        Assert.NotEqual(held["query_store_raw_servers_note"]!.GetValue<string>(), note);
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
        var fleet = await PayloadAsync(rig, ByServer, S, S.AddHours(6), ct, server: null);
        Assert.Equal(alone.ToJsonString(), fleet["rows"]!.ToJsonString());

        /* Raw holds nothing of the range for the slow server, and the answer says so. The page and the Viewer show the notice. */
        Assert.Equal(1, fleet["query_store_servers_missing_start"]?.GetValue<int>());
        Assert.NotNull(fleet["notice"]);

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
        async Task<string> ReadAsync(bool endsBeforeApplied = true)
        {
            var answer = JsonDocument.Parse(await DarlingMcpQueryTagRollupTools.GetResourceUseByTag(
                rig.Postgres, server_name: Server, hours_back: hours, as_of: Utc(S.AddHours(hours)), cancellationToken: ct)).RootElement;
            var section = answer.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "query_store");
            Assert.Equal("ok", section.GetProperty("status").GetString());
            Assert.Contains("old-window", section.GetRawText(), StringComparison.Ordinal);
            Assert.Equal(endsBeforeApplied, section.TryGetProperty("interval_note", out _));
            return section.GetRawText();
        }

        var before = await ReadAsync();
        await DropDaySFromRawAsync(rig, ct);

        Assert.Equal(before, await ReadAsync());

        /* A table applied through the window's end and no further has no interval that moved past it. */
        await SetAppliedThroughAsync(rig, S.AddHours(hours), ct);
        await ReadAsync(endsBeforeApplied: false);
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
        await AddServerAsync(rig, SlowServerId, SlowServer, ct);
        await ExecAsync(rig, $"INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES ({SlowServerId}, 'query_store', 61)", null, ct);
    }

    /// <summary>A server with the first one's rows, coverage and collection log.</summary>
    private static async Task AddServerAsync(Rig rig, int serverId, string name, CancellationToken ct)
    {
        foreach (var table in new[] { "collect.query_store_stats", "collect.query_store_interval_wide", "collect.query_store_interval_wide_coverage", "collect.collection_log" })
        {
            await ExecAsync(rig, $$"""
                INSERT INTO {{table}}
                SELECT (jsonb_populate_record(t, '{"server_id": {{serverId}}, "server_name": "{{name}}"}')).*
                FROM {{table}} AS t WHERE t.server_id = @server_id
                """, null, ct);
        }

        await ExecAsync(rig, $"""
            INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
            VALUES ({serverId}, '{name}', '{name}', TRUE, 16, now(), now())
            """, null, ct);
    }
}
