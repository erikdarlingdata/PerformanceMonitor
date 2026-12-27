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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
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

        /* #13012: a capture before as_of gives the forced state as of then, so only the figures are later. */
        await AddCaptureAsync(rig, asOf.AddMinutes(-5), ct);
        var captured = await PrecheckAsync(rig, 4, 6, asOf, ct);
        Assert.False(Forced(captured));
        Assert.DoesNotContain("plan_already_forced", Unknown(captured));
        Assert.Equal(DarlingMcpQueryStoreRegressionTools.AsOfAfterEndNote(1), captured.GetProperty("truncation_note").GetString());
    }

    /// <summary>#13445: a stored plan with no run in the window is not a plan that does not exist. The answer names its last run and the hours that
    /// reach it, whether other plans of the query ran in the window or not, and also where only raw holds it.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task PlanForcePrecheck_NamesTheLastRun_OfAPlanThatRanBeforeTheWindow(bool anotherPlanRan, bool onlyInRaw)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(1), ct);
        if (anotherPlanRan)
        {
            await WriteAsync(rig, 5, S.AddHours(47), ct, intervalId: 501);
            foreach (var table in new[] { "query_store_stats", "query_store_interval_wide" })
                await ExecAsync(rig, $"UPDATE collect.{table} SET plan_id = 51 WHERE server_id = @server_id AND query_id = 5 AND collection_time > @at", S.AddHours(40), ct);
        }

        if (onlyInRaw)
            await ExecAsync(rig, "DELETE FROM collect.query_store_interval_wide WHERE server_id = @server_id AND query_id = 5", null, ct);

        var asOf = S.AddHours(48);
        var answer = await PrecheckAsync(rig, 5, 24, asOf, ct);
        Assert.Equal("not_in_window", answer.GetProperty("verdict").GetString());
        Assert.Empty(Codes(answer, "blockers"));
        Assert.Equal(S.AddHours(1).AddMinutes(9), DateTime.Parse(answer.GetProperty("last_execution_time").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal));

        /* The interval table answers these windows. Where only raw holds the plan, the answer says so and names no call. */
        Assert.Equal(onlyInRaw, NamesNoCall(answer));
        Assert.Equal(onlyInRaw, Reason(answer).Contains("raw rows", StringComparison.Ordinal));
        if (!onlyInRaw)
            Assert.Equal("not_blocked", (await PrecheckAsync(rig, 5, answer.GetProperty("hours_back_needed").GetInt32(), asOf, ct)).GetProperty("verdict").GetString());

        /* Collected only after as_of: a longer window cannot reach it, a later as_of can. */
        var early = await PrecheckAsync(rig, 5, 24, S, ct);
        Assert.Equal("not_in_window", early.GetProperty("verdict").GetString());
        Assert.Equal(JsonValueKind.Null, early.GetProperty("hours_back_needed").ValueKind);
        if (!onlyInRaw)
            Assert.Equal("not_blocked", (await PrecheckAsync(rig, 5, 24, AsOfNeeded(early), ct)).GetProperty("verdict").GetString());

        /* Query 77 has no row anywhere. */
        var unknown = await PrecheckAsync(rig, 77, 24, asOf, ct);
        Assert.Equal("blocked", unknown.GetProperty("verdict").GetString());
        Assert.Equal("plan_not_found", Assert.Single(Codes(unknown, "blockers")));
    }

    private static bool NamesNoCall(JsonElement answer) =>
        answer.GetProperty("hours_back_needed").ValueKind == JsonValueKind.Null && answer.GetProperty("as_of_needed").ValueKind == JsonValueKind.Null;

    private static string Reason(JsonElement answer) =>
        answer.GetProperty("unknown")[0].GetProperty("reason").GetString()!;

    /// <summary>#13445: the table holds rows that no window serves, near its oldest row and, after a collection gap, all below raw's oldest. The
    /// answer names a call only where that call finds the plan, and else says when the plan was last collected.</summary>
    [Theory]
    [InlineData(-29, false, false)]
    [InlineData(1, true, false)]
    [InlineData(1, false, true)]
    public async Task PlanForcePrecheck_NamesACall_OnlyWhereItsWindowReachesThePlan(int ranAtHour, bool collectionGap, bool reached)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var oldest = S.AddHours(-30);
        await WriteAsync(rig, 901, oldest, ct);
        await WriteAsync(rig, 5, S.AddHours(ranAtHour), ct);
        await ExecAsync(rig, "DELETE FROM collect.query_store_interval_wide WHERE server_id = @server_id AND first_execution_time < @at", oldest, ct);
        if (collectionGap)
            await ExecAsync(rig, "DELETE FROM collect.collection_log WHERE server_id = @server_id AND collection_time > @at AND collection_time < @at + INTERVAL '3 hours'", oldest.AddHours(1), ct);
        await SetCoverageSinceAsync(rig, S.AddDays(-20), ct);
        await DropDaySFromRawAsync(rig, ct);

        /* The second as_of is more than 168 hours after the row in the first case. */
        foreach (var asOf in new[] { S.AddHours(48), S.AddDays(6) })
        {
            var answer = await PrecheckAsync(rig, 5, 24, asOf, ct);
            Assert.Equal("not_in_window", answer.GetProperty("verdict").GetString());
            Assert.Equal(reached, !NamesNoCall(answer));
            Assert.DoesNotContain("raw rows", Reason(answer), StringComparison.Ordinal);
            if (reached)
                Assert.Equal("not_blocked", (await PrecheckAsync(rig, 5, answer.GetProperty("hours_back_needed").GetInt32(), asOf, ct)).GetProperty("verdict").GetString());
            else
                Assert.Contains("last collected at " + S.AddHours(ranAtHour).AddMinutes(10).ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture), Reason(answer), StringComparison.Ordinal);
        }

        if (reached) return;

        /* A later run is in reach, so an early as_of names that one, also when the run out of reach is the first after it. */
        await WriteAsync(rig, 5, S.AddHours(26), ct, intervalId: 502);
        foreach (var asOf in new[] { S.AddHours(10), S.AddHours(-31) })
        {
            var early = await PrecheckAsync(rig, 5, 24, asOf, ct);
            Assert.Equal("not_in_window", early.GetProperty("verdict").GetString());
            Assert.Equal("not_blocked", (await PrecheckAsync(rig, 5, 24, AsOfNeeded(early), ct)).GetProperty("verdict").GetString());
        }
    }

    private static DateTime AsOfNeeded(JsonElement answer) =>
        DateTime.Parse(answer.GetProperty("as_of_needed").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal);

    /// <summary>#13445: the last run is further back than hours_back can go, so the answer names an as_of, and that call checks the plan.</summary>
    [Fact]
    public async Task PlanForcePrecheck_NamesAnAsOf_ForAPlanPastTheLongestWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddDays(-2), ct);
        await SetCoverageSinceAsync(rig, S.AddDays(-5), ct);
        await DropDaySFromRawAsync(rig, ct);

        var answer = await PrecheckAsync(rig, 5, 24, S.AddDays(6), ct);
        Assert.Equal("not_in_window", answer.GetProperty("verdict").GetString());
        Assert.Equal(JsonValueKind.Null, answer.GetProperty("hours_back_needed").ValueKind);
        Assert.Equal("not_blocked", (await PrecheckAsync(rig, 5, 24, AsOfNeeded(answer), ct)).GetProperty("verdict").GetString());
    }

    /// <summary>#13435: raw starts five minutes before as_of with another query's snapshot, which says nothing about an interval begun before it.</summary>
    [Fact]
    public async Task PlanForcePrecheck_KeepsTheInterval_WhenRawStartsJustBeforeAsOf()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 4, S.AddHours(5), ct);
        await WriteAsync(rig, 4, S.AddHours(5), ct, collectedAfterMinutes: 90, executions: 9, lastRunAfterMinutes: 80);
        await DropDaySFromRawAsync(rig, ct);
        await WriteAsync(rig, 45, S.AddHours(5), ct);

        Assert.Equal(9, Executions(await PrecheckAsync(rig, 4, 6, S.AddHours(5).AddMinutes(15), ct)));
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

    /// <summary>
    /// #13012: every plan here last ran before the first capture, and its force changed afterwards. Query 5's force moved from plan 50 to plan 51,
    /// query 6's was removed, and plan 70 of query 7 was forced after its last run. The newest capture at or before as_of decides.
    /// </summary>
    [Theory]
    [InlineData(5, "blocked", "not_blocked", true)]
    [InlineData(6, "blocked", "not_blocked", false)]
    [InlineData(7, "not_blocked", "blocked", false)]
    public async Task PlanForcePrecheck_TakesTheForcedStateFromTheCapture_NotFromThePlansLastRun(long query, string verdictBefore, string verdictAfter, bool otherIsForced)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, query, S.AddHours(1), ct, forced: query != 7);
        await AddPlanCorrectionAsync(rig, query, S.AddHours(1), "Off", null, ct);
        await AddCaptureAsync(rig, S.AddHours(2), ct, (5, 50), (6, 60));
        await AddCaptureAsync(rig, S.AddHours(3), ct, (5, 51), (7, 70));

        foreach (var (asOf, verdict, other) in new[] { (S.AddHours(2.5), verdictBefore, false), (S.AddHours(4), verdictAfter, otherIsForced) })
        {
            var answer = await PrecheckAsync(rig, query, 6, asOf, ct);
            Assert.Equal(verdict, answer.GetProperty("verdict").GetString());
            Assert.Equal(verdict == "blocked" ? ["plan_already_forced"] : [], Codes(answer, "blockers"));
            Assert.Equal(other ? ["already_forced"] : [], Codes(answer, "warnings"));
            Assert.Equal(verdict == "blocked", Forced(answer));
            Assert.DoesNotContain("forced_plan_capture", Unknown(answer));
        }
    }

    /// <summary>#13012: with no capture of the database in the last day, no capture table, or a capture read that fails, the stats rows answer and the
    /// reply says that the capture is missing. A failed read is also a state that no unattended force may rest on.</summary>
    [Fact]
    public async Task PlanForcePrecheck_KeepsTheStatsAnswer_AndSaysSo_WithoutACapture()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(1), ct, forced: true);
        await AddPlanCorrectionAsync(rig, 5, S.AddHours(1), "Off", null, ct);
        await AddCaptureAsync(rig, S.AddHours(-30), ct);
        await AddCaptureAsync(rig, S.AddHours(2), ct, "qsB");

        foreach (var (change, failed) in new[]
        {
            ("SELECT 1", false),
            ("ALTER TABLE collect.query_store_forced_plans RENAME COLUMN force_failure_count TO renamed", true),
            ("DROP TABLE collect.query_store_forced_plans CASCADE", false),
        })
        {
            await ExecAsync(rig, change, null, ct);
            var answer = await PrecheckAsync(rig, 5, 6, S.AddHours(4), ct);
            Assert.Single(Unknown(answer), "forced_plan_capture");
            Assert.Equal("plan_already_forced", Assert.Single(Codes(answer, "blockers")));
            Assert.Equal(failed ? ["state_unavailable"] : [], Codes(answer, "warnings"));
        }
    }

    /// <summary>
    /// #13012: one read over databases with a capture, without one, and with one cut at the collector's row cap. A stats row newer than the capture
    /// decides over it, and a query has one forced plan, so the later force ends the earlier one.
    /// </summary>
    [Fact]
    public async Task ForcePlanTargetState_TakesTheNewestObservation_PerDatabase()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        /* Older than the capture: 100's failed force was removed, and it keeps its count. 110 to 130 are in databases without a whole capture. */
        await WriteAsync(rig, 10, S.AddHours(1), ct, forced: true);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET force_failure_count = 3 WHERE server_id = @server_id AND query_id = 10", null, ct);
        await WriteAsync(rig, 11, S.AddHours(1), ct, forced: true);
        await WriteAsync(rig, 12, S.AddHours(1), ct, forced: true);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET database_name = CASE query_id WHEN 11 THEN 'qsB' ELSE 'qsC' END WHERE server_id = @server_id AND query_id IN (11, 12)", null, ct);

        await AddCaptureAsync(rig, S.AddHours(3), ct, (5, 51), (6, 60), (7, 71), (8, 80), (9, 91));
        await AddCaptureAsync(rig, S.AddHours(3), ct, "qsC", Enumerable.Range(1, 500).Select(static n => (9000L + n, 90000L + n)).ToArray());

        /* Newer than the capture: 50 took the force over, 60 lost it, 71 lost it, and 81 took it over from 80. */
        await WriteAsync(rig, 5, S.AddHours(4), ct, forced: true);
        await WriteAsync(rig, 6, S.AddHours(4), ct);
        await WriteAsync(rig, 7, S.AddHours(4), ct);
        await WriteAsync(rig, 8, S.AddHours(4), ct, forced: true);
        await ExecAsync(rig, "UPDATE collect.query_store_stats SET plan_id = plan_id + 1 WHERE server_id = @server_id AND query_id IN (7, 8)", null, ct);

        (string Database, long Query, long Plan, bool? Forced, long? Other, long? Failures)[] expected =
        [
            ("qsA", 5, 50, true, null, 0),
            ("qsA", 6, 60, false, null, 0),
            ("qsA", 7, 70, false, null, null),
            ("qsA", 8, 80, false, 81, 0),
            ("qsA", 9, 90, false, 91, null),
            ("qsA", 9, 91, true, null, 0),
            ("qsA", 10, 100, false, null, 3),
            ("qsB", 11, 110, true, null, 0),
            ("qsC", 12, 120, true, null, 0),
            ("qsC", 13, 130, null, null, null),
        ];
        var states = await DarlingForcePlanTargetStateReader.ReadAsync(
            rig.Postgres, ServerId, expected.Select(static e => new ForcePlanTarget(e.Database, e.Query, e.Plan)).ToList(), S.AddHours(5), 60, S.AddHours(5), cancellationToken: ct);

        Assert.Equal(expected, expected.Select(e =>
        {
            var state = states[new ForcePlanTargetKey(e.Database, e.Query, e.Plan)];
            return (e.Database, e.Query, e.Plan, state.PlanIsForced, state.OtherForcedPlanId, state.ForceFailureCount);
        }).ToArray());

        /* The capture's time stands on what it says, and a row's own time on what the row says. */
        DateTime? At(long query, long plan) => states[new ForcePlanTargetKey("qsA", query, plan)].PlanObservedAtUtc;
        Assert.Equal(S.AddHours(3), At(9, 90));
        Assert.Equal(S.AddHours(4).AddMinutes(10), At(5, 50));
    }

    /// <summary>#13012: the bot's own read. Plan 50 ran unforced, and the capture shows that plan 51 is forced since. When the capture cannot be read
    /// the bot stands down too, and the journal's audit read keeps that line as written. A force that the capture no longer lists does not block.</summary>
    [Fact]
    public async Task ThePlanForceBot_RefusesAPlan_WhenTheCaptureShowsAnotherForced_OrCannotBeRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(1), ct);
        await AddPlanCorrectionAsync(rig, 5, S.AddHours(1), "Off", null, ct);
        await AddCaptureAsync(rig, S.AddHours(3), ct, (5, 51));

        await WriteAsync(rig, 10, S.AddHours(1), ct, forced: true);
        await AddCaptureAsync(rig, S.AddHours(3), ct, "qsB");

        async Task<string[]> BlockersAsync(string database, long query = 5)
        {
            var target = new ForcePlanTarget(database, query, query * 10);
            var (states, reason) = await new PgPlanForceActionStore(rig.Postgres).TryGetTargetStatesAsync(ServerId, [target], S.AddHours(4), ct);
            Assert.NotNull(states);
            var blockers = ForcePlanBotPolicy.Blockers(target, states[ForcePlanTargetKey.Of(target)], reason, enablementIsCollected: true);
            var detail = ForcePlanBotPolicy.Evidence(blockers);
            Assert.Equal(detail, PgPlanForceActionStore.SanitizeDetailForAudit(detail));
            return ForcePlanBotPolicy.Names(blockers).ToArray();
        }

        Assert.Equal(["already_forced"], await BlockersAsync("qsA"));
        Assert.Empty(await BlockersAsync("qsA", query: 10));
        /* qsB has a capture without a forced plan and nothing else, so whether a force of this plan failed before is not known. */
        Assert.Equal(["state_unavailable"], await BlockersAsync("qsB"));
        await ExecAsync(rig, "ALTER TABLE collect.query_store_forced_plans RENAME COLUMN force_failure_count TO renamed", null, ct);
        Assert.Equal(["state_unavailable"], await BlockersAsync("qsA"));
    }

    private static Task AddCaptureAsync(Rig rig, DateTime at, CancellationToken ct, params (long Query, long Plan)[] forced) =>
        AddCaptureAsync(rig, at, ct, "qsA", forced);

    /// <summary>One pass of the forced-plan collector over a database: its marker row, then one row per forced plan.</summary>
    private static Task AddCaptureAsync(Rig rig, DateTime at, CancellationToken ct, string database, params (long Query, long Plan)[] forced) =>
        ExecAsync(rig, $"""
            INSERT INTO collect.query_store_forced_plans
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, plan_forcing_type, force_failure_count)
            VALUES {string.Join(", ", forced.Select(static f => FormattableString.Invariant($"{f.Query}, {f.Plan}, 'MANUAL', 0")).Prepend("NULL, NULL, NULL, NULL").Select(v => $"(1, @at, @server_id, '{Server}', '{database}', {v})"))}
            """, at, ct);

    /// <summary>#13608: a regression finding of a database whose name differs by case alone is about another query, so it answers nothing here.</summary>
    [Fact]
    public async Task PlanForcePrecheck_TakesTheFindingOfItsOwnDatabase_NotOfOneThatDiffersByCase()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 5, S.AddHours(5), ct);

        async Task SaveAsync(string database) =>
            await new PgFindingStore(rig.Postgres).InsertFindingsAsync(
                [
                    new AnalysisFinding
                    {
                        ServerId = ServerId, ServerName = Server, AnalysisTime = S.AddHours(5), RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION",
                        StoryPathHash = "h-" + database, StoryText = "", Category = "queries", Severity = 1.0,
                        Remediation = new RemediationAction("PLAN_REGRESSION", "force", [new ForcePlanTarget(database, 5, 51)]),
                    },
                ],
                new AnalysisContext { ServerId = ServerId, ServerName = Server, TimeRangeStart = S.AddHours(1), TimeRangeEnd = S.AddHours(5), CancellationToken = ct });

        await SaveAsync("QSA");
        Assert.Contains(ForcePlanBlockerNames.ParameterSensitivityCoFired, Unknown(await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct)));

        await SaveAsync("qsA");
        Assert.DoesNotContain(ForcePlanBlockerNames.ParameterSensitivityCoFired, Unknown(await PrecheckAsync(rig, 5, 6, S.AddHours(6), ct)));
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
