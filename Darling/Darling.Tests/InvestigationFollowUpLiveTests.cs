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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */

/// <summary>
/// Time follow-ups on a live store (#6008, D16 of #5632 Phase C): a report sets <c>follow_up_at</c>; the sweep, as the store
/// owner, opens a request that names the report's request in <c>follow_up_of</c>, whose brief carries the earlier report, and
/// journals one <c>follow_up</c> event; a time over 30 days out, or a 21st pending follow-up on a route, is refused.
/// </summary>
public sealed class InvestigationFollowUpLiveTests
{
    private const string Evidence = "[{\"tool\":\"get_blocking\",\"arguments\":{},\"key_numbers\":\"head blocker 412 s\",\"basis\":\"verified\"}]";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private DateTime _now = DateTime.UtcNow.AddSeconds(-5);

    private InvestigationAlert Alert(string family, string metric = "Blocking") =>
        new(1, 7, "srv-7", family, metric, _now, new[] { "key-" + family }, null, 500, 500, LeaseMinutes: 15, ExpiryMinutes: 240);

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement;

    private static async Task<string?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>Opens a request for <paramref name="family"/>, claims it and returns its id and claim. A later call with the same
    /// <paramref name="metric"/> would join the reported request quietly (#6778), so a caller that needs several requests passes a new metric for each.</summary>
    private async Task<(Guid Id, Guid Claim)> ClaimedAsync(InvestigationRequestStore store, string family, CancellationToken ct, string metric = "Blocking")
    {
        var id = (await store.OpenOrJoinAsync(Alert(family, metric), ct)).RequestId!.Value;
        return (id, (await store.ClaimAsync(id, "agent-a", ct)).ClaimId!.Value);
    }

    private static Task<string> SubmitAsync(InvestigationRequestStore store, (Guid Id, Guid Claim) request, string? followUpAt, CancellationToken ct) =>
        DarlingMcpInvestigationTools.SubmitAsync(store, request.Id.ToString(), request.Claim.ToString(), 1, "needs_person",
            "a blocking chain", Evidence, "summary", null, null, ct, follow_up_at: followUpAt);

    private static string At(DateTime utc) => utc.ToString("o", CultureInfo.InvariantCulture);

    [Fact]
    public async Task ADueFollowUp_Opens_NamingTheEarlierRequest_AndItsBriefCarriesTheEarlierReport()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var earlier = await ClaimedAsync(store, "blocking", ct);
            var due = DateTime.UtcNow.AddHours(1);
            Assert.Equal("reported", Root(await SubmitAsync(store, earlier, At(due), ct)).GetProperty("status").GetString());

            /* Not yet due: nothing opens. */
            Assert.Equal(0, (await store.SweepAsync(ct)).FollowUps);

            var later = new InvestigationRequestStore(dataSource, 30, () => due.AddMinutes(1));
            Assert.Equal(1, (await later.SweepAsync(ct)).FollowUps);

            var followUpId = Guid.Parse((await ScalarAsync(connection,
                $"SELECT request_id::text FROM config.investigation_requests WHERE follow_up_of = '{earlier.Id}'", ct))!);
            var sources = await new PgInvestigationBriefSourceReader(dataSource, utcNow: () => due.AddMinutes(1)).ReadAsync(followUpId, ct);
            Assert.NotNull(sources);
            Assert.Equal("blocking", sources!.Request.Family);
            Assert.Equal(earlier.Id, Assert.Single(sources.EarlierReports).RequestId);
        });
    }

    /// <summary>#14655: follow-ups open at the route's hourly limit and leave its hourly and daily limits to its alerts.</summary>
    [Fact]
    public async Task FollowUps_DoNotUseUpTheRoutesLimits()
    {
        await RunAsync(async (store, _, _, ct) =>
        {
            var due = DateTime.UtcNow.AddHours(2);
            foreach (var family in new[] { "blocking", "resources" })
            {
                var request = await ClaimedAsync(store, family, ct);
                Assert.Equal("reported", Root(await SubmitAsync(store, request, At(due), ct)).GetProperty("status").GetString());
            }

            _now = due.AddMinutes(1);
            Assert.Equal(2, (await store.SweepAsync(ct)).FollowUps);

            /* The day holds the two reported requests, so a daily limit of three has room for one alert. */
            var opened = await store.OpenOrJoinAsync(Alert("jobs") with { MaxPerHour = 2, MaxPerDay = 3 }, ct);
            Assert.Equal(InvestigationOpenOutcome.Opened, opened.Outcome);
            Assert.Equal((1, 3), (await store.RouteUseAsync(ct))[1]);
        });
    }

    [Fact]
    public async Task The21stPendingFollowUpOnARoute_IsRefused_AndNothingIsStored()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var at = At(DateTime.UtcNow.AddDays(1));
            for (var i = 0; i < InvestigationReportFields.MaxPendingFollowUpsPerRoute; i++)
            {
                var request = await ClaimedAsync(store, "blocking", ct, metric: "Blocking " + i.ToString(CultureInfo.InvariantCulture));
                Assert.Equal("reported", Root(await SubmitAsync(store, request, at, ct)).GetProperty("status").GetString());
            }

            var twentyFirst = await ClaimedAsync(store, "blocking", ct, metric: "Blocking last");
            var refused = Root(await SubmitAsync(store, twentyFirst, at, ct));
            Assert.Equal("refused", refused.GetProperty("status").GetString());
            Assert.Contains("pending follow-ups", refused.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal("0", await ScalarAsync(connection,
                $"SELECT count(*)::text FROM config.investigation_reports WHERE request_id = '{twentyFirst.Id}'", ct));

            /* The same report without a follow-up time still goes in. */
            Assert.Equal("reported", Root(await SubmitAsync(store, twentyFirst, null, ct)).GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task AFollowUpOverThirtyDaysOut_IsRefused_AndNothingIsStored()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var request = await ClaimedAsync(store, "blocking", ct);
            var refused = Root(await SubmitAsync(store, request, At(DateTime.UtcNow.AddDays(31)), ct));
            Assert.Equal("invalid", refused.GetProperty("status").GetString());
            Assert.Contains("follow_up_at", refused.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal("0", await ScalarAsync(connection,
                $"SELECT count(*)::text FROM config.investigation_reports WHERE request_id = '{request.Id}'", ct));

            Assert.Equal("reported", Root(await SubmitAsync(store, request, At(DateTime.UtcNow.AddDays(29)), ct)).GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task TheFollowUpEvent_IsWrittenOnce_WhateverHowOftenTheSweepRuns()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var earlier = await ClaimedAsync(store, "blocking", ct);
            var due = DateTime.UtcNow.AddHours(1);
            await SubmitAsync(store, earlier, At(due), ct);

            var later = new InvestigationRequestStore(dataSource, 30, () => due.AddMinutes(1));
            Assert.Equal(1, (await later.SweepAsync(ct)).FollowUps);
            Assert.Equal(0, (await later.SweepAsync(ct)).FollowUps);

            Assert.Equal("1", await ScalarAsync(connection,
                "SELECT count(*)::text FROM config.investigation_journal WHERE event = 'follow_up' AND actor = 'service'", ct));
            Assert.Equal("1", await ScalarAsync(connection,
                $"SELECT count(*)::text FROM config.investigation_requests WHERE follow_up_of = '{earlier.Id}'", ct));
        });
    }

    /// <summary>#13139: the sweep reads a force check's numbers while it holds no connection: on a pool of one the check opens, with the
    /// numbers and the server's name in its evidence.</summary>
    [Fact]
    public async Task OnAPoolOfOneConnection_ADueForceCheckOpens_WithItsEvidence()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var placed = await ClaimedAsync(store, "blocking", ct);
            await PlaceForceAsync(connection, placed.Id, 5, 9, _now.AddMinutes(-90), ct);

            await using var one = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(_scratchConnectionString) { Pooling = true, MaxPoolSize = 1, Timeout = 15 }.ConnectionString);
            Assert.Equal(1, (await new InvestigationRequestStore(one, 30, () => _now).SweepAsync(ct)).FollowUps);

            Assert.Equal("srv-7|5|not_captured", await ScalarAsync(connection, @"
SELECT concat_ws('|', e.content->'force'->>'server_name', e.content->'force'->>'query_id', e.content->>'state')
FROM config.investigation_requests AS r
JOIN config.investigation_evidence AS e ON e.request_id = r.request_id AND e.section = 'plan_force_check'
WHERE r.force_check_of IS NOT NULL", ct));
        });
    }

    /// <summary>#13433: query 5's rows add up past a bigint, so the read of its check fails on every sweep. Query 6's check, the change window and
    /// the log line still come, and query 5's check opens once its rows can be read.</summary>
    [Fact]
    public async Task AForceCheckThatCannotBeRead_IsLoggedAndStaysDue_AndTheOtherStepsRun()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var placed = await ClaimedAsync(store, "blocking", ct);
            await PlaceForceAsync(connection, placed.Id, 5, 9, _now.AddMinutes(-90), ct);
            await PlaceForceAsync(connection, placed.Id, 6, 12, _now.AddMinutes(-80), ct);
            await UnreadableRowsAsync(connection, 5, 9, ct);
            await using (var window = new NpgsqlCommand(@"INSERT INTO config.investigation_change_windows (server_ids, starts_at, ends_at, reason, declared_by)
VALUES (ARRAY[7], $1, $2, 'script', 'test')", connection))
            {
                window.Parameters.AddWithValue(_now.AddHours(-9));
                window.Parameters.AddWithValue(_now.AddHours(-8));
                await window.ExecuteNonQueryAsync(ct);
            }

            var log = new CapturingTestLogger();
            var swept = await InvestigationDispatchCore.SweepOnceAsync(store, log, ct);
            Assert.Equal((1, 1), (swept.FollowUps, swept.ChangeWindowsClosed));
            Assert.Equal("6", await CheckedQueriesAsync(connection, ct));
            Assert.Contains("query 5 on server 7", log.Joined, StringComparison.Ordinal);

            await ScalarAsync(connection, "DELETE FROM collect.query_store_stats WHERE query_id = 5", ct);
            Assert.Equal(1, (await store.SweepAsync(ct)).FollowUps);
            Assert.Equal("5,6", await CheckedQueriesAsync(connection, ct));
        });
    }

    /// <summary>#13646: a follow-up the store refuses holds back no other. It is named in the failures, tried on the next pass, then sits one
    /// out, and opens once the store takes it.</summary>
    [Fact]
    public async Task AFollowUpThatFails_HoldsBackNoOther_AndIsTriedAgain()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var due = DateTime.UtcNow.AddHours(1);
            var refused = await ClaimedAsync(store, "blocking", ct);
            await SubmitAsync(store, refused, At(due), ct);
            var other = await ClaimedAsync(store, "resources", ct, "High CPU");
            await SubmitAsync(store, other, At(due.AddMinutes(1)), ct);
            await ScalarAsync(connection, $@"CREATE FUNCTION config.refuse_follow_up() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
CREATE TRIGGER refuse_follow_up BEFORE INSERT ON config.investigation_requests FOR EACH ROW
WHEN (NEW.follow_up_of = '{refused.Id}') EXECUTE FUNCTION config.refuse_follow_up()", ct);

            var later = new InvestigationRequestStore(dataSource, 30, () => due.AddMinutes(5));
            var swept = await later.SweepAsync(ct);
            Assert.Equal(1, swept.FollowUps);
            Assert.Contains(refused.Id.ToString(), Assert.Single(swept.Failures).Step, StringComparison.Ordinal);
            Assert.Equal(other.Id.ToString(), await ScalarAsync(connection, "SELECT string_agg(follow_up_of::text, ',') FROM config.investigation_requests WHERE follow_up_of IS NOT NULL", ct));

            Assert.Single((await later.SweepAsync(ct)).Failures);
            Assert.Empty((await later.SweepAsync(ct)).Failures);

            await ScalarAsync(connection, "DROP TRIGGER refuse_follow_up ON config.investigation_requests", ct);
            Assert.Equal(1, (await later.SweepAsync(ct)).FollowUps);
            Assert.Equal(0, (await later.SweepAsync(ct)).FollowUps);
        });
    }

    /// <summary>#13433: a sweep that has time for one check takes the oldest force, and after that one failed, the other force first.</summary>
    [Fact]
    public async Task AForceCheckThatFailed_GoesAfterTheOthers_OnTheNextSweep()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var placed = await ClaimedAsync(store, "blocking", ct);
            await PlaceForceAsync(connection, placed.Id, 5, 9, _now.AddMinutes(-90), ct);
            await PlaceForceAsync(connection, placed.Id, 6, 12, _now.AddMinutes(-80), ct);
            await UnreadableRowsAsync(connection, 5, 9, ct);

            var one = new InvestigationRequestStore(dataSource, 30, () => _now) { ForceChecksStartWithin = TimeSpan.Zero };
            Assert.Equal(0, (await one.SweepAsync(ct)).FollowUps);
            Assert.Equal(1, (await one.SweepAsync(ct)).FollowUps);
            Assert.Equal("6", await CheckedQueriesAsync(connection, ct));

            /* Only query 5 is left. Its second failure is on the next pass, and then it sits out one pass. */
            Assert.Single((await one.SweepAsync(ct)).Failures);
            Assert.Empty((await one.SweepAsync(ct)).Failures);
            Assert.Single((await one.SweepAsync(ct)).Failures);
        });
    }

    /// <summary>#13433: a held lock keeps the reads of a check from answering. Its limit ends them and the sweep, and the check opens once the lock is
    /// gone. A service stop during the reads ends the sweep instead.</summary>
    [Fact]
    public async Task AForceCheckWhoseReadsHang_IsLeftForTheNextSweep_AndAServiceStopEndsTheSweep()
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var placed = await ClaimedAsync(store, "blocking", ct);
            await PlaceForceAsync(connection, placed.Id, 5, 9, _now.AddMinutes(-90), ct);

            await using (var holder = await dataSource.OpenConnectionAsync(ct))
            await using (var held = await holder.BeginTransactionAsync(ct))
            {
                await ScalarAsync(holder, "LOCK TABLE collect.query_store_stats IN ACCESS EXCLUSIVE MODE", ct);
                var limited = new InvestigationRequestStore(dataSource, 5, () => _now) { ForceCheckReadLimit = TimeSpan.FromMilliseconds(200) };
                var swept = await limited.SweepAsync(ct);
                Assert.Equal(0, swept.FollowUps);
                Assert.IsType<TimeoutException>(Assert.Single(swept.Failures).Error);

                using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var patient = new InvestigationRequestStore(dataSource, 0, () => _now) { ForceCheckReadLimit = Timeout.InfiniteTimeSpan };
                var stopped = patient.SweepAsync(stop.Token);
                while (!stopped.IsCompleted && await ScalarAsync(connection, "SELECT count(*)::text FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation = 'collect.query_store_stats'::regclass AND NOT granted", ct) == "0")
                    await Task.Delay(20, ct);
                await stop.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopped);
            }

            Assert.Equal(1, (await store.SweepAsync(ct)).FollowUps);
        });
    }

    /// <summary>#13434: of an interval that ended before the force, one the force falls in and one after it, all collected after the force, only the
    /// last counts, and the middle one is named as mixed. The same holds once the collector has captured the force.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AForceCheck_CountsOnlyIntervalsAfterTheForce_AndNamesTheMixedOne(bool captured)
    {
        await RunAsync(async (store, dataSource, connection, ct) =>
        {
            var placed = await ClaimedAsync(store, "blocking", ct);
            var forced = _now.AddMinutes(-90);
            await PlaceForceAsync(connection, placed.Id, 5, 9, forced, ct);
            await PlaceForceAsync(connection, placed.Id, 6, 12, forced, ct);
            await IntervalAsync(connection, 5, 9, 1, forced.AddMinutes(-70), forced.AddMinutes(-15), forced.AddMinutes(5), 1000, 90_000, ct);
            await IntervalAsync(connection, 5, 9, 2, forced.AddMinutes(-10), forced.AddMinutes(20), forced.AddMinutes(25), 100, 50_000, ct);
            await IntervalAsync(connection, 5, 9, 3, forced.AddMinutes(50), forced.AddMinutes(80), forced.AddMinutes(85), 7, 2_000, ct);
            /* #13642: plan 7 was busy in the mixed interval only, plan 8 ran twice after the force. */
            await IntervalAsync(connection, 5, 7, 2, forced.AddMinutes(-10), forced.AddMinutes(20), forced.AddMinutes(25), 900, 50_000, ct);
            await IntervalAsync(connection, 5, 8, 3, forced.AddMinutes(50), forced.AddMinutes(80), forced.AddMinutes(85), 2, 2_000, ct);
            /* Query 6 has only the interval the force falls in. */
            await IntervalAsync(connection, 6, 12, 2, forced.AddMinutes(-10), forced.AddMinutes(20), forced.AddMinutes(25), 100, 50_000, ct);
            if (captured)
            {
                foreach (var (query, plan) in new (long?, long?)[] { (null, null), (5, 9), (6, 12) })
                    await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.query_store_forced_plans
(collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, plan_forcing_type, force_failure_count)
VALUES ($1, $2, 7, 'srv-7', 'Sales', $3, $4, 'MANUAL', 0)", CollectionIdGenerator.Next(), Naive(forced.AddMinutes(30)), (object?)plan ?? DBNull.Value, (object?)query ?? DBNull.Value);
            }

            Assert.Equal(2, (await store.SweepAsync(ct)).FollowUps);

            var five = await SinceForceAsync(connection, 5, ct);
            var plan5 = five.GetProperty("forced_plan");
            Assert.Equal(7, plan5.GetProperty("executions").GetInt64());
            Assert.Equal(2.0, plan5.GetProperty("max_duration_ms").GetDouble());
            Assert.Equal(100, plan5.GetProperty("mixed_interval").GetProperty("executions").GetInt64());
            Assert.Equal(JsonValueKind.Null, five.GetProperty("note").ValueKind);
            Assert.Equal(new long[] { 9, 8, 7 }, five.GetProperty("plans").EnumerateArray().Select(p => p.GetProperty("plan_id").GetInt64()).ToArray());

            var six = await SinceForceAsync(connection, 6, ct);
            Assert.Equal(JsonValueKind.Null, six.GetProperty("forced_plan").GetProperty("executions").ValueKind);
            Assert.Equal(100, six.GetProperty("forced_plan").GetProperty("mixed_interval").GetProperty("executions").GetInt64());
            Assert.Equal(JsonValueKind.String, six.GetProperty("note").ValueKind);
        });
    }

    private static DateTime Naive(DateTime at) => DateTime.SpecifyKind(at, DateTimeKind.Unspecified);

    /// <summary>Journals a done plan force of an agent in database Sales on server 7, whose check is due an hour later.</summary>
    private static async Task PlaceForceAsync(NpgsqlConnection connection, Guid requestId, long queryId, long planId, DateTime at, CancellationToken ct)
    {
        await using var journal = new NpgsqlCommand(@"
WITH called AS (
    INSERT INTO config.investigation_journal (event_time, request_id, server_id, event, actor, detail)
    VALUES ($1, $2, 7, 'action_called', 'agent:agent-a',
            jsonb_build_object('kind', 'plan_force', 'target', jsonb_build_object('database', 'Sales', 'id', $4),
                               'before', jsonb_build_object('database', 'Sales', 'query_id', $3, 'plan_id', $4)))
    RETURNING journal_id)
INSERT INTO config.investigation_journal (event_time, request_id, server_id, event, actor, detail)
SELECT $1, $2, 7, 'action_done', 'agent:agent-a', jsonb_build_object('called_id', journal_id) FROM called", connection);
        journal.Parameters.AddWithValue(at);
        journal.Parameters.AddWithValue(requestId);
        journal.Parameters.AddWithValue(queryId.ToString(CultureInfo.InvariantCulture));
        journal.Parameters.AddWithValue(planId.ToString(CultureInfo.InvariantCulture));
        await journal.ExecuteNonQueryAsync(ct);
    }

    private static Task IntervalAsync(NpgsqlConnection connection, long queryId, long planId, long interval, DateTime first, DateTime last, DateTime collected,
        long executions, long durationUs, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.query_store_stats
(collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, runtime_stats_interval_id,
 first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, max_duration_us)
VALUES ($1, $2, 7, 'srv-7', 'Sales', $3, $4, 'Regular', $5, $6, $7, $8, $9, $9, $9)",
            CollectionIdGenerator.Next(), Naive(collected), queryId, planId, interval, Naive(first), Naive(last), executions, durationUs);

    /// <summary>Two intervals before the force whose executions add up to more than a bigint holds, which no read of them can return.</summary>
    private async Task UnreadableRowsAsync(NpgsqlConnection connection, long queryId, long planId, CancellationToken ct)
    {
        foreach (var hours in new[] { 5, 4 })
            await IntervalAsync(connection, queryId, planId, hours, _now.AddHours(-hours), _now.AddHours(-hours).AddMinutes(20), _now.AddHours(-hours).AddMinutes(30), long.MaxValue, 1, ct);
    }

    private static Task<string?> CheckedQueriesAsync(NpgsqlConnection connection, CancellationToken ct) =>
        ScalarAsync(connection, @"SELECT string_agg(content->'force'->>'query_id', ',' ORDER BY content->'force'->>'query_id')
FROM config.investigation_evidence WHERE section = 'plan_force_check'", ct);

    private static async Task<JsonElement> SinceForceAsync(NpgsqlConnection connection, long queryId, CancellationToken ct) =>
        Root((await ScalarAsync(connection, $@"SELECT (content->'since_force')::text FROM config.investigation_evidence
WHERE section = 'plan_force_check' AND content->'force'->>'query_id' = '{queryId}'", ct))!);

    private string _scratchConnectionString = string.Empty;

    private async Task RunAsync(Func<InvestigationRequestStore, NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the follow-up live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        _scratchConnectionString = scratch.ConnectionString;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new InvestigationRequestStore(dataSource, 30, () => _now);
        await body(store, dataSource, connection, ct);
    }
}
