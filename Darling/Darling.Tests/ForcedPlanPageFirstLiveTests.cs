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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12395: <c>get_forced_plans</c> read the stored runs of every force in the window before it cut a two-row page. The page is now cut from the capture
/// rows (database, plan id, query id), and the runs evidence, the later-plan check and so the state are read for the listed forces only. These tests hold
/// the page's order (FAILING, the forces still in the newest capture, REMOVED, then database, plan id and query id, #12554), the counts (<c>total_forces</c>, <c>failing_forces</c> and <c>removed_forces</c> from the captures, <c>state_counts_returned</c> over the listed rows),
/// that a listed force's state is what the full read gives it, and that a force off the page costs the page nothing.
/// </summary>
[Collection("live-postgres")]
public sealed class ForcedPlanPageFirstLiveTests
{
    private const string ServerName = "darling-forced-page-first";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// Five forces. DbA 5 is REMOVED (in the older capture only). DbA 10 runs (WORKING). DbA 20 runs and so does an older plan of its query (IGNORED).
    /// DbB 30 never runs (NOT_EXERCISED). DbZ 40 is FAILING and was first seen 20 hours ago, before the stored runs begin, so its evidence read
    /// alone would make <c>stats_complete</c> false. With <paramref name="extended"/> two more: DbA 6 is REMOVED and also carries failures (rank REMOVED,
    /// not FAILING), and DbB 31 is in the newest capture with a later plan of its query that ran and has no stored plan XML (UNKNOWN_PLAN_NOT_COLLECTED).
    /// </summary>
    private static async Task<T> WithStoreAsync<T>(Func<NpgsqlDataSource, CancellationToken, Task<T>> body, bool extended = false)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live forced-plan page tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        var older = now.AddMinutes(-31);
        var oldest = now.AddHours(-20);

        async Task Marker(string db, DateTime at) => await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.query_store_forced_plans
(collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count, last_force_failure_reason)
VALUES ($1,$2,$3,$4,$5,NULL,NULL,NULL,NULL,NULL,NULL)", CollectionIdGenerator.Next(), at, ServerId, ServerName, db);

        async Task Force(string db, DateTime at, long plan, long query, long failures) => await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.query_store_forced_plans
(collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count, last_force_failure_reason)
VALUES ($1,$2,$3,$4,$5,$6,$7,'0x1','MANUAL',$8,$9)", CollectionIdGenerator.Next(), at, ServerId, ServerName, db, plan, query, failures, failures > 0 ? "GENERAL_FAILURE" : (object)DBNull.Value);

        foreach (var db in new[] { "DbA", "DbB" })
        {
            await Marker(db, older);
            await Marker(db, now);
        }

        await Marker("DbZ", oldest);
        await Marker("DbZ", older);
        await Marker("DbZ", now);

        await Force("DbA", older, 5, 50, 0);
        foreach (var at in new[] { older, now })
        {
            await Force("DbA", at, 10, 100, 0);
            await Force("DbA", at, 20, 200, 0);
            await Force("DbB", at, 30, 300, 0);
        }

        foreach (var at in new[] { oldest, older, now })
            await Force("DbZ", at, 40, 400, 2);

        if (extended)
        {
            await Force("DbA", older, 6, 60, 3);
            foreach (var at in new[] { older, now })
                await Force("DbB", at, 31, 310, 0);

            /* Plan 32 of query 310 ran after the force was first seen, and no plan map row holds its XML. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO query_store_stats
(collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, runtime_stats_interval_id,
 interval_start_time_utc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, avg_rowcount, is_forced_plan, force_failure_count)
SELECT $1 + x.n, $2 - interval '5 minutes', $3, $4, x.db, x.q, x.p, 'Regular', 1, $2 - interval '20 minutes', $2 - interval '20 minutes',
       $2 - interval '10 minutes', 5, 5000, 7000, 1, false, 0
FROM (VALUES (0, 'DbB', 310, 32)) AS x(n, db, q, p)",
                CollectionIdGenerator.Next(), now, ServerId, ServerName);
        }

        /* Runs after the forces were first seen: plan 10 (its own), plan 20's query ran plan 19 (an older plan: another plan ran). The stored runs begin an hour ago. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_store_stats
(collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, runtime_stats_interval_id,
 interval_start_time_utc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, avg_rowcount, is_forced_plan, force_failure_count)
SELECT $1 + x.n, $2 - interval '5 minutes', $3, $4, x.db, x.q, x.p, 'Regular', 1, $2 - interval '20 minutes', $2 - interval '20 minutes',
       $2 - interval '10 minutes', 5, 5000, 7000, 1, false, 0
FROM (VALUES (1, 'DbA', 100, 10), (2, 'DbA', 200, 19), (3, 'DbZ', 400, 40)) AS x(n, db, q, p)",
            CollectionIdGenerator.Next(), now, ServerId, ServerName);
        await DarlingMcpTestData.MoveRowsAsync(connection, ct, "query_store_stats",
            $"collection_time = {DarlingMcpTestData.Literal(now.AddHours(-1))}", $"server_id = {ServerId} AND database_name = 'DbZ'");

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await body(postgres, ct);
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static Task<string> Call(NpgsqlDataSource postgres, int limit, int offset, CancellationToken ct) =>
        DarlingMcpForcedPlanTools.GetForcedPlans(postgres, ServerName, 24, null, DatabaseFilter.All, null, null, limit, offset, ct);

    private static string[] Listed(JsonElement root) =>
        root.GetProperty("forced_plans").EnumerateArray()
            .Select(p => p.GetProperty("database_name").GetString() + ":" + p.GetProperty("plan_id").GetInt64() + ":" + p.GetProperty("state").GetString())
            .ToArray();

    /// <summary>The order of the five seeded forces (#12554): FAILING, then the forces still in the newest capture in database and plan order, then REMOVED.</summary>
    private static readonly string[] SeededOrder =
        ["DbZ:40:FAILING", "DbA:10:WORKING", "DbA:20:IGNORED", "DbB:30:NOT_EXERCISED", "DbA:5:REMOVED"];

    [Fact]
    public async Task APage_ListsFailingThenStandingThenRemovedOrder_AndCountsStatesOverTheListedRowsOnly()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var first = Parse(await Call(postgres, 2, 0, ct));
            /* FAILING DbZ 40 sorts last by database and still leads; the standing DbA 10 follows, ahead of REMOVED DbA 5. */
            Assert.Equal(["DbZ:40:FAILING", "DbA:10:WORKING"], Listed(first));
            Assert.Equal(5, first.GetProperty("total_forces").GetInt32());
            Assert.Equal(5, first.GetProperty("matched_forces").GetInt32());
            Assert.Equal(1, first.GetProperty("failing_forces").GetInt32());
            Assert.Equal(1, first.GetProperty("removed_forces").GetInt32());
            Assert.True(first.GetProperty("has_more").GetBoolean());
            Assert.Equal(2, first.GetProperty("next_offset").GetInt32());
            Assert.False(first.TryGetProperty("state_counts", out _));
            Assert.False(first.TryGetProperty("state_counts_scope", out _));

            var counts = first.GetProperty("state_counts_returned").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetInt32());
            Assert.Equal(new Dictionary<string, int> { ["FAILING"] = 1, ["WORKING"] = 1 }, counts);

            var second = Parse(await Call(postgres, 2, 2, ct));
            Assert.Equal(["DbA:20:IGNORED", "DbB:30:NOT_EXERCISED"], Listed(second));
            var last = Parse(await Call(postgres, 2, 4, ct));
            Assert.Equal(["DbA:5:REMOVED"], Listed(last));
            Assert.False(last.GetProperty("has_more").GetBoolean());
            return 0;
        });
    }

    [Fact]
    public async Task PagingWithNextOffset_ReachesEveryForceOnce_FailingThenStandingThenRemoved()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var seen = new List<string>();
            var runsRead = new Dictionary<string, bool>();
            var offset = 0;
            var pages = 0;
            while (true)
            {
                var page = Parse(await Call(postgres, 2, offset, ct));
                seen.AddRange(Listed(page));
                foreach (var force in page.GetProperty("forced_plans").EnumerateArray())
                    runsRead[force.GetProperty("database_name").GetString() + ":" + force.GetProperty("plan_id").GetInt64()] = force.GetProperty("runs_read").GetBoolean();
                pages++;
                if (!page.GetProperty("has_more").GetBoolean())
                    break;
                offset = page.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 10, "the pages do not end");
            }

            Assert.Equal(3, pages);
            Assert.Equal(SeededOrder, seen);
            Assert.Equal(seen.Count, seen.Distinct(StringComparer.Ordinal).Count());
            /* The standing forces are in database and plan order between the FAILING force and the REMOVED one, and only REMOVED has no runs read. */
            Assert.Equal(["DbA:10", "DbA:20", "DbB:30"], seen.Skip(1).Take(3).Select(s => s[..s.LastIndexOf(':')]).ToArray());
            Assert.Equal(new[] { "DbA:5" }, runsRead.Where(kv => !kv.Value).Select(kv => kv.Key).ToArray());
            return 0;
        });
    }

    [Fact]
    public async Task APageOfOnlyRemovedForces_StillListsThem_WithNoRunsRead()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            /* Past the four forces still in effect, the page holds only the REMOVED force. */
            var tail = Parse(await Call(postgres, 2, 4, ct));
            var removed = Assert.Single(tail.GetProperty("forced_plans").EnumerateArray());
            Assert.Equal("REMOVED", removed.GetProperty("state").GetString());
            Assert.False(removed.GetProperty("runs_read").GetBoolean());
            Assert.Equal(JsonValueKind.Null, removed.GetProperty("forced_plan").ValueKind);
            Assert.False(tail.GetProperty("has_more").GetBoolean());

            /* A read narrowed to the REMOVED force's query holds that force alone. */
            var only = Parse(await DarlingMcpForcedPlanTools.GetForcedPlans(postgres, ServerName, 24, null, DatabaseFilter.All, 50, null, 2, 0, ct));
            var narrowed = Assert.Single(only.GetProperty("forced_plans").EnumerateArray());
            Assert.Equal("REMOVED", narrowed.GetProperty("state").GetString());
            Assert.False(narrowed.GetProperty("runs_read").GetBoolean());
            Assert.Equal(1, only.GetProperty("total_forces").GetInt32());
            Assert.Equal(1, only.GetProperty("removed_forces").GetInt32());
            return 0;
        });
    }

    /// <summary>The order of the seven forces of the extended seed: DbA 6 is REMOVED with failures, so it trails with DbA 5, and DbB 31 is UNKNOWN_PLAN_NOT_COLLECTED among the standing forces.</summary>
    private static readonly string[] ExtendedOrder =
    [
        "DbZ:40:FAILING", "DbA:10:WORKING", "DbA:20:IGNORED", "DbB:30:NOT_EXERCISED", "DbB:31:UNKNOWN_PLAN_NOT_COLLECTED", "DbA:5:REMOVED", "DbA:6:REMOVED",
    ];

    [Fact]
    public async Task ARemovedForceWithFailures_TrailsEveryStandingForce_IsCountedRemovedNotFailing_AndAnUnknownForceIsStanding()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var whole = Parse(await Call(postgres, 200, 0, ct));
            var listed = Listed(whole);
            Assert.Equal(ExtendedOrder, listed);

            /* DbA 6 has a failure count and is absent from its database's newest capture: REMOVED beats FAILING, so it ranks after every force still in effect. */
            var removedWithFailures = Array.IndexOf(listed, "DbA:6:REMOVED");
            foreach (var standing in listed.Where(s => !s.EndsWith(":FAILING", StringComparison.Ordinal) && !s.EndsWith(":REMOVED", StringComparison.Ordinal)))
                Assert.True(Array.IndexOf(listed, standing) < removedWithFailures, standing + " is listed after the removed force with failures");

            Assert.Equal(7, whole.GetProperty("total_forces").GetInt32());
            Assert.Equal(1, whole.GetProperty("failing_forces").GetInt32());
            Assert.Equal(2, whole.GetProperty("removed_forces").GetInt32());

            /* The unknown force is read from its own page's evidence and sits among the standing forces, after the FAILING one and ahead of both REMOVED ones. */
            var standingPage = Parse(await Call(postgres, 4, 1, ct));
            Assert.Equal(ExtendedOrder.Skip(1).Take(4).ToArray(), Listed(standingPage));
            Assert.Equal(1, standingPage.GetProperty("state_counts_returned").GetProperty("UNKNOWN_PLAN_NOT_COLLECTED").GetInt32());

            var tail = Parse(await Call(postgres, 2, 5, ct));
            Assert.Equal(["DbA:5:REMOVED", "DbA:6:REMOVED"], Listed(tail));
            Assert.All(tail.GetProperty("forced_plans").EnumerateArray(), p => Assert.False(p.GetProperty("runs_read").GetBoolean()));
            Assert.False(tail.GetProperty("has_more").GetBoolean());
            Assert.Equal(1, tail.GetProperty("failing_forces").GetInt32());
            Assert.Equal(2, tail.GetProperty("removed_forces").GetInt32());
            return 0;
        }, extended: true);
    }

    [Fact]
    public async Task TheForceCounts_OfEveryPage_AreTheCountsOfOneFullRead()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var to = DateTime.UtcNow.AddMinutes(1);
            var full = await DarlingForcedPlanStateReader.ReadAsync(postgres, ServerId, DatabaseFilter.All, null, to.AddHours(-24), to, cancellationToken: ct);
            Assert.Equal(full.Plans.Count, full.ForceCount);
            Assert.True(full.FailingForces > 0 && full.RemovedForces > 0 && full.RemovedForces + full.FailingForces < full.ForceCount, "the seed holds failing, removed and standing forces");

            foreach (var limit in new[] { 1, 3 })
            {
                for (var offset = 0; offset < full.ForceCount; offset += limit)
                {
                    var page = Parse(await Call(postgres, limit, offset, ct));
                    Assert.Equal(Math.Min(limit, full.ForceCount - offset), page.GetProperty("forced_plans").GetArrayLength());
                    Assert.Equal(full.ForceCount, page.GetProperty("total_forces").GetInt32());
                    Assert.Equal(full.ForceCount, page.GetProperty("matched_forces").GetInt32());
                    Assert.Equal(full.FailingForces, page.GetProperty("failing_forces").GetInt32());
                    Assert.Equal(full.RemovedForces, page.GetProperty("removed_forces").GetInt32());
                }
            }

            return 0;
        }, extended: true);
    }

    [Fact]
    public async Task AFailingForceInTheLastDatabase_LeadsALimitOnePage_AndIsCountedOnEveryPage()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var first = Parse(await Call(postgres, 1, 0, ct));
            Assert.Equal(["DbZ:40:FAILING"], Listed(first));
            Assert.Equal(1, first.GetProperty("failing_forces").GetInt32());

            /* A later page lists none of it, and the population totals still say it exists. */
            var later = Parse(await Call(postgres, 1, 3, ct));
            Assert.Equal(["DbB:30:NOT_EXERCISED"], Listed(later));
            Assert.Equal(1, later.GetProperty("failing_forces").GetInt32());
            Assert.Equal(1, later.GetProperty("removed_forces").GetInt32());
            Assert.Equal(5, later.GetProperty("total_forces").GetInt32());
            return 0;
        });
    }

    [Fact]
    public async Task AnOffsetPastTheEnd_ListsNothing_AndSaysSo()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var past = Parse(await Call(postgres, 2, 10, ct));
            Assert.False(past.TryGetProperty("status", out _));
            Assert.Empty(Listed(past));
            Assert.Equal(5, past.GetProperty("total_forces").GetInt32());
            Assert.False(past.GetProperty("has_more").GetBoolean());
            Assert.Contains("past the 5", past.GetProperty("page_note").GetString(), StringComparison.Ordinal);
            return 0;
        });
    }

    [Fact]
    public async Task AListedForcesState_IsWhatTheFullReadGivesIt_AndAPageReadsOnlyItsOwnEvidence()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var to = DateTime.UtcNow.AddMinutes(1);
            var from = to.AddHours(-24);
            var full = await DarlingForcedPlanStateReader.ReadAsync(postgres, ServerId, DatabaseFilter.All, null, from, to, cancellationToken: ct);
            var paged = await DarlingForcedPlanStateReader.ReadAsync(postgres, ServerId, DatabaseFilter.All, null, from, to, cancellationToken: ct,
                page: new ForcedPlanPage(1, 2));

            Assert.Equal(5, full.ForceCount);
            Assert.Equal(5, paged.ForceCount);
            /* FAILING DbZ 40 leads the order, so the page after it is DbA 10 and DbA 20. */
            Assert.Equal(["DbA:10", "DbA:20"], paged.Plans.Select(p => p.DatabaseName + ":" + p.PlanId).ToArray());
            foreach (var fact in paged.Plans)
            {
                var same = full.Plans.Single(p => p.DatabaseName == fact.DatabaseName && p.PlanId == fact.PlanId);
                Assert.Equal(same.State, fact.State);
                Assert.Equal(same.ForcedExecutions, fact.ForcedExecutions);
                Assert.Equal(same.OtherPlans.Select(o => (o.PlanId, o.Executions)), fact.OtherPlans.Select(o => (o.PlanId, o.Executions)));
            }

            /* DbZ 40 was first seen before the stored runs begin. The full read measures it, so its stats are incomplete. A page without it does not. */
            Assert.False(full.StatsComplete);
            Assert.True(paged.StatsComplete);
            return 0;
        });
    }
}
