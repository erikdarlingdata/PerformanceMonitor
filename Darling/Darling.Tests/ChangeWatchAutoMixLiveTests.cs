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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.ChangeWatch;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.ChangeWatchLiveTests;

namespace Darling.Tests;

/// <summary>
/// #10246 part 1. A watch that mixes automatic plan correction with another change leaves the queries automatic plan correction acted on out of its duration
/// measure, and a request for a watch whose every change was made inside a declared change window (#9485) is held even when it opens after the window's tail.
/// Part 2: a Query Store hint CE feedback set is automatic like automatic plan correction, and a query's duration counts as moved only when it added 60 seconds.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres (RunAsync), so the class is deliberately NOT [Collection("live-postgres")]. */
public sealed class ChangeWatchAutoMixLiveTests
{
    /* #10246: a duration counts as moved only when it added 60 seconds in the after window, so the lab runs each query 1,000 times as often as its seed says:
       a 3 ms rise on 30,000 executions adds 90 seconds. */
    private const long LabScale = 1_000;

    private static string AutoForce(string query, long id) =>
        $"plan {id} of query {query} in Sales: forced" + ChangeWatchPlanForcing.Suffix("AUTO");

    /// <summary>One Query Store row per ten minutes over an hour from <paramref name="windowStart"/>, six intervals of <paramref name="executionsPerInterval"/> executions.</summary>
    private static async Task SeedQueryStoreAsync(
        NpgsqlConnection c, DateTime windowStart, long queryId, string queryHash, long executionsPerInterval, long avgUs, CancellationToken ct)
    {
        for (var interval = 0; interval < 6; interval++)
        {
            var start = windowStart.AddMinutes(interval * 10);
            await SeedAsync(c, "query_store_stats", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = ChangeWatchDetectionLiveTests.Naive(start.AddMinutes(10)), ["database_name"] = "Sales",
                ["query_id"] = queryId, ["query_hash"] = queryHash, ["plan_id"] = 1L, ["runtime_stats_interval_id"] = (long)interval + 1,
                ["first_execution_time"] = ChangeWatchDetectionLiveTests.Naive(start), ["execution_type_desc"] = "Regular", ["replica_role"] = "PRIMARY",
                ["interval_start_time_utc"] = ChangeWatchDetectionLiveTests.Naive(start), ["interval_end_time_utc"] = ChangeWatchDetectionLiveTests.Naive(start.AddMinutes(10)),
                ["execution_count"] = executionsPerInterval * LabScale, ["avg_duration_us"] = (double)avgUs,
            }, ct);
        }
    }

    /// <summary>Plan cache rows (query_stats) for one query hash: 30 executions in the hour before <paramref name="change"/> at <paramref name="beforeUs"/>, 30 in the hour after at <paramref name="afterUs"/>.</summary>
    private static async Task SeedPlanCacheAsync(NpgsqlConnection c, DateTime change, string queryHash, long beforeUs, long afterUs, CancellationToken ct)
    {
        for (var i = 0; i < 6; i++)
        {
            foreach (var (at, avgUs) in new[] { (change.AddMinutes(-55 + (i * 8)), beforeUs), (change.AddMinutes(5 + (i * 8)), afterUs) })
            {
                await SeedAsync(c, "query_stats", new Dictionary<string, object>
                {
                    ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = ChangeWatchDetectionLiveTests.Naive(at), ["database_name"] = "Sales",
                    ["query_hash"] = queryHash, ["query_plan_hash"] = "0xP1", ["delta_execution_count"] = 5L * LabScale, ["delta_elapsed_time"] = 5L * LabScale * avgUs,
                }, ct);
            }
        }
    }

    /// <summary>
    /// A database-scoped configuration change plus a plan automatic plan correction forced. The queries read for the configuration change are the top queries
    /// by total duration. Query "0xA1" is the one automatic plan correction acted on (Query Store names it query 1) and doubles in both runs. Query "0xB2" is
    /// one it did not touch: it doubles only when <paramref name="otherQueryMoves"/>. On the old code the first run opened a request for "0xA1".
    /// </summary>
    [Theory]
    [InlineData(false, "flat", 0)]
    [InlineData(true, "request_opened", 1)]
    public async Task AMixedWatch_LeavesOutTheQueryAutomaticPlanCorrectionActedOn_FromTheTopQueries(bool otherQueryMoves, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await SeedPlanCacheAsync(h.Connection, change, "0xB2", 1_000, otherQueryMoves ? 4_000 : 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 1, "0xA1", 5, 1_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[]
            {
                new ChangeWatchChange($"database_scoped_config:Sales:MAXDOP:{change:O}", "database_scoped_config", change, "database Sales: MAXDOP changed from 0 to 4", "Sales"),
                new ChangeWatchChange("plan_force:snapshot:Sales:1:10:x", "plan_force", change.AddMinutes(5), AutoForce("1", 10), "Sales", 1, 10),
            }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(expectedRequests, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal(expectedResult, await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Contains("left out 1 query (query 1 in Sales)", json, StringComparison.Ordinal);
            Assert.Equal(otherQueryMoves, json.Contains("query_avg_duration_ms:Sales:0xB2", StringComparison.Ordinal));
            Assert.DoesNotContain("query_avg_duration_ms:Sales:0xA1", json, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// The other arm: a watch of plan changes alone measures the queries the changes name, from Query Store. Automatic plan correction forced query 1 (it doubles)
    /// and a person forced query 2, which doubles only when <paramref name="namedQueryMoves"/>. The query automatic plan correction acted on is not measured.
    /// </summary>
    [Theory]
    [InlineData(false, "flat", 0)]
    [InlineData(true, "request_opened", 1)]
    public async Task AWatchOfPlanChanges_LeavesOutTheQueryAutomaticPlanCorrectionActedOn_FromTheQueriesItNames(bool namedQueryMoves, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 1, "0xA1", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 1, "0xA1", 5, 4_000, ct);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 2, "0xB2", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 2, "0xB2", 5, namedQueryMoves ? 4_000 : 1_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[]
            {
                new ChangeWatchChange("plan_force:snapshot:Sales:1:10:x", "plan_force", change, AutoForce("1", 10), "Sales", 1, 10),
                new ChangeWatchChange("plan_force:snapshot:Sales:2:20:x", "plan_force", change.AddMinutes(5),
                    "plan 20 of query 2 in Sales: forced" + ChangeWatchPlanForcing.Suffix("MANUAL"), "Sales", 2, 20),
            }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(expectedRequests, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal(expectedResult, await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Contains("left out 1 query (query 1 in Sales)", json, StringComparison.Ordinal);
            Assert.DoesNotContain("query_avg_duration_ms:Sales:1\"", json, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// A person's change on a query the engine also touched is still measured. Automatic plan correction had forced plan 5 of query 42 and a person forces plan 6:
    /// the capture records plan 5's unforce typed AUTO (an unforce carries the previous capture's forcing type) and plan 6's force typed MANUAL. Query 42 regresses
    /// past the 60 second floor. The watch opens a request, the query is measured and no query is left out. Before the fix the query was left out.
    /// </summary>
    [Fact]
    public async Task APersonsForce_OnAQueryAutomaticPlanCorrectionUnforced_IsMeasured()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 42, "0xA1", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 42, "0xA1", 5, 4_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[]
            {
                new ChangeWatchChange("plan_force:snapshot:Sales:42:5:x", "plan_force", change, "plan 5 of query 42 in Sales: unforced" + ChangeWatchPlanForcing.Suffix("AUTO"), "Sales", 42, 5),
                new ChangeWatchChange("plan_force:snapshot:Sales:42:6:x", "plan_force", change.AddMinutes(1),
                    "plan 6 of query 42 in Sales: forced" + ChangeWatchPlanForcing.Suffix("MANUAL"), "Sales", 42, 6),
            }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal("request_opened", await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Contains("query_avg_duration_ms:Sales:42", json, StringComparison.Ordinal);
            Assert.DoesNotContain("left out", json, StringComparison.Ordinal);
        });
    }

    private static async Task<long> AddWindowAsync(NpgsqlConnection connection, int[]? serverIds, DateTime startsAt, DateTime endsAt, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO config.investigation_change_windows (server_ids, starts_at, ends_at, reason, declared_by)
VALUES ($1, $2, $3, 'planned change', 'test')
RETURNING window_id", connection);
        command.Parameters.Add(new NpgsqlParameter<int[]?> { TypedValue = serverIds, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startsAt, DateTimeKind.Utc), NpgsqlDbType = NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endsAt, DateTimeKind.Utc), NpgsqlDbType = NpgsqlDbType.TimestampTz });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// The window runs from 140 to 120 minutes ago, so its tail ends 90 minutes ago, and the watch is judged long after that (the request opens "now").
    /// The first change was made 100 minutes ago, inside the tail. The second was made 95 minutes ago (inside) or 85 minutes ago (after the tail).
    /// </summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task AChangeWatchRequest_IsHeld_OnlyWhenEveryChangeWasMadeInsideADeclaredWindow(bool secondChangeInside, bool expectedHeld)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var windowId = await AddWindowAsync(h.Connection, new[] { ServerId }, h.Now.AddMinutes(-140), h.Now.AddMinutes(-120), ct);
            var first = h.Now.AddMinutes(-100);
            await SeedWaitsAsync(h.Connection, first.AddMinutes(-60), 100, ct);
            await SeedWaitsAsync(h.Connection, first, 1000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, await OneChange(first, "max degree of parallelism"), ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, await OneChange(secondChangeInside ? h.Now.AddMinutes(-95) : h.Now.AddMinutes(-85), "cost threshold for parallelism"), ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            var held = await TextAsync(h.Connection, "SELECT held_window_id FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct);
            Assert.Equal(expectedHeld ? windowId.ToString(System.Globalization.CultureInfo.InvariantCulture) : "", held);
        });
    }

    /* ---- #10246 part 2 ---- */

    /// <summary>One capture of one database as the hints collector writes it: the marker row, then one row per hint with the engine's source_desc.</summary>
    private static async Task HintCaptureAsync(
        NpgsqlConnection c, DateTime at, string database, CancellationToken ct, params (long Hint, long Query, string Text, string Source)[] hints)
    {
        await SeedAsync(c, "query_store_hints", new Dictionary<string, object>
        {
            ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = ChangeWatchDetectionLiveTests.Naive(at), ["database_name"] = database,
        }, ct);
        foreach (var (hint, query, text, source) in hints)
        {
            await SeedAsync(c, "query_store_hints", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = ChangeWatchDetectionLiveTests.Naive(at), ["database_name"] = database,
                ["query_hint_id"] = hint, ["query_id"] = query, ["query_hint_text"] = text, ["source_desc"] = source,
            }, ct);
        }
    }

    /// <summary>
    /// A watch of plan changes and hint changes alone: automatic plan correction forced query 1, and a hint on query 2 (text LOOP JOIN) was cleared. Both queries
    /// doubled by more than the floor. When the engine's CE feedback set the hint (the source_desc, in any case) every change is automatic and the watch opens no
    /// request. A person's hint of the SAME text is a person's change, so the watch measures query 2 and opens one. On the old code both opened a request.
    /// </summary>
    [Theory]
    [InlineData("CE feedback", "moved_auto_plan_correction", 0)]
    [InlineData("ce FEEDBACK", "moved_auto_plan_correction", 0)]
    [InlineData("USER", "request_opened", 1)]
    public async Task AWatchOfAutomaticPlanChangesAndClearedHints_OpensNoRequest_OnlyWhenCeFeedbackSetTheHints(string source, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 1, "0xA1", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 1, "0xA1", 5, 4_000, ct);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 2, "0xB2", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 2, "0xB2", 5, 4_000, ct);
            await HintCaptureAsync(h.Connection, change.AddMinutes(-5), "Sales", ct, (7, 2, "OPTION (LOOP JOIN)", source));
            await HintCaptureAsync(h.Connection, change, "Sales", ct);
            var hints = (await h.NewPass().ReadChangesAsync(ServerId, change.AddMinutes(-6), h.Now, ct)).Where(c => c.Kind == "query_store_hint").ToList();
            Assert.Single(hints);
            await h.Store.RecordChangesAsync(ServerId, ServerName,
                hints.Append(new ChangeWatchChange("plan_force:snapshot:Sales:1:10:x", "plan_force", change.AddMinutes(5), AutoForce("1", 10), "Sales", 1, 10)).ToArray(), ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(expectedRequests, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal(expectedResult, await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
        });
    }

    /// <summary>
    /// The hint twin of the plan case: the engine's CE feedback hint on query 42 was dropped (a cleared row, source CE feedback) and a person set another hint on it
    /// (a set row, source USER). Query 42 regresses past the floor, and the person's hint is measured: a request opens and no query is left out.
    /// </summary>
    [Fact]
    public async Task APersonsHint_OnAQueryCeFeedbackDroppedAHintFrom_IsMeasured()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 42, "0xA1", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 42, "0xA1", 5, 4_000, ct);
            await HintCaptureAsync(h.Connection, change.AddMinutes(-5), "Sales", ct, (7, 42, "OPTION (LOOP JOIN)", "CE feedback"));
            await HintCaptureAsync(h.Connection, change, "Sales", ct, (8, 42, "OPTION (MAXDOP 1)", "USER"));
            var hints = (await h.NewPass().ReadChangesAsync(ServerId, change.AddMinutes(-6), h.Now, ct)).Where(c => c.Kind == "query_store_hint").ToList();
            Assert.Equal(2, hints.Count);
            Assert.Equal(1, hints.Count(c => c.IsAutomatic));
            await h.Store.RecordChangesAsync(ServerId, ServerName, hints.ToArray(), ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal("request_opened", await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Contains("query_avg_duration_ms:Sales:42", json, StringComparison.Ordinal);
            Assert.DoesNotContain("left out", json, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// The mixed arm: a database-scoped configuration change plus a hint CE feedback set on query 2 (hash 0xB2) and cleared. Query 2 doubled, and so it is left out of
    /// the top queries, as part 1 leaves out the queries automatic plan correction acted on. A query CE feedback did not touch (0xC3) still counts.
    /// </summary>
    [Theory]
    [InlineData(false, "flat", 0)]
    [InlineData(true, "request_opened", 1)]
    public async Task AMixedWatch_LeavesOutTheQueryCeFeedbackActedOn_FromTheTopQueries(bool otherQueryMoves, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedPlanCacheAsync(h.Connection, change, "0xB2", 1_000, 4_000, ct);
            await SeedPlanCacheAsync(h.Connection, change, "0xC3", 1_000, otherQueryMoves ? 4_000 : 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 2, "0xB2", 5, 1_000, ct);
            await HintCaptureAsync(h.Connection, change.AddMinutes(-5), "Sales", ct, (7, 2, "OPTION (LOOP JOIN)", "CE feedback"));
            await HintCaptureAsync(h.Connection, change, "Sales", ct);
            var hints = (await h.NewPass().ReadChangesAsync(ServerId, change.AddMinutes(-6), h.Now, ct)).Where(c => c.Kind == "query_store_hint").ToList();
            await h.Store.RecordChangesAsync(ServerId, ServerName,
                hints.Append(new ChangeWatchChange($"database_scoped_config:Sales:MAXDOP:{change:O}", "database_scoped_config", change.AddMinutes(2),
                    "database Sales: MAXDOP changed from 0 to 4", "Sales")).ToArray(), ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(expectedRequests, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal(expectedResult, await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Contains("left out 1 query (query 2 in Sales)", json, StringComparison.Ordinal);
            Assert.Equal(otherQueryMoves, json.Contains("query_avg_duration_ms:Sales:0xC3", StringComparison.Ordinal));
            Assert.DoesNotContain("query_avg_duration_ms:Sales:0xB2", json, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// The floor: a query that doubled from a cheap baseline (1 ms to 2.5 ms on 30,000 executions adds 45 seconds) opens no request and the result says a doubling was
    /// below the floor. The same query going to 4 ms adds 90 seconds and does. Both arms: the top queries (a configuration change) and the query a plan change names.
    /// </summary>
    [Theory]
    [InlineData(false, 2_500, "flat", 0)]
    [InlineData(false, 4_000, "request_opened", 1)]
    [InlineData(true, 2_500, "flat", 0)]
    [InlineData(true, 4_000, "request_opened", 1)]
    public async Task AQueryThatDoubledFromACheapBaseline_CountsAsMoved_OnlyWhenItAddedSixtySeconds(bool queryStoreArm, long afterUs, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            if (queryStoreArm)
            {
                await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 2, "0xB2", 5, 1_000, ct);
                await SeedQueryStoreAsync(h.Connection, change, 2, "0xB2", 5, afterUs, ct);
                await h.Store.RecordChangesAsync(ServerId, ServerName, new[]
                {
                    new ChangeWatchChange("plan_force:snapshot:Sales:2:20:x", "plan_force", change, "plan 20 of query 2 in Sales: forced" + ChangeWatchPlanForcing.Suffix("MANUAL"), "Sales", 2, 20),
                }, ct);
            }
            else
            {
                await SeedPlanCacheAsync(h.Connection, change, "0xB2", 1_000, afterUs, ct);
                await h.Store.RecordChangesAsync(ServerId, ServerName, new[]
                {
                    new ChangeWatchChange($"database_scoped_config:Sales:MAXDOP:{change:O}", "database_scoped_config", change, "database Sales: MAXDOP changed from 0 to 4", "Sales"),
                }, ct);
            }

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(expectedRequests, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal(expectedResult, await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Equal(expectedRequests == 0, json.Contains("at least doubled but added under 60 seconds", StringComparison.Ordinal));
        });
    }
}
