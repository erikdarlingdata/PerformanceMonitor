/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using PartialDay = Darling.Tests.QueryStoreRegressionsRecentPartialDayLiveTests;

namespace Darling.Tests;

/// <summary>
/// #14177: after a clear, Query Store gives a query_id to another statement. A baseline older than the text row's first compile
/// belongs to the earlier statement, so the id is not listed. The store is read through every form of the statement: raw, the
/// wide table, latest, the daily totals and the 4-day blocks.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres (inside SeedAsync) and works entirely inside it. */
public sealed class QueryStoreRegressionReusedIdLiveTests
{
    private const int ServerId = 9606;

    /// <summary>First compiled at the window start, four times as slow from there on.</summary>
    private const long Reused = 1;

    /// <summary>First compiled inside the baseline, so the baseline holds runs of both statements.</summary>
    private const long ReusedInsideBaseline = 6;

    /// <summary>Its hash changes at the window start, its first compile lies before the baseline.</summary>
    private const long LivingStatement = 11;

    /// <summary>The text row does not know the first compile.</summary>
    private const long UnknownFirstCompile = 16;

    /// <summary>First compiled at the window start, with Aborted and Exception runs only.</summary>
    private const long ReusedAndFailing = 21;

    /// <summary>First compiled after the window's end, so both sides are of the earlier statement.</summary>
    private const long ReusedAfterTheWindow = 26;

    /// <summary>The earlier statement ran in the baseline and in the window's first two days. The one first compiled after them only fails.</summary>
    private const long ReusedInsideTheWindowAndFailing = 10;

    /// <summary>As <see cref="ReusedInsideTheWindowAndFailing"/>, with no run in the baseline.</summary>
    private const long NewInTheWindowReusedAndFailing = 15;

    /// <summary>First compiled at the window start. The earlier statement failed as often in the baseline as this one does since.</summary>
    private const long ReusedAndFailingAsBefore = 20;

    /// <summary>The earlier statement failed in the baseline and in the window's first two days. The one first compiled after them never fails.</summary>
    private const long FailingUntilReused = 25;

    /// <summary>As <see cref="FailingUntilReused"/>, and the one first compiled after them fails too, at a tenth of the cost per run.</summary>
    private const long FailingBeforeAndAfterReuse = 30;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #14177 live tests.";

    private static string Stamp(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// The seed's store with its window start moved to the midnight where the newest whole 4-day block begins, so each side holds a
    /// whole block on any date. The ids above get four times the cost per run from there on. The returned store shares the
    /// connections of <paramref name="seeded"/>, which the caller disposes.
    /// </summary>
    private static async Task<PartialDay.Store> SeedReusedIdsAsync(PartialDay.Store seeded, CancellationToken ct)
    {
        var recentBlock = PlanRegressionBlock.BlockStart(DateOnly.FromDateTime(seeded.Day0)).AddDays(-PlanRegressionBlock.BlockDays);
        var start = recentBlock.ToDateTime(TimeOnly.MinValue);
        var s = new PartialDay.Store
        {
            Scratch = seeded.Scratch,
            Connection = seeded.Connection,
            Postgres = seeded.Postgres,
            Day0 = seeded.Day0,
            Now = seeded.Now,
            Start = start,
            BaselineStart = start.AddDays(-DarlingQueryStoreRegressionReader.BaselineLookbackDays),
            PartialDay = seeded.PartialDay,
            Through = seeded.Through,
            Margin = seeded.Margin,
            IntervalMinutes = seeded.IntervalMinutes,
        };

        var reusedInside = Stamp(start.AddDays(2));
        var isRecent = $"last_execution_time >= TIMESTAMP '{Stamp(start)}'";
        await ExecAsync(s.Connection, $@"
UPDATE collect.query_store_interval_latest
SET avg_cpu_time_us = CASE WHEN {isRecent} THEN 400000 ELSE 100000 END,
    avg_duration_us = CASE WHEN {isRecent} THEN 440000 ELSE 110000 END,
    query_hash = CASE WHEN {isRecent} THEN '0xBB' ELSE '0xAA' END
WHERE server_id = {ServerId} AND query_id IN ({Reused}, {ReusedInsideBaseline}, {LivingStatement}, {UnknownFirstCompile}, {ReusedAndFailing}, {ReusedAfterTheWindow});

/* The wide table: every Regular interval, and beside each one of the failing ids an Aborted and an Exception row. */
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_text, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id)
SELECT l.collection_time, l.server_id, l.database_name, l.query_id, l.plan_id, o.outcome, l.first_execution_time, l.last_execution_time,
       l.query_text, l.query_hash, CASE WHEN o.outcome = 'Regular' THEN l.execution_count WHEN l.{isRecent} OR l.query_id IN ({ReusedAndFailingAsBefore}, {FailingUntilReused}, {FailingBeforeAndAfterReuse}) THEN 20 ELSE 1 END,
       l.avg_duration_us * f.factor, l.avg_cpu_time_us * f.factor, l.runtime_stats_interval_id
FROM collect.query_store_interval_latest AS l
CROSS JOIN (VALUES ('Regular'), ('Aborted'), ('Exception')) AS o(outcome)
CROSS JOIN LATERAL (SELECT CASE WHEN o.outcome <> 'Regular' AND l.query_id = {FailingBeforeAndAfterReuse} AND l.last_execution_time < TIMESTAMP '{reusedInside}' THEN 10 ELSE 1 END AS factor) AS f
WHERE l.server_id = {ServerId}
AND   (o.outcome = 'Regular' OR l.query_id IN ({ReusedAndFailing}, {ReusedAndFailingAsBefore}, {FailingBeforeAndAfterReuse})
       OR (l.query_id = {FailingUntilReused} AND l.last_execution_time < TIMESTAMP '{reusedInside}')
       OR (l.query_id IN ({ReusedInsideTheWindowAndFailing}, {NewInTheWindowReusedAndFailing}) AND l.last_execution_time >= TIMESTAMP '{reusedInside}'));

DELETE FROM collect.query_store_interval_wide
WHERE server_id = {ServerId} AND query_id = {ReusedAndFailing} AND execution_type_desc = 'Regular';
DELETE FROM collect.query_store_interval_latest
WHERE server_id = {ServerId} AND query_id = {ReusedAndFailing};

DELETE FROM collect.query_store_interval_wide
WHERE server_id = {ServerId} AND query_id IN ({ReusedInsideTheWindowAndFailing}, {NewInTheWindowReusedAndFailing}) AND execution_type_desc = 'Regular'
AND   (last_execution_time >= TIMESTAMP '{reusedInside}' OR (query_id = {NewInTheWindowReusedAndFailing} AND NOT {isRecent}));
DELETE FROM collect.query_store_interval_latest
WHERE server_id = {ServerId} AND query_id IN ({ReusedInsideTheWindowAndFailing}, {NewInTheWindowReusedAndFailing})
AND   (last_execution_time >= TIMESTAMP '{reusedInside}' OR (query_id = {NewInTheWindowReusedAndFailing} AND NOT {isRecent}));

DELETE FROM collect.query_store_text
WHERE server_id = {ServerId} AND query_id IN ({Reused}, {ReusedInsideBaseline}, {LivingStatement}, {UnknownFirstCompile}, {ReusedAndFailing}, {ReusedAfterTheWindow}, {ReusedInsideTheWindowAndFailing}, {NewInTheWindowReusedAndFailing}, {ReusedAndFailingAsBefore}, {FailingUntilReused}, {FailingBeforeAndAfterReuse});
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen, first_compiled)
SELECT DISTINCT w.server_id, w.database_name, w.query_id, 'SELECT ' || w.query_id, TIMESTAMP '{Stamp(s.Now)}',
       CASE w.query_id
           WHEN {ReusedInsideBaseline} THEN TIMESTAMP '{Stamp(start.AddDays(-2))}'
           WHEN {LivingStatement} THEN TIMESTAMP '{Stamp(s.BaselineStart.AddDays(-1))}'
           WHEN {UnknownFirstCompile} THEN NULL
           WHEN {ReusedAfterTheWindow} THEN TIMESTAMP '{Stamp(s.Now.AddDays(1))}'
           WHEN {ReusedInsideTheWindowAndFailing} THEN TIMESTAMP '{reusedInside}'
           WHEN {NewInTheWindowReusedAndFailing} THEN TIMESTAMP '{reusedInside}'
           WHEN {FailingUntilReused} THEN TIMESTAMP '{reusedInside}'
           WHEN {FailingBeforeAndAfterReuse} THEN TIMESTAMP '{reusedInside}'
           ELSE TIMESTAMP '{Stamp(start)}' END
FROM collect.query_store_interval_wide AS w
WHERE w.server_id = {ServerId}
AND   w.query_id IN ({Reused}, {ReusedInsideBaseline}, {LivingStatement}, {UnknownFirstCompile}, {ReusedAndFailing}, {ReusedAfterTheWindow}, {ReusedInsideTheWindowAndFailing}, {NewInTheWindowReusedAndFailing}, {ReusedAndFailingAsBefore}, {FailingUntilReused}, {FailingBeforeAndAfterReuse});

/* The raw fallback reads the same rows from query_store_stats. */
INSERT INTO collect.query_store_stats
(collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
 last_execution_time, query_text, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id)
SELECT row_number() OVER (ORDER BY w.query_id, w.plan_id, w.runtime_stats_interval_id, w.execution_type_desc), w.collection_time, w.server_id, 'qspartial',
       w.database_name, w.query_id, w.plan_id, w.execution_type_desc, w.first_execution_time, w.last_execution_time, w.query_text, w.query_hash,
       w.execution_count, w.avg_duration_us, w.avg_cpu_time_us, w.runtime_stats_interval_id
FROM collect.query_store_interval_wide AS w
WHERE w.server_id = {ServerId};

/* Every day and block is built again from the changed rows. */
DELETE FROM collect.plan_regression_block WHERE server_id = {ServerId};
DELETE FROM collect.plan_regression_block_built WHERE server_id = {ServerId};
DELETE FROM collect.plan_regression_daily WHERE server_id = {ServerId};
DELETE FROM collect.plan_regression_daily_built WHERE server_id = {ServerId};", ct);
        await s.RebuildAsync(ct);
        await ExecAsync(s.Connection, "ANALYZE collect.query_store_interval_latest; ANALYZE collect.query_store_interval_wide; ANALYZE collect.query_store_stats; ANALYZE collect.plan_regression_daily", ct);
        return s;
    }

    /// <summary>The plan of each form of the statement over the store.</summary>
    private static async Task<List<(string Form, QueryStoreRegressionBaseline.Plan Plan, bool Wide)>> FormsAsync(PartialDay.Store s, CancellationToken ct)
    {
        QueryStoreRegressionBaseline.Plan blocks;
        await using (var transaction = await s.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            blocks = await QueryStoreRegressionBaseline.ResolveAsync(
                s.Connection, transaction, ServerId, s.BaselineStart, s.Start, 60, null, ct, windowEnd: s.Now, takeBlocks: true);
            await transaction.RollbackAsync(ct);
        }

        Assert.True(QueryStoreRegressionBaseline.TakesRunBlocks(blocks), "the baseline arm takes no block");
        Assert.True(QueryStoreRegressionBaseline.TakesRecentBlocks(blocks), "the recent arm takes no block");

        var daily = await PartialDay.ResolveAsync(s, ct);
        Assert.True(daily.BuiltDayCount > 0 && QueryStoreRegressionBaseline.ReadsRecentDays(daily), "an arm takes no daily totals");
        Assert.False(QueryStoreRegressionBaseline.TakesRunBlocks(daily) || QueryStoreRegressionBaseline.TakesRecentBlocks(daily), "the daily form takes a block");

        var live = QueryStoreRegressionBaseline.AllLive(s.Start);
        return
        [
            ("blocks", blocks, true),
            ("daily totals", daily, true),
            ("latest with baseline daily totals", daily with { RecentDays = [] }, true),
            ("latest", live with { RegularFromLatest = true }, true),
            ("wide", live, true),
            ("raw with baseline daily totals", daily with { RecentDays = [] }, false),
            ("raw", live, false),
        ];
    }

    /// <summary>The answer of each form of the statement over the store.</summary>
    private static async Task<List<(string Form, List<DarlingQueryStoreRegressionReader.RegressionRow> Rows)>> ReadEveryFormAsync(PartialDay.Store s, CancellationToken ct)
    {
        var answers = new List<(string, List<DarlingQueryStoreRegressionReader.RegressionRow>)>();
        foreach (var (form, plan, wide) in await FormsAsync(s, ct))
        {
            if (wide)
            {
                await using var tableCommand = PartialDay.Command(s, s.Connection, plan, s.Margin);
                answers.Add((form, await ReadAsync(tableCommand, ct)));
                continue;
            }

            await using var command = new NpgsqlCommand(
                DarlingQueryStoreRegressionReader.BuildSql(wide: false, useDailyTotals: plan.BuiltDayCount > 0), s.Connection) { CommandTimeout = 300 };
            DarlingQueryStoreRegressionReader.AddParameters(command, ServerId, s.Start, s.Now, DatabaseFilter.All, 5000, s.BaselineStart, plan);
            answers.Add((form, await ReadAsync(command, ct)));
        }

        return answers;
    }

    private static async Task<List<DarlingQueryStoreRegressionReader.RegressionRow>> ReadAsync(NpgsqlCommand command, CancellationToken ct)
    {
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await DarlingQueryStoreRegressionReader.ReadRowsAsync(reader, ct);
    }

    [Fact]
    public async Task AnIdWithAnotherStatementInTheBaseline_IsListedForItsFailuresOnly_AndEveryOtherOneIs_OnEveryForm()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var seeded = await PartialDay.SeedAsync(15 * 60, 60, ct);
        var s = await SeedReusedIdsAsync(seeded, ct);

        /* The Aborted and the Exception rows hold the same figures, so one group stands for both. */
        long ownFailures;
        double ownCpuMs;
        await using (var own = new NpgsqlCommand($@"
SELECT CAST(SUM(execution_count) AS bigint), CAST(SUM(avg_cpu_time_us * execution_count) / SUM(execution_count) / 1000.0 AS double precision)
FROM collect.query_store_interval_wide
WHERE server_id = {ServerId} AND query_id = {FailingBeforeAndAfterReuse} AND execution_type_desc = 'Aborted'
AND   last_execution_time >= TIMESTAMP '{Stamp(s.Start.AddDays(2))}'", s.Connection))
        await using (var reader = await own.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            ownFailures = reader.GetInt64(0);
            ownCpuMs = reader.GetDouble(1);
        }

        var wrong = new List<string>();
        foreach (var (form, rows) in await ReadEveryFormAsync(s, ct))
        {
            if (rows.SingleOrDefault(r => r.QueryId == FailingBeforeAndAfterReuse) is { } both
                && new[] { both.Aborted, both.Exception }.Any(g => g?.RecentCount != ownFailures || Math.Abs((g.RecentCpuMs ?? 0) - ownCpuMs) > 0.01))
            {
                wrong.Add($"{form}: id {both.QueryId} should hold {ownFailures} failed runs of {ownCpuMs} ms of each kind, got {both}");
            }

            foreach (var id in new[] { Reused, ReusedInsideBaseline, FailingUntilReused })
            {
                if (rows.SingleOrDefault(r => r.QueryId == id) is { } row)
                {
                    wrong.Add($"{form}: reused id {id} is listed for '{row.RegressionReason}', baseline runs {row.BaselineExecCount}");
                }
            }

            foreach (var (id, text) in new[]
            {
                (LivingStatement, "SELECT 11"), (UnknownFirstCompile, "SELECT 16"), (ReusedAfterTheWindow, QueryStoreTextStore.TextNotKept),
            })
            {
                var row = rows.SingleOrDefault(r => r.QueryId == id);
                if (row is not { RegressionReason: "cost", BaselineExecCount: > 0, BaselineCpuMs: 100, RecentCpuMs: 400 } || row.QueryTextSample != text)
                {
                    wrong.Add($"{form}: id {id} should be a cost regression from 100 to 400 ms with the text '{text}', got {row?.ToString() ?? "no row"}");
                }
            }

            /* The failures are the current statement's, so the row carries its text and no figure of the earlier statement's baseline. */
            foreach (var id in new[] { NewInTheWindowReusedAndFailing, ReusedAndFailing, ReusedInsideTheWindowAndFailing, ReusedAndFailingAsBefore, FailingBeforeAndAfterReuse })
            {
                var failing = rows.SingleOrDefault(r => r.QueryId == id);
                if (failing is not
                    {
                        RegressionReason: "timeouts,errors", Severity: "HIGH", BaselineExecCount: 0, BaselinePlanCount: 0,
                        BaselineCpuMs: 0, BaselineDurationMs: 0, CpuRegressionPercent: null, DurationRegressionPercent: null,
                        Aborted: { BaselineCount: 0, BaselineCpuMs: null, BaselineDurationMs: null, RecentCount: > 0 },
                        Exception: { BaselineCount: 0, BaselineCpuMs: null, BaselineDurationMs: null, RecentCount: > 0 },
                    }
                    || failing.RecentExecCount > 0 == (id == ReusedAndFailing)
                    || failing.QueryTextSample != $"SELECT {id}")
                {
                    wrong.Add($"{form}: id {id} should be listed for timeouts and errors with its current text and no baseline, got {failing?.ToString() ?? "no row"}");
                }
            }

            if (rows.Any(r => r.TotalCount != rows.Count))
            {
                wrong.Add($"{form}: {rows.Count} rows listed, total {rows[0].TotalCount}");
            }
        }

        Assert.True(wrong.Count == 0, string.Join(Environment.NewLine, wrong));
    }

    /// <summary>The first compile is looked up once for each row that can be listed: every listed one, the two reused ids with a cost rise, and the one whose failures are all the earlier statement's.</summary>
    [Fact]
    public async Task TheReusedIdLookup_RunsOncePerRowThatCanBeListed()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var seeded = await PartialDay.SeedAsync(15 * 60, 60, ct);
        var s = await SeedReusedIdsAsync(seeded, ct);
        var (_, plan, _) = (await FormsAsync(s, ct))[0];

        int listed;
        await using (var read = PartialDay.Command(s, s.Connection, plan, s.Margin))
        {
            listed = (await ReadAsync(read, ct)).Count;
        }

        await using var explain = PartialDay.Command(s, s.Connection, plan, s.Margin, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) ");
        var lookups = new List<long>();
        var node = "";
        await using (var reader = await explain.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var line = reader.GetString(0);
                if (line.Contains("loops=", StringComparison.Ordinal))
                {
                    node = line;
                }
                else if (line.Contains("Filter:", StringComparison.Ordinal) && line.Contains("first_compiled >", StringComparison.Ordinal))
                {
                    lookups.Add(long.Parse(node[(node.LastIndexOf("loops=", StringComparison.Ordinal) + 6)..].TrimEnd(')'), CultureInfo.InvariantCulture));
                }
            }
        }

        TestContext.Current.TestOutputHelper?.WriteLine($"lookup loops {string.Join(", ", lookups)}, rows listed {listed}");
        Assert.Equal([listed + 3L], lookups);
    }

    /// <summary>#14517: where the window's only query has a reused id, every form counts it as having no baseline, and its database too.</summary>
    [Fact]
    public async Task AWindowWhoseOnlyQueryHasAReusedId_HasNoBaseline_OnEveryForm()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var seeded = await PartialDay.SeedAsync(15 * 60, 60, ct);
        var s = await SeedReusedIdsAsync(seeded, ct);
        foreach (var table in new[] { "query_store_interval_latest", "query_store_interval_wide", "query_store_stats", "plan_regression_daily", "plan_regression_block" })
        {
            await ExecAsync(s.Connection, $"DELETE FROM collect.{table} WHERE server_id = {ServerId} AND query_id <> {Reused}", ct);
        }

        var wrong = new List<string>();
        foreach (var (form, plan, wide) in await FormsAsync(s, ct))
        {
            await using var command = new NpgsqlCommand(DarlingQueryStoreRegressionReader.UncomparedSqlFor(plan, wide), s.Connection) { CommandTimeout = 300 };
            DarlingQueryStoreRegressionReader.AddParameters(command, ServerId, s.Start, s.Now, DatabaseFilter.All, 5000, s.BaselineStart, plan);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var databases = new List<(bool HasBaseline, long Queries)>();
            while (await reader.ReadAsync(ct))
            {
                databases.Add((reader.GetBoolean(1), reader.GetInt64(2)));
            }

            if (databases is not [(false, 1)])
            {
                wrong.Add($"{form}: expected one database with no baseline and 1 query, got {string.Join(", ", databases)}");
            }
        }

        Assert.True(wrong.Count == 0, string.Join(Environment.NewLine, wrong));
    }
}
