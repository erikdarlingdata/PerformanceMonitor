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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6750 part 2: on the table path each arm of the regressions read starts where its own table proves complete history. The store
/// here is the large production store's shape at hours_back 168: raw query_store_stats keeps less than the recent window (its floor
/// is after the window start), the wide table keeps about 2 days before the window, and query_store_interval_latest keeps more than
/// the whole baseline. Before the fix every arm bound max(baseline start, raw's floor), so the cost baseline was empty and a query
/// whose CPU went from 1 ms to 5 ms was never flagged. Seeded through the real write path, with the daily days built.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test reaches DARLING_TEST_PG only to CREATE and DROP its own
   database through ScratchPostgres. It shares the gap-cache collection with the other regressions table tests, because the gate's
   cadence check reads a process-wide cache. */
[Collection("gap-cache-serial")]
public sealed class QueryStoreRegressionsPerArmStartLiveTests
{
    private const int ServerId = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
    private const string Db = "qsArm";
    internal const string ServerName = "qsarm";
    internal const long CostQuery = 61;
    private const long TimeoutQuery = 62;
    private const long NewQuery = 63;
    private const string NewDb = "qsArmNew";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    internal sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }
        public DateTime Now { get; init; }
        public DateTime RawFloor { get; set; }
        public DateTime WideFloor { get; set; }
        public DateTime LatestFloor { get; set; }

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    /// <summary>
    /// 16 days of <see cref="CostQuery"/>: one Regular interval every 6 hours at 1 ms CPU up to 7 days before now, then at
    /// <paramref name="recentCpuUs"/> through the recent 7 days. One more interval sits 2 days before the baseline start's midnight, so
    /// latest's floor is more than a day before the baseline. <see cref="TimeoutQuery"/> has 10 Aborted runs 12 hours before the window
    /// and 50 every 12 hours inside it. Each day is its own collection, so raw's chunks age with the rows. Then raw's chunks older than 5 days are
    /// dropped (raw's floor is after the window start), and the wide table is purged below 2 days before the window start.
    /// <paramref name="latestFloorAfterBaseline"/> also deletes latest's rows below 3 days after the baseline start, so latest's own
    /// floor sets the cost start. <paramref name="newInWindow"/> adds <see cref="NewQuery"/>, which ran only in the window, to <see cref="Db"/>
    /// and to <see cref="NewDb"/>, on a closed day and on the newest one.
    /// </summary>
    internal static async Task<Rig> StartAsync(CancellationToken ct, long recentCpuUs = 5_000, bool latestFloorAfterBaseline = false, bool timeouts = true, bool newInWindow = false)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #6750 live tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "TimescaleDB must be enabled on the test cluster");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        /* #11272: the reads end at the product's own clock, so the seeds take one NowNotAfterReal() instant, never a test clock ahead of it. */
        var now = LiveClock.NowNotAfterReal();
        var rig = new Rig { Scratch = scratch, Connection = connection, Postgres = postgres, Now = now };

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, $@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, '{ServerName}', '{ServerName}', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", null, ct);

        /* #7167: a collecting server has a recent SUCCESS run, and a regression read that finds nothing for a server with none answers
           unavailable ("offline") instead of the all-clear this class asserts. */
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, $@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT COALESCE(MAX(log_id), 0) + 1, @server_id, '{ServerName}', 'query_store_intervals', now() - interval '2 minutes', 12, 'SUCCESS', 0 FROM collection_log;", null, ct);

        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName + "-host", CollectionTime = DateTime.SpecifyKind(now, DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName + "-host" },
            ConnectionString = "Server=" + ServerName + "-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = ServerName + "-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };

        long intervalId = 67_500;
        QueryStoreCollector.Row Row(long queryId, DateTime lastRun, long count, long cpuUs, string outcome = "Regular", string database = Db)
        {
            intervalId++;
            return new QueryStoreCollector.Row
            {
                DatabaseName = database,
                QueryId = queryId,
                PlanId = queryId + 91,
                ExecutionTypeDesc = outcome,
                FirstExecutionTime = lastRun.AddMinutes(-50),
                LastExecutionTime = lastRun,
                QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
                QueryPlanHash = "0x" + (queryId + 91).ToString("X8", CultureInfo.InvariantCulture),
                QueryText = "SELECT " + queryId.ToString(CultureInfo.InvariantCulture),
                ExecutionCount = count,
                AvgCpuTimeUs = cpuUs,
                AvgDurationUs = cpuUs * 2,
                AvgLogicalIoReads = 100,
                IsForcedPlan = false,
                ForceFailureCount = 0,
                RuntimeStatsIntervalId = intervalId,
                IntervalStartTimeUtc = lastRun.AddMinutes(-60),
            };
        }

        var windowStart = now.AddHours(-168);
        var baselineMidnight = windowStart.AddDays(-7).Date;
        var rows = new List<QueryStoreCollector.Row> { Row(CostQuery, baselineMidnight.AddDays(-2).AddHours(1), 10, 1_000) };
        for (var t = now.AddDays(-16).AddHours(3); t < now.AddHours(-1); t = t.AddHours(6))
        {
            rows.Add(Row(CostQuery, t, 10, t < windowStart ? 1_000 : recentCpuUs));
        }

        rows.Add(Row(TimeoutQuery, windowStart.AddHours(-12), 10, 30_000_000, "Aborted"));
        for (var t = windowStart.AddHours(12); timeouts && t < now.AddHours(-1); t = t.AddHours(12))
        {
            rows.Add(Row(TimeoutQuery, t, 50, 30_000_000, "Aborted"));
        }

        foreach (var database in newInWindow ? new[] { Db, NewDb } : [])
        {
            rows.Add(Row(NewQuery, now.AddDays(-3), 10, 9_000_000, database: database));
            rows.Add(Row(NewQuery, now.AddHours(-2), 10, 9_000_000, database: database));
        }

        /* One collection per day: each batch is collected ten minutes after its last interval. */
        foreach (var day in rows.GroupBy(r => r.LastExecutionTime!.Value.Date).OrderBy(g => g.Key))
        {
            var collected = day.Max(r => r.LastExecutionTime!.Value).AddMinutes(10);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, day.ToList(), server, DateTime.SpecifyKind(collected, DateTimeKind.Unspecified), context, ct);
        }

        /* A healthy collection log and coverage claims older than every seeded row, as on a store that has filled for weeks. */
        await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, ServerId, now.AddDays(-20), now.AddMinutes(-30), null, null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(connection, now.AddDays(-20), ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection,
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", now.AddDays(-20), ct);
        await PlanRegressionDaily.RunTickAsync(postgres, now, NullLogger.Instance, ct);

        /* Raw keeps less than the recent window, and the wide table keeps about 2 days before it. */
        await QueryStoreIntervalWideBelowFloorLiveTests.DropRawChunksOlderThanAsync(
            new QueryStoreIntervalWideBelowFloorLiveTests.Rig { Scratch = scratch, Connection = connection, Postgres = postgres }, now.AddDays(-5), ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.PurgeTableAsync(connection, windowStart.AddDays(-2), ct);
        if (latestFloorAfterBaseline)
        {
            await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection,
                "DELETE FROM collect.query_store_interval_latest WHERE server_id = @server_id AND first_execution_time < @cutoff", baselineMidnight.AddDays(3), ct);
        }

        /* Every floor is read back from the store, not derived from a chunk boundary. */
        rig.RawFloor = (DateTime)(await QueryStoreIntervalWideBelowFloorLiveTests.ScalarAsync(connection, QueryStoreIntervalWideBelowFloorLiveTests.ChunkFloorSql, ct))!;
        rig.WideFloor = (DateTime)(await QueryStoreIntervalWideBelowFloorLiveTests.ScalarAsync(connection, QueryStoreIntervalWide.PlainTableFloorSql.Replace("$1", "@server_id", StringComparison.Ordinal), ct))!;
        rig.LatestFloor = (DateTime)(await QueryStoreIntervalWideBelowFloorLiveTests.ScalarAsync(connection, QueryStoreIntervalLatest.PlainTableFloorSql.Replace("$1", "@server_id", StringComparison.Ordinal), ct))!;
        Assert.True(rig.RawFloor > windowStart.AddHours(2), $"raw's floor {rig.RawFloor:o} should be after the window start {windowStart:o}");
        Assert.True(rig.WideFloor >= windowStart.AddDays(-2) && rig.WideFloor < windowStart.AddDays(-1), $"the wide floor {rig.WideFloor:o} should be about 2 days before the window start {windowStart:o}");
        return rig;
    }

    private static DateTime Instant(JsonElement payload, string key) =>
        DateTime.Parse(payload.GetProperty(key).GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

    private static string Z(DateTime instant) => McpHelpers.FormatEffectiveStart(instant);

    /// <summary>The core case: at 168 hours the query whose CPU went from 1 ms to 5 ms is flagged for cost, and the payload names
    /// each arm's start and the table that served it. Before the fix there was no cost row at all.</summary>
    [Fact]
    public async Task At168Hours_CostComparesAgainstLatestsFullBaseline_AndTimeoutsAgainstTheWideTablesShorterOne()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        var hit = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168, limit: 30)).RootElement;
        Assert.Equal("interval_table", hit.GetProperty("history_source").GetString());
        var baselineStart = Instant(hit, "baseline_start");
        var baselineEnd = Instant(hit, "baseline_end");

        /* The cost baseline starts at the requested start's midnight (a baseline of 7 to 8 days), the failure baseline at the wide
           table's floor plus the purge-edge margin. */
        var costStart = baselineStart.Date;
        var failureStart = rig.WideFloor + QueryStoreIntervalWide.PurgeEdgeMargin;
        Assert.Equal(Z(costStart), hit.GetProperty("cost_baseline_start").GetString());
        Assert.Equal(Z(failureStart), hit.GetProperty("failure_baseline_start").GetString());
        Assert.Equal(Z(failureStart), hit.GetProperty("effective_start").GetString());
        Assert.True(hit.GetProperty("window_truncated").GetBoolean());
        var note = hit.GetProperty("truncation_note").GetString()!;
        Assert.Contains(Z(costStart), note, StringComparison.Ordinal);
        Assert.Contains(Z(failureStart), note, StringComparison.Ordinal);
        /* #7729: the page prints this note, so it names how far back each comparison reaches and no store table. */
        Assert.DoesNotContain("query_store_interval", note, StringComparison.Ordinal);

        var regressions = hit.GetProperty("regressions").EnumerateArray().ToList();
        var cost = Assert.Single(regressions, r => r.GetProperty("query_id").GetInt64() == CostQuery);
        Assert.Equal("cost", cost.GetProperty("regression_reason").GetString());
        Assert.InRange(cost.GetProperty("baseline_cpu_ms").GetDouble(), 0.99, 1.01);
        Assert.InRange(cost.GetProperty("recent_cpu_ms").GetDouble(), 4.99, 5.01);
        /* The recent window is whole again: 4 intervals a day for 7 days, not only the days after raw's floor. */
        Assert.InRange(cost.GetProperty("recent_exec_count").GetInt64(), 260, 290);

        /* The failure rates divide by the hours from the failure arm's own start, not by 168 hours. */
        var timeouts = Assert.Single(regressions, r => r.GetProperty("query_id").GetInt64() == TimeoutQuery);
        Assert.Equal("timeouts", timeouts.GetProperty("regression_reason").GetString());
        Assert.Equal(10, timeouts.GetProperty("baseline_aborted_count").GetInt64());
        var failureHours = (baselineEnd - failureStart).TotalHours;
        Assert.InRange(timeouts.GetProperty("baseline_aborted_per_hour").GetDouble(), Math.Round(10 / failureHours, 2) - 0.01, Math.Round(10 / failureHours, 2) + 0.01);
    }

    /// <summary>Nothing regressed, on a store whose raw tier holds no row before the window. The latest table holds the baseline, so
    /// the answer is the all-clear, not "no baseline" (raw's coverage probe answered that before the fix).</summary>
    [Fact]
    public async Task At168Hours_NothingRegressed_IsTheAllClear_NotNoBaseline()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, recentCpuUs: 1_000, timeouts: false);
        await using (var connection = await rig.Postgres.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_store", DateTime.UtcNow.AddHours(-170), DateTime.UtcNow, ct);
        }

        var clear = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168)).RootElement;
        Assert.Equal("empty", clear.GetProperty("status").GetString());
        Assert.DoesNotContain("no baseline", clear.GetProperty("message").GetString()!, StringComparison.OrdinalIgnoreCase);
        /* The hints carry the table read's notice: the instant from which every arm is complete. */
        Assert.Equal(Z(rig.WideFloor + QueryStoreIntervalWide.PurgeEdgeMargin), clear.GetProperty("hints").GetProperty("effective_start").GetString());
    }

    /// <summary>#14517: on the table path the queries new in the window are counted and the database with no baseline is named.</summary>
    [Fact]
    public async Task At168Hours_QueriesAndADatabaseNewInTheWindow_AreNamedBesideTheAllClear()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, recentCpuUs: 1_000, timeouts: false, newInWindow: true);
        await using (var connection = await rig.Postgres.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_store", DateTime.UtcNow.AddHours(-170), DateTime.UtcNow, ct);
        }

        var answer = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168)).RootElement;
        Assert.Equal("empty", answer.GetProperty("status").GetString());
        Assert.Equal(2, answer.GetProperty("hints").GetProperty("queries_without_baseline").GetInt64());
        Assert.Equal(NewDb, Assert.Single(answer.GetProperty("hints").GetProperty("databases_not_compared").EnumerateArray()).GetString());
        Assert.Contains(NewDb, answer.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("this is the all-clear", answer.GetProperty("message").GetString()!, StringComparison.Ordinal);

        var compared = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168, NewDb)).RootElement;
        Assert.Equal("unavailable", compared.GetProperty("status").GetString());
    }

    /// <summary>#14589: the monitor's own statements decide neither that a database ran in the window nor that it has a baseline, with the
    /// text test and with the key table.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheMonitorsOwnStatements_DecideNeitherThatADatabaseRan_NorThatItHasABaseline(bool keysReady)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, recentCpuUs: 1_000, timeouts: false, newInWindow: true);
        await using var connection = await rig.Postgres.OpenConnectionAsync(ct);
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_store", DateTime.UtcNow.AddHours(-170), DateTime.UtcNow, ct);
        if (keysReady)
        {
            Assert.NotNull(await QueryStoreSelfKeys.BackfillAsync(connection, ct));
        }

        Assert.Equal(keysReady, await QueryStoreSelfKeys.ReadyAsync(connection, null, 30, ct));

        async Task SetTextAsync(long queryId, bool own) => await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1, $2, $3, $4, now())
ON CONFLICT (server_id, database_name, query_id) DO UPDATE SET query_sql_text = EXCLUDED.query_sql_text",
            ServerId, Db, queryId, own ? "/* " + QueryStoreSelfStatement.Marker + " */ SELECT 1" : "SELECT 1");

        var answers = new List<string>();
        async Task AskAsync(string what)
        {
            var answer = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168)).RootElement;
            var hints = answer.GetProperty("hints");
            var named = string.Join(",", hints.GetProperty("databases_not_compared").EnumerateArray().Select(d => d.GetString()));
            answers.Add($"{what}: {answer.GetProperty("status").GetString()}, {hints.GetProperty("queries_without_baseline").GetInt64()}, {named}");
        }

        /* Every seeded query with a baseline is the monitor's, the one that only timed out before the window included. */
        await SetTextAsync(TimeoutQuery, own: true);
        await SetTextAsync(CostQuery, own: true);
        await SetTextAsync(NewQuery, own: false);
        await AskAsync("another query ran");

        await SetTextAsync(NewQuery, own: true);
        await AskAsync("only the monitor ran");

        /* The query with a baseline did not run in the window. */
        await SetTextAsync(NewQuery, own: false);
        var windowStart = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-169), DateTimeKind.Unspecified);
        foreach (var (table, column) in new[]
        {
            ("query_store_stats", "last_execution_time"), ("query_store_interval_latest", "last_execution_time"), ("query_store_interval_wide", "last_execution_time"),
            ("plan_regression_daily", "last_exec"), ("plan_regression_block", "last_exec"),
        })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM collect.{table} WHERE server_id = $1 AND query_id = $2 AND {column} >= $3", ServerId, CostQuery, windowStart);
        }

        await AskAsync("its baseline is the monitor's and did not run");
        await SetTextAsync(CostQuery, own: false);
        await AskAsync("its baseline is another query's");

        Assert.Equal(
            [
                $"another query ran: unavailable, 2, {Db},{NewDb}",
                $"only the monitor ran: unavailable, 1, {NewDb}",
                $"its baseline is the monitor's and did not run: unavailable, 2, {Db},{NewDb}",
                $"its baseline is another query's: empty, 2, {NewDb}",
            ],
            answers);
    }

    /// <summary>#14517: the second statement reads every text row and the main one only a flagged query's, so a fault in the text read fails
    /// the second alone. The all-clear stands and says what could not be read. A cancelled request still cancels.</summary>
    [Fact]
    public async Task TheAllClear_WhenTheUncomparedReadFails_StandsAndSaysSo_AndACancelStillCancels()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, recentCpuUs: 1_000, timeouts: false);
        await using var connection = await rig.Postgres.OpenConnectionAsync(ct);
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_store", DateTime.UtcNow.AddHours(-170), DateTime.UtcNow, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $@"
DELETE FROM collect.query_store_text;
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen, first_compiled)
VALUES ({ServerId}, '{Db}', {CostQuery}, 'SELECT 61', now(), TIMESTAMP '2020-01-01');
ALTER TABLE collect.query_store_text RENAME TO query_store_text_kept;
CREATE FUNCTION collect.text_fault() RETURNS timestamp LANGUAGE plpgsql VOLATILE AS $f$ BEGIN RAISE EXCEPTION 'text fault'; END $f$;
CREATE VIEW collect.query_store_text AS
SELECT server_id, database_name, query_id, query_sql_text, query_hash, last_seen, collect.text_fault() AS first_compiled FROM collect.query_store_text_kept;");

        var answer = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168, cancellationToken: ct)).RootElement;
        Assert.Equal("empty", answer.GetProperty("status").GetString());
        Assert.StartsWith($"No query on {ServerName} regressed", answer.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.Contains(QueryStoreRegressionRules.NotComparedUnreadSentence, answer.GetProperty("message").GetString()!, StringComparison.Ordinal);
        var hints = answer.GetProperty("hints");
        Assert.True(hints.GetProperty(QueryStoreRegressionRules.NotComparedUnreadHint).GetBoolean());
        Assert.False(hints.TryGetProperty("queries_without_baseline", out _));
        Assert.False(hints.TryGetProperty("databases_not_compared", out _));

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE OR REPLACE FUNCTION collect.text_fault() RETURNS timestamp LANGUAGE plpgsql VOLATILE AS $f$ BEGIN PERFORM pg_sleep(60); RETURN NULL; END $f$;");
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var cancelled = DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168, cancellationToken: cancel.Token);
        await TestWait.UntilAsync(async () =>
        {
            await using var sleeping = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event = 'PgSleep')", connection);
            return (bool)(await sleeping.ExecuteScalarAsync(ct))!;
        }, "the second statement to reach the text read", TimeSpan.FromSeconds(30), ct);
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
    }

    /// <summary>Latest's own floor sets the cost start when it is later than the baseline start: the floor clause
    /// <c>LatestCoversRegularArms</c> gained, so no Regular row older than latest still holds is assumed.</summary>
    [Fact]
    public async Task At168Hours_ALatestFloorInsideTheBaseline_StartsTheCostBaselineAMarginAfterIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, latestFloorAfterBaseline: true);

        var hit = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168)).RootElement;
        Assert.Equal("interval_table", hit.GetProperty("history_source").GetString());
        var costStart = rig.LatestFloor + QueryStoreIntervalWide.PurgeEdgeMargin;
        Assert.True(costStart > Instant(hit, "baseline_start"));
        Assert.Equal(Z(costStart), hit.GetProperty("cost_baseline_start").GetString());
        Assert.Contains(Z(costStart), hit.GetProperty("truncation_note").GetString()!, StringComparison.Ordinal);
        var cost = Assert.Single(hit.GetProperty("regressions").EnumerateArray(), r => r.GetProperty("query_id").GetInt64() == CostQuery);
        Assert.Equal("cost", cost.GetProperty("regression_reason").GetString());
    }

    /// <summary>#14311: a young server's own floor on latest is its first interval, so the cost baseline starts a margin after the whole
    /// table's floor. Latest keeps 15 days, so that also holds for a server older than the wide table's horizon.</summary>
    [Theory]
    [InlineData(9, 9.5)]
    [InlineData(12, 14)]
    public async Task At168Hours_AYoungServersLatestFloor_IsNotTakenAsAPurgeEdge(double addedDaysAgo, double olderDaysAgo)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var added = rig.Now.AddDays(-addedDaysAgo);
        var olderServer = DateTime.SpecifyKind(rig.Now.AddDays(-olderDaysAgo), DateTimeKind.Unspecified);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            "DELETE FROM collect.query_store_interval_latest WHERE server_id = @server_id AND first_execution_time < @cutoff", added, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", added, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.SeedOlderServerAsync(rig.Connection, "query_store_interval_latest", olderServer, ct);

        var hit = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(rig.Postgres, ServerName, 168)).RootElement;
        var start = Instant(hit, "cost_baseline_start");
        var pastTheEdge = olderServer + QueryStoreIntervalWide.PurgeEdgeMargin;
        Assert.True((start - (pastTheEdge > added ? pastTheEdge : added)).Duration() < TimeSpan.FromSeconds(1), $"the cost baseline starts at {start:o}");
    }

    /// <summary>The Viewer's grid binds the same per-arm starts through the shared SQL, and carries the cost start for its banner.</summary>
    [Fact]
    public async Task At168Hours_TheViewerRead_FlagsCost_AndCarriesTheCostStart()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var start = end.AddHours(-168);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var read = await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, start, end, [Db], cancellationToken: ct);
        Assert.Equal("interval_table", read.Source);
        Assert.Equal(start.AddDays(-7).Date, read.CostBaselineStart);
        Assert.Equal(rig.WideFloor + QueryStoreIntervalWide.PurgeEdgeMargin, read.FailureBaselineStart);
        var cost = Assert.Single(read.Rows, r => r.QueryId == CostQuery);
        Assert.Equal("cost", cost.RegressionReason);
        Assert.InRange(cost.RecentCpuMs, 4.99, 5.01);
    }
}
