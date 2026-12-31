/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12273: the composite read behind get_pg_query_detail. Each part has its own status for this query in this window, so a missing extension, a
/// failed read or an unknown id never blanks the other parts, a 64-bit id survives as a string, a SQL Server target answers not_collected, and the
/// plan flip read pinned to one id reads what the unpinned read reads for it.
/// </summary>
[Collection("live-postgres")]
public sealed class PgQueryDetailLiveTests
{
    private const int ServerId = -1227302;
    private const string ServerName = "pg-query-detail";
    private const int SqlServerId = -1227303;
    private const string SqlServerName = "pg-query-detail-sqlserver";
    private const long Flipped = 2001;
    private const long Steady = 2002;
    private const long NineteenDigits = -9200000000000000001;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live query detail tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);
            await DarlingMcpTestData.RegisterServerAsync(connection, SqlServerId, SqlServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", SqlServerId, MonitoredEngineKind.SqlServer);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task InsertStatementAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, long queryId, long calls, double deltaMs, bool firstSighting = false, long walBytes = 0) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, min_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, shared_blks_dirtied, shared_blks_written, temp_blks_read, temp_blks_written, blk_read_time_ms, blk_write_time_ms, wal_records, wal_fpi, wal_bytes, delta_calls, delta_total_exec_time_ms, delta_rows, sample_interval_seconds) "
            + "VALUES ($1, $2, $3, $4, $5, 1, 10, TRUE, $6, $7, 1.0, 20.0, 10.0, 100, 100, 10, 0, 0, 0, 0, 1.0, 0.0, 0, 0, $12, $8, $9, $10, $11)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, queryId, calls, deltaMs,
            firstSighting ? 0L : calls, firstSighting ? 0d : deltaMs, firstSighting ? 0 : 5, firstSighting ? 0 : 60, walBytes);

    private static Task InsertPlanAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, long queryId, string planHash) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json) "
            + "VALUES ($1, $2, $3, $4, $5, $6, 1200.0, 3, 'Seq Scan', '{\"Plan\":{\"Node Type\":\"Seq Scan\"}}')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, queryId, planHash);

    /// <summary>A statement that ran 100 calls at 10 ms under one plan and 100 calls at 50 ms after it changed to another, and a steady one beside it.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct, DateTime now)
    {
        var before = now.AddMinutes(-40);
        var flip = now.AddMinutes(-30);
        var after = now.AddMinutes(-15);
        await InsertStatementAsync(connection, ct, before, Flipped, 100, 1000);
        await InsertStatementAsync(connection, ct, after, Flipped, 100, 5000);
        await InsertStatementAsync(connection, ct, before, Steady, 100, 1000);
        await InsertStatementAsync(connection, ct, after, Steady, 100, 1000);
        await InsertPlanAsync(connection, ct, before.AddMinutes(-1), Flipped, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        await InsertPlanAsync(connection, ct, flip, Flipped, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
        await InsertPlanAsync(connection, ct, before.AddMinutes(-1), Steady, "cccccccccccccccccccccccccccccccc");
    }

    private static Task<PgQueryDetail> ReadAsync(NpgsqlDataSource postgres, long queryId, DateTime now, PgQueryDetailGate? gate, CancellationToken ct) =>
        PgQueryDetailRead.ReadAsync(postgres, ServerId, queryId, null, now.AddHours(-2), now, 5, gate, null, ct);

    private static Task<(string Status, string Message)?> NoGate(string collector, CancellationToken ct) =>
        Task.FromResult<(string Status, string Message)?>(null);

    /// <summary>#13733: the series follows the totals' WAL rule. A store where no statement reports WAL (Aurora) has none to show,
    /// and once another statement reports it, this statement's 0 is a measured 0.</summary>
    [Fact]
    public async Task SeriesWal_IsNullWhereNoStatementReportsWal_AndZeroWhereAnotherOneDoes()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);

            var none = await ReadAsync(postgres, Steady, now, NoGate, ct);
            Assert.Null(none.Totals!.WalBytes);
            Assert.NotEmpty(none.Series.Value.Resources);
            Assert.All(none.Series.Value.Resources, b => Assert.Null(b.WalBytes));

            await InsertStatementAsync(connection, ct, now.AddMinutes(-15), 2003, 100, 1000, walBytes: 4096);

            var some = await ReadAsync(postgres, Steady, now, NoGate, ct);
            Assert.Equal(0L, some.Totals!.WalBytes);
            Assert.NotEmpty(some.Series.Value.Resources);
            Assert.All(some.Series.Value.Resources, b => Assert.Equal(0L, b.WalBytes));

            /* Calls of 0 ms leave no statistics row. The statement's own WAL shows that the server reports it, so its 0 stays. */
            await InsertStatementAsync(connection, ct, now.AddMinutes(-50), 3002, 7, 0, walBytes: 4096);
            await InsertStatementAsync(connection, ct, now.AddMinutes(-10), 3002, 7, 0);
            var ownWal = await ReadAsync(postgres, 3002, now, NoGate, ct);
            Assert.Equal(4096L, ownWal.Series.Value.Resources.Sum(b => b.WalBytes));
            Assert.All(ownWal.Series.Value.Resources, b => Assert.NotNull(b.WalBytes));
        });
    }

    /// <summary>#13879: a statement whose calls all rounded to 0 ms still shows that the server reports WAL, for itself and for the others.</summary>
    [Fact]
    public async Task WalOfAStatementWithNoMeasuredTime_MakesTheOthersZeroAMeasuredZero()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);
            await InsertStatementAsync(connection, ct, now.AddMinutes(-15), 3003, 7, 0);

            var before = await ReadAsync(postgres, 3003, now, NoGate, ct);
            Assert.NotEmpty(before.Series.Value.Resources);
            Assert.All(before.Series.Value.Resources, b => Assert.Null(b.WalBytes));

            await InsertStatementAsync(connection, ct, now.AddMinutes(-15), 3004, 7, 0, walBytes: 4096);

            var steady = await ReadAsync(postgres, Steady, now, NoGate, ct);
            Assert.Equal(0L, steady.Totals!.WalBytes);
            Assert.NotEmpty(steady.Series.Value.Resources);
            Assert.All(steady.Series.Value.Resources, b => Assert.Equal(0L, b.WalBytes));

            /* It has no statistics row of its own either. */
            var unmeasured = await ReadAsync(postgres, 3003, now, NoGate, ct);
            Assert.NotEmpty(unmeasured.Series.Value.Resources);
            Assert.All(unmeasured.Series.Value.Resources, b => Assert.Equal(0L, b.WalBytes));

            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, now.AddHours(-2), now, 10, includeServiceStatements: true, ct);
            Assert.True(page.WindowReportsWal);
            Assert.DoesNotContain(page.Rows, r => r.QueryId is 3003 or 3004);
            Assert.Equal(0L, Assert.Single(page.Rows, r => r.QueryId == Steady).WalBytes);
            Assert.Equal(8000L, page.WindowTotalExecTimeMs);
        });
    }

    [Fact]
    public async Task KcacheNotInstalled_IsPrecondition_AndTheOtherPartsStayOk()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);

            var detail = await ReadAsync(postgres, Flipped, now,
                (collector, _) => Task.FromResult<(string Status, string Message)?>(
                    collector == "pg_kernel_stats" ? (PgQueryDetailStatus.Precondition, "pg_stat_kcache is not installed.") : null), ct);

            Assert.Equal(PgQueryDetailStatus.Ok, detail.Status);
            Assert.Equal(PgQueryDetailStatus.Precondition, detail.Kcache.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Series.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Plans.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Regression.Status);
            Assert.Equal(2, detail.Plans.Value.Count);
            var change = Assert.Single(detail.PlanChanges);
            Assert.Equal("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", change.FromPlanHash);
            Assert.Equal("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", change.ToPlanHash);
        });
    }

    /// <summary>#14334: kernel counters that started before the range are no figure of the range. With no other database the part has no value and says why,
    /// and beside a measured database only that one is summed.</summary>
    [Fact]
    public async Task KcacheCountersOlderThanTheRange_AreNotSummed_AndThePartSaysWhy()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);
            async Task Kernel(DateTime at, string database, double cpu, DateTime since) =>
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms, exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since) "
                    + "VALUES ($1, $2, $3, $4, $5, $6, $7, 0, 0, 8192, 0, 0, 0, $8)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, database, Flipped, cpu, DarlingMcpTestData.Naive(since));

            await Kernel(now.AddMinutes(-40), "app", 90_000, now.AddDays(-9));
            await Kernel(now.AddMinutes(-15), "app", 80_000, now.AddDays(-5));
            var alone = await ReadAsync(postgres, Flipped, now, NoGate, ct);
            Assert.Null(alone.Kcache.Value);
            Assert.Equal(PgQueryDetailStatus.Unavailable, alone.Kcache.Status);
            Assert.False(string.IsNullOrEmpty(alone.Kcache.Message));

            await Kernel(now.AddMinutes(-40), "other", 100, now.AddDays(-9));
            await Kernel(now.AddMinutes(-15), "other", 160, now.AddDays(-9));
            var beside = await ReadAsync(postgres, Flipped, now, NoGate, ct);
            Assert.Equal(PgQueryDetailStatus.Ok, beside.Kcache.Status);
            Assert.Equal(60, beside.Kcache.Value!.UserMs);
            Assert.Equal(1, beside.Kcache.Value.Databases);
            Assert.False(string.IsNullOrEmpty(beside.Kcache.Message));
        });
    }

    /// <summary>#12364: a shape of estimated plans only has no duration to sum, so the answer carries null for it. It read 0 ms before, which a reader takes as a plan that ran in no time.</summary>
    [Fact]
    public async Task AShapeOfEstimatedPlansOnly_HasNullDurations_AndAMeasuredShapeKeepsItsNumbers()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json, plan_source) "
                + "VALUES ($1, $2, $3, $4, $5, $6, NULL, 2, 'Index Scan', '{\"Plan\":{\"Node Type\":\"Index Scan\"}}', 'generic')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-20)), ServerId, ServerName, Steady, "dddddddddddddddddddddddddddddddd");

            var detail = await ReadAsync(postgres, Steady, now, NoGate, ct);

            Assert.Equal(PgQueryDetailStatus.Ok, detail.Plans.Status);
            var estimated = Assert.Single(detail.Plans.Value, s => s.PlanSource == PgPlanCaptureSource.Generic);
            Assert.Null(estimated.TotalDurationMs);
            Assert.Null(estimated.MaxDurationMs);
            Assert.Null(estimated.AvgDurationMs);
            var measured = Assert.Single(detail.Plans.Value, s => s.PlanSource != PgPlanCaptureSource.Generic);
            Assert.Equal(1200.0, measured.TotalDurationMs);
        });
    }

    [Fact]
    public async Task NegativeNineteenDigitId_RoundTripsAsAString()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await InsertStatementAsync(connection, ct, now.AddMinutes(-20), NineteenDigits, 10, 100);

            var json = await DarlingMcpPgStatementTools.GetPgQueryDetail(postgres, ServerName, NineteenDigits.ToString(System.Globalization.CultureInfo.InvariantCulture), null, 2, cancellationToken: ct);
            var root = JsonDocument.Parse(json).RootElement;
            Assert.Equal(JsonValueKind.String, root.GetProperty("queryid").ValueKind);
            Assert.Equal("-9200000000000000001", root.GetProperty("queryid").GetString());
            Assert.Equal("ok", root.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task NonIntegerQueryId_IsRefused()
    {
        await RunAsync(async (_, postgres, ct) =>
        {
            var json = await DarlingMcpPgStatementTools.GetPgQueryDetail(postgres, ServerName, "12.5", null, 2, cancellationToken: ct);
            Assert.Contains("not a 64-bit integer", json, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task UnknownId_IsEmptyAtTheTop()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);

            var detail = await ReadAsync(postgres, 987654321, now, NoGate, ct);

            Assert.Equal(PgQueryDetailStatus.Empty, detail.Status);
            Assert.Empty(detail.Databases);
        });
    }

    /// <summary>#12934: a first sighting is stored with its calls so far and no difference. The statistics rows leave it out, as they do an unknown id.</summary>
    [Fact]
    public async Task AStatementSeenForTheFirstTime_DoesNotReadAsAnUnknownOne()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await InsertStatementAsync(connection, ct, now.AddMinutes(-20), 3001, 500, 9000, firstSighting: true);

            var detail = await ReadAsync(postgres, 3001, now, NoGate, ct);
            var unknown = await ReadAsync(postgres, 3002, now, NoGate, ct);

            Assert.Equal(PgQueryDetailStatus.Empty, detail.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Series.Status);
            Assert.NotEqual(unknown.Message!.Replace("3002", "3001", StringComparison.Ordinal), detail.Message);

            /* A setup step is still the sentence. */
            var blocked = await ReadAsync(postgres, 3001, now,
                (_, _) => Task.FromResult<(string Status, string Message)?>((PgQueryDetailStatus.Precondition, "A setup step.")), ct);
            Assert.Equal("A setup step.", blocked.Message);
        });
    }

    /// <summary>#12934: an idle statement stores no row, so only its stored text tells it from an id the store never saw.</summary>
    [Fact]
    public async Task AnIdleStatementWithAStoredText_DoesNotReadAsAnUnknownOne()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen) VALUES ($1, $2, 'SELECT 1', $3, $3)",
                ServerId, 3001L, DarlingMcpTestData.Naive(now.AddDays(-1)));

            /* Both products pass a gate, and it answers empty when the collector ran. */
            PgQueryDetailGate ran = (_, _) => Task.FromResult<(string Status, string Message)?>((PgQueryDetailStatus.Empty, "The collector ran."));
            var detail = await ReadAsync(postgres, 3001, now, ran, ct);
            var unknown = await ReadAsync(postgres, 3002, now, ran, ct);

            Assert.Equal(PgQueryDetailStatus.Empty, detail.Status);
            Assert.Equal("The collector ran.", unknown.Message);
            Assert.NotEqual(unknown.Message, detail.Message);

            /* The series part gives the same reason, not the gate's. */
            Assert.Equal(PgQueryDetailStatus.Empty, detail.Series.Status);
            Assert.Equal(detail.Message, detail.Series.Message);
        });
    }

    /// <summary>#12934: the stored times are whole milliseconds, so finished calls can sum to 0 ms. The sentence then counts the calls.</summary>
    [Fact]
    public async Task ASampledStatementWithCallsAndNoStoredTime_SaysHowManyCalls()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await InsertStatementAsync(connection, ct, now.AddMinutes(-20), 3001, 7, 0);

            var detail = await ReadAsync(postgres, 3001, now, NoGate, ct);

            Assert.Equal(PgQueryDetailStatus.Empty, detail.Status);
            Assert.Contains("7", detail.Message, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task SqlServerTarget_IsNotCollected()
    {
        await RunAsync(async (_, postgres, ct) =>
        {
            var json = await DarlingMcpPgStatementTools.GetPgQueryDetail(postgres, SqlServerName, "2001", null, 2, cancellationToken: ct);
            var root = JsonDocument.Parse(json).RootElement;
            Assert.Equal("not_collected", root.GetProperty("status").GetString());
            Assert.Equal("not_collected", root.GetProperty("kcache").GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task PlanFlip_ShowsInRegression_AndThePinnedReadMatchesTheUnpinnedRowForThatId()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);
            /* A second statement flips too, so the unpinned read has two rows and the pinned one must return only the id it was asked for. */
            await InsertPlanAsync(connection, ct, now.AddMinutes(-30), Steady, "dddddddddddddddddddddddddddddddd");

            var detail = await ReadAsync(postgres, Flipped, now, NoGate, ct);
            var regression = detail.Regression.Value;
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Regression.Status);
            Assert.NotNull(regression);
            Assert.Equal(10.0, regression.MeanBeforeMs);
            Assert.Equal(50.0, regression.MeanAfterMs);
            Assert.Equal(5.0, regression.Ratio);

            /* The unpinned statement is the one the PG_PLAN_REGRESSION fact reads: it still returns every flipped statement. */
            var start = DateTime.SpecifyKind(now.AddHours(-2), DateTimeKind.Unspecified);
            var end = DateTime.SpecifyKind(now, DateTimeKind.Unspecified);
            await using var unpinned = postgres.CreateCommand(PgTargetFactCollector.PgTargetPlanFlipSql);
            unpinned.Parameters.AddWithValue(ServerId);
            unpinned.Parameters.AddWithValue(start);
            unpinned.Parameters.AddWithValue(end);
            unpinned.Parameters.AddWithValue(PgTargetFactCollector.PlanFlipCandidateCount);
            unpinned.Parameters.AddWithValue(PgTargetScorer.PlanRegressionMinCallsPerSide);
            unpinned.Parameters.AddWithValue(PgTargetScorer.PlanRegressionMinDeltaMs);
            unpinned.Parameters.AddWithValue(PgTargetScorer.PlanRegressionRatioConcerning);
            var ids = new System.Collections.Generic.List<long>();
            await using (var reader = await unpinned.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    ids.Add(reader.GetInt64(0));
                }
            }

            Assert.Equal([Flipped, Steady], ids.Order().ToArray());

            var pinned = await PgTargetFactCollector.ReadPlanFlipForQueryAsync(postgres, ServerId, now.AddHours(-2), now, Steady, ct);
            Assert.Equal(Steady, pinned!.QueryId);
            Assert.Equal(1, pinned.FlippedStatements);
        });
    }

    [Fact]
    public async Task OnePartThrowing_LeavesThatPartUnreadable_AndTheOthersOk()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);

            PgQueryDetailRead.ReadSeam.Value = part => part == "kcache" ? throw new InvalidOperationException("the kcache read failed") : Task.CompletedTask;
            try
            {
                var detail = await ReadAsync(postgres, Flipped, now, NoGate, ct);

                Assert.Equal(PgQueryDetailStatus.Unreadable, detail.Kcache.Status);
                Assert.Equal(PgQueryDetailStatus.Ok, detail.Status);
                Assert.Equal(PgQueryDetailStatus.Ok, detail.Series.Status);
                Assert.Equal(PgQueryDetailStatus.Ok, detail.Plans.Status);
                Assert.Equal(PgQueryDetailStatus.Ok, detail.Regression.Status);

                PgQueryDetailRead.ReadSeam.Value = part => part == "plans" ? throw new OperationCanceledException() : Task.CompletedTask;
                await Assert.ThrowsAsync<OperationCanceledException>(() => ReadAsync(postgres, Flipped, now, NoGate, ct));
            }
            finally
            {
                PgQueryDetailRead.ReadSeam.Value = null;
            }
        });
    }

    /// <summary>#12291: one statement row per database, named, with calls and execution time that differ per database so a sum over a subset is detectable.</summary>
    private static Task InsertDatabaseStatementAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, long queryId, int databaseId, string databaseName, long calls, double deltaMs) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, database_name, user_id, toplevel, calls, total_exec_time_ms, min_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, shared_blks_dirtied, shared_blks_written, temp_blks_read, temp_blks_written, blk_read_time_ms, blk_write_time_ms, wal_records, wal_fpi, wal_bytes, delta_calls, delta_total_exec_time_ms, delta_rows, sample_interval_seconds) "
            + "VALUES ($1, $2, $3, $4, $5, $6, $7, 10, TRUE, $8, $9, 1.0, 20.0, 10.0, 100, 100, 10, 0, 0, 0, 0, 1.0, 0.0, 0, 0, 0, $8, $9, 5, 60)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, queryId, databaseId, databaseName, calls, deltaMs);

    private const int ManyDatabases = 120;

    /// <summary>One queryid in 120 databases: database i ran i + 1 calls for 10 x (i + 1) ms, so the heaviest is tenant_119 and the lightest, ranked 120th, is tenant_000.</summary>
    private static async Task SeedManyDatabasesAsync(NpgsqlConnection connection, CancellationToken ct, DateTime now)
    {
        for (var i = 0; i < ManyDatabases; i++)
        {
            await InsertDatabaseStatementAsync(connection, ct, now.AddMinutes(-20), Flipped, 1000 + i, $"tenant_{i:000}", i + 1, 10.0 * (i + 1));
        }
    }

    [Fact]
    public async Task FindingsStoreThatCannotBeRead_IsUnreadable_AndTheOtherPartsStayOk()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE analysis_findings RENAME TO analysis_findings_unreadable");

            var detail = await ReadAsync(postgres, Flipped, now, NoGate, ct);

            Assert.Equal(PgQueryDetailStatus.Unreadable, detail.Findings.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Series.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Plans.Status);
            Assert.Equal(PgQueryDetailStatus.Ok, detail.Regression.Status);
        });
    }

    /// <summary>#13771: a later pass that found nothing stores no batch, so the statement's old finding is not the latest pass's.</summary>
    [Theory]
    [InlineData("", PgQueryDetailStatus.Empty)]
    [InlineData("1 of 30 fact families could not be read. ", PgQueryDetailStatus.Unavailable)]
    public async Task AFindingOlderThanAPassThatFoundNothing_IsNotListed(string stateMessage, string status)
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);
            var key = PgTargetFactKeys.BadActorKeyPrefix + Flipped.ToString(System.Globalization.CultureInfo.InvariantCulture);
            await new PgFindingStore(postgres).SaveFindingsAsync(
                [new AnalysisStory { Severity = 1.0, Confidence = 1.0, Category = "queries", StoryPath = key, StoryPathHash = "l13771", StoryText = "", RootFactKey = key, FactCount = 1 }],
                new AnalysisContext { ServerId = ServerId, ServerName = ServerName, TimeRangeStart = now.AddHours(-4), TimeRangeEnd = now });
            Assert.Single((await ReadAsync(postgres, Flipped, now, NoGate, ct)).Findings.Value);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO analysis_state (server_id, insufficient_data, message, analysis_time) VALUES ($1, FALSE, $2, $3)",
                ServerId, stateMessage, DarlingMcpTestData.Naive(DateTime.UtcNow));

            var findings = (await ReadAsync(postgres, Flipped, now, NoGate, ct)).Findings;
            Assert.Empty(findings.Value);
            Assert.Equal(status, findings.Status);
            Assert.Contains(stateMessage.TrimEnd(), findings.Message, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task NoAnalysisPassInTheWindow_FindingsAreUnavailable_NotEmpty()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedAsync(connection, ct, now);

            var withoutPass = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgQueryDetail(postgres, ServerName, "2001", null, 2, cancellationToken: ct)).RootElement;
            Assert.Equal("unavailable", withoutPass.GetProperty("findings").GetProperty("status").GetString());

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms) "
                + "VALUES ($1, $2, $3, $4, $5, 100, $6, NULL, 0, 80, 20)",
                CollectionIdGenerator.Next(), ServerId, ServerName, AnalysisPassRow.CollectorName, DarlingMcpTestData.Naive(now.AddMinutes(-10)), AnalysisPassRow.Analyzed);

            var withPass = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgQueryDetail(postgres, ServerName, "2001", null, 2, cancellationToken: ct)).RootElement;
            Assert.Equal("empty", withPass.GetProperty("findings").GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task StatementInMoreDatabasesThanTheCap_TotalsCoverEveryDatabase_AndSaysTruncated()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedManyDatabasesAsync(connection, ct, now);

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgQueryDetail(postgres, ServerName, "2001", null, 2, cancellationToken: ct)).RootElement;

            Assert.Equal(ManyDatabases * (ManyDatabases + 1) / 2, root.GetProperty("totals").GetProperty("calls").GetInt64());
            Assert.Equal(10L * (ManyDatabases * (ManyDatabases + 1) / 2), root.GetProperty("totals").GetProperty("total_exec_time_ms").GetInt64());
            Assert.Equal(ManyDatabases, root.GetProperty("databases_total").GetInt32());
            Assert.Equal(PgQueryDetailRead.PartRowCap, root.GetProperty("databases_returned").GetInt32());
            Assert.Equal(PgQueryDetailRead.PartRowCap, root.GetProperty("databases").GetArrayLength());
            Assert.True(root.GetProperty("truncated").GetBoolean());
        });
    }

    [Fact]
    public async Task DatabaseFilter_FindsTheDatabaseTheCapWouldHaveDropped()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedManyDatabasesAsync(connection, ct, now);

            /* tenant_000 ran the fewest calls, so it ranks 120th of 120. */
            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgQueryDetail(postgres, ServerName, "2001", "tenant_000", 2, cancellationToken: ct)).RootElement;

            Assert.Equal("ok", root.GetProperty("status").GetString());
            var only = Assert.Single(root.GetProperty("databases").EnumerateArray());
            Assert.Equal("tenant_000", only.GetProperty("database").GetString());
            Assert.Equal(1, root.GetProperty("totals").GetProperty("calls").GetInt64());
            Assert.Equal(1, root.GetProperty("databases_total").GetInt32());
            Assert.False(root.GetProperty("truncated").GetBoolean());
        });
    }

    /// <summary>#12291: a statement run in 300 databases moves at most the cap of rows (and their text) out of the store, while the count and the sums still cover all 300, with and without the database filter.</summary>
    [Fact]
    public async Task StatementInThreeHundredDatabases_TheReadReturnsAtMostTheCapOfRows_AndTheTotalsCoverAll()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const int databases = 300;
            var now = DateTime.UtcNow;
            for (var i = 0; i < databases; i++)
            {
                await InsertDatabaseStatementAsync(connection, ct, now.AddMinutes(-20), Flipped, 1000 + i, $"tenant_{i:000}", i + 1, 10.0 * (i + 1));
                /* Two kernel samples a database (the read differences newest against oldest) and one predicate. */
                foreach (var (at, user) in new[] { (now.AddMinutes(-50), 10.0), (now.AddMinutes(-10), 10.0 + i + 1) })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms, exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since) "
                        + "VALUES ($1, $2, $3, $4, $5, $6, $7, 0, 0, 8192, 0, 0, 0, $8)",
                        CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, $"tenant_{i:000}", Flipped, user, DarlingMcpTestData.Naive(now.AddDays(-1)));
                }

                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_predicate_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, operator, query_id, sample_count, rows_evaluated, rows_filtered, worst_estimate_error_ratio, sample_rate) "
                    + "VALUES ($1, $2, $3, $4, $5, 'public', 't', 'c', '=', $6, 120, 1000, $7, 1.5, 0.01)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-10)), ServerId, ServerName, $"tenant_{i:000}", Flipped, 100L + i);
            }

            var page = await DarlingPgStatementReader.GetPgQueryDetailStatementsAsync(
                postgres, ServerId, now.AddHours(-2), now, PgQueryDetailRead.PartRowCap, Flipped, null, ct);

            Assert.Equal(PgQueryDetailRead.PartRowCap, page.Rows.Count);
            Assert.Equal(databases, page.AllRowCount);
            Assert.Equal(databases, page.MatchedCount);
            Assert.Equal(databases * (databases + 1) / 2, page.Totals.Calls);
            Assert.Equal("tenant_299", page.Rows[0].DatabaseName);

            var one = await DarlingPgStatementReader.GetPgQueryDetailStatementsAsync(
                postgres, ServerId, now.AddHours(-2), now, PgQueryDetailRead.PartRowCap, Flipped, "tenant_000", ct);
            var only = Assert.Single(one.Rows);
            Assert.Equal("tenant_000", only.DatabaseName);
            Assert.Equal(databases, one.AllRowCount);
            Assert.Equal(1, one.MatchedCount);
            Assert.Equal(1, one.Totals.Calls);

            var none = await DarlingPgStatementReader.GetPgQueryDetailStatementsAsync(
                postgres, ServerId, now.AddHours(-2), now, PgQueryDetailRead.PartRowCap, Flipped, "no_such_database", ct);
            Assert.Empty(none.Rows);
            Assert.Equal(databases, none.AllRowCount);
            Assert.Equal(0, none.MatchedCount);

            var cap = PgQueryDetailRead.PartRowCap;
            var (pRows, pTotal) = await DarlingPgPredicateStatsReader.GetPgPredicateStatsForQueryAsync(postgres, ServerId, now.AddHours(-2), now, cap, Flipped, null, ct);
            Assert.Equal(cap, pRows.Count);
            Assert.Equal(databases, pTotal);
            var (oneRows, oneTotal) = await DarlingPgPredicateStatsReader.GetPgPredicateStatsForQueryAsync(postgres, ServerId, now.AddHours(-2), now, cap, Flipped, "tenant_007", ct);
            Assert.Equal("tenant_007", Assert.Single(oneRows).DatabaseName);
            Assert.Equal(1, oneTotal);

            var all = await DarlingPgKernelStatsReader.GetPgKernelStatsSummaryAsync(postgres, ServerId, now.AddHours(-2), now, Flipped, null, ct);
            Assert.Equal(databases, all.Databases);
            Assert.Equal(databases * (databases + 1) / 2.0, all.ExecUserTimeMs);
            var oneK = await DarlingPgKernelStatsReader.GetPgKernelStatsSummaryAsync(postgres, ServerId, now.AddHours(-2), now, Flipped, "tenant_009", ct);
            Assert.Equal(1, oneK.Databases);
            Assert.Equal(10.0, oneK.ExecUserTimeMs);
        });
    }
}
