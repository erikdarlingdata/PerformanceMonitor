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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12276, against a live store: <c>get_pg_server_trend</c> sums every database's differenced counters per bucket, and
/// <c>get_pg_checkpoint_trend</c> differences the checkpointer's counters and flags a bucket holding a postmaster restart.
/// Every figure is worked out by hand in the comments.
/// </summary>
[Collection("live-postgres")]
public sealed class PgServerCheckpointTrendLiveTests
{
    private const string ServerName = "pg-server-trend-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string AsOf = "2026-03-04T11:00:00Z";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// Two databases a minute apart over three snapshots. appdb moves 600 commits and 60 rollbacks a minute and spills 6,000 bytes
    /// the second minute, other moves 60 commits and 6 rollbacks a minute. Per minute the server did 726 transactions over 60 s
    /// and across the two intervals 1,452 over 120 s, 12.1 a second, and spilled 6,000 bytes, 50 a second.
    /// </summary>
    [Fact]
    public async Task ServerTrend_SumsTheDatabases_ToTheirParts()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            await SeedDatabaseAsync(connection, ct, t0, "appdb", 1_000, 10, 0);
            await SeedDatabaseAsync(connection, ct, t0, "other", 100, 1, 0);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(1), "appdb", 1_600, 70, 0);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(1), "other", 160, 7, 0);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(2), "appdb", 2_200, 130, 6_000);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(2), "other", 220, 13, 0);

            var root = Root(await DarlingMcpPgTrendTools.GetPgServerTrend(postgres, ServerName, 2, AsOf, bucket_minutes: 10));
            Assert.Equal("ok", root.GetProperty("status").GetString());
            var points = root.GetProperty("points").EnumerateArray().ToArray();
            var point = Assert.Single(points);
            Assert.Equal(2_200 - 1_000 + 130 - 10 + 220 - 100 + 13 - 1, point.GetProperty("xact_commit").GetInt64() + point.GetProperty("xact_rollback").GetInt64());
            Assert.Equal(1_452.0 / 120.0, point.GetProperty("transactions_per_second").GetDouble(), 3);
            Assert.Equal(6_000, point.GetProperty("temp_bytes").GetInt64());
            Assert.Equal(6_000.0 / 120.0, point.GetProperty("temp_bytes_per_second").GetDouble(), 1);
            Assert.Equal(2, point.GetProperty("intervals").GetInt64());
            Assert.False(point.GetProperty("counter_reset").GetBoolean());

            /* The same rows asked for one database are the database trend's own figures: the server total is the sum of the two reads. */
            var app = Root(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(postgres, ServerName, "appdb", 2, AsOf, bucket_minutes: 10));
            var other = Root(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(postgres, ServerName, "other", 2, AsOf, bucket_minutes: 10));
            var partsPerSecond = app.GetProperty("points")[0].GetProperty("transactions_per_second").GetDouble()
                + other.GetProperty("points")[0].GetProperty("transactions_per_second").GetDouble();
            Assert.Equal(partsPerSecond, point.GetProperty("transactions_per_second").GetDouble(), 3);
            ViewsListPollBehaviourTests.AssertReadyMadeLineKeysAreIn("get_pg_server_trend", root);
        });
    }

    /// <summary>
    /// other's counters fall at 10:02 (a stats reset: 220 becomes 40 commits, 2 rollbacks) while appdb keeps climbing. The interval takes
    /// the new value whole, so the total never goes backwards, and the bucket says a reset happened.
    /// </summary>
    [Fact]
    public async Task ServerTrend_AReset_GivesNoNegative_AndSetsTheFlag()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            await SeedDatabaseAsync(connection, ct, t0, "appdb", 1_000, 0, 0);
            await SeedDatabaseAsync(connection, ct, t0, "other", 200, 20, 5_000);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(1), "appdb", 1_060, 0, 0);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(1), "other", 220, 20, 5_000);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(2), "appdb", 1_120, 0, 0);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(2), "other", 40, 2, 100);

            var root = Root(await DarlingMcpPgTrendTools.GetPgServerTrend(postgres, ServerName, 2, AsOf, bucket_minutes: 1));
            var points = root.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(2, points.Length);

            /* 10:01: appdb 60 + other 20 commits over 60 s. 10:02: appdb 60 + other's 40 commits and 2 rollbacks whole, 102 over 60 s, temp 100 bytes whole. */
            Assert.False(points[0].GetProperty("counter_reset").GetBoolean());
            Assert.Equal(80.0 / 60.0, points[0].GetProperty("transactions_per_second").GetDouble(), 3);
            Assert.True(points[1].GetProperty("counter_reset").GetBoolean());
            Assert.Equal(102.0 / 60.0, points[1].GetProperty("transactions_per_second").GetDouble(), 3);
            Assert.Equal(100, points[1].GetProperty("temp_bytes").GetInt64());
            foreach (var point in points)
            {
                Assert.True(point.GetProperty("xact_commit").GetInt64() >= 0);
                Assert.True(point.GetProperty("xact_rollback").GetInt64() >= 0);
                Assert.True(point.GetProperty("temp_bytes").GetInt64() >= 0);
                Assert.True(point.GetProperty("transactions_per_second").GetDouble() >= 0);
                Assert.True(point.GetProperty("temp_bytes_per_second").GetDouble() >= 0);
            }

            Assert.Equal(1, root.GetProperty("counter_reset_count").GetInt32());
        });
    }

    /// <summary>
    /// Samples a minute apart where the postmaster restarts between 10:02 and 10:03 (the start time moves). The shutdown checkpoint is one
    /// more requested checkpoint and 40 ms of write time. Neither can be told from the workload's (#3955), so the 10:00 five-minute bucket
    /// holding the restart says so and has no requested or write figure (null, #12325), while its timed count stays. A bucket without a restart
    /// states all three. A reset of the checkpointer's stats at 10:07 takes the new value whole and sets counter_reset.
    /// </summary>
    [Fact]
    public async Task CheckpointTrend_DifferencesPerBucket_AndAnInsideRestartSetsTheFlag()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var oldStart = new DateTime(2026, 3, 1, 0, 0, 0);
            var newStart = new DateTime(2026, 3, 4, 10, 2, 30);
            var resetAt = new DateTime(2026, 3, 4, 10, 6, 30);

            /* minute, timed, requested, write_ms, postmaster start, checkpointer stats_reset */
            var rows = new (int Minute, long Timed, long Requested, double WriteMs, DateTime Start, DateTime? Reset)[]
            {
                (0, 100, 10, 1_000, oldStart, null),
                (1, 101, 10, 1_500, oldStart, null),   // +1 timed, +500 ms
                (2, 102, 12, 2_000, oldStart, null),   // +1 timed, +2 requested, +500 ms
                (3, 102, 13, 2_040, newStart, null),   // restart: the shutdown checkpoint, +1 requested, +40 ms
                (4, 103, 13, 2_540, newStart, null),   // +1 timed, +500 ms
                (5, 104, 13, 3_040, newStart, null),   // +1 timed, +500 ms
                (7, 2, 1, 80, newStart, resetAt),      // stats reset: the new values whole
            };
            foreach (var r in rows)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_write_stats
    (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, checkpoint_write_time_ms, checkpointer_stats_reset, postmaster_start_time)
VALUES ($1, $2, $3, $4, $5, $6, $5, $7, $8, $9)",
                    CollectionIdGenerator.Next(), t0.AddMinutes(r.Minute), ServerId, ServerName, r.Timed, r.Requested, r.WriteMs, (object?)r.Reset ?? DBNull.Value, r.Start);
            }

            var root = Root(await DarlingMcpPgTrendTools.GetPgCheckpointTrend(postgres, ServerName, 2, AsOf, bucket_minutes: 5));
            Assert.Equal("ok", root.GetProperty("status").GetString());
            var points = root.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(2, points.Length);

            /* #13734: only an Aurora target's counts come with the note that they are no write pressure. */
            Assert.False(root.TryGetProperty("checkpoint_note", out var stockNote) && stockNote.ValueKind != JsonValueKind.Null);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            var aurora = Root(await DarlingMcpPgTrendTools.GetPgCheckpointTrend(postgres, ServerName, 2, AsOf, bucket_minutes: 5));
            Assert.Equal(PerformanceMonitor.Common.PgWriteStatsText.AuroraCheckpointTrendNote, aurora.GetProperty("checkpoint_note").GetString());

            /* 10:00 bucket: the intervals stamped 10:01 to 10:04. Timed +1 +1 +0 +1 = 3. The restart is in it, so requested (+0 +2 +1 +0 = 3) and write (500 + 500 + 40 + 500 = 1,540) are unknown, not 3 and 1,540. */
            Assert.StartsWith("2026-03-04T10:00:00", points[0].GetProperty("collection_time").GetString()!, StringComparison.Ordinal);
            Assert.Equal(3, points[0].GetProperty("checkpoints_timed").GetInt64());
            Assert.Equal(JsonValueKind.Null, points[0].GetProperty("checkpoints_requested").ValueKind);
            Assert.Equal(JsonValueKind.Null, points[0].GetProperty("write_ms").ValueKind);
            Assert.True(points[0].GetProperty("restart").GetBoolean());
            Assert.False(points[0].GetProperty("counter_reset").GetBoolean());

            /* 10:05 bucket: 10:05 is +1 timed and +500 ms, and the 10:07 reset interval takes 2 timed, 1 requested, 80 ms whole. No restart in it. */
            Assert.Equal(3, points[1].GetProperty("checkpoints_timed").GetInt64());
            Assert.Equal(1, points[1].GetProperty("checkpoints_requested").GetInt64());
            Assert.Equal(580.0, points[1].GetProperty("write_ms").GetDouble(), 1);
            Assert.False(points[1].GetProperty("restart").GetBoolean());
            Assert.True(points[1].GetProperty("counter_reset").GetBoolean());
            Assert.Equal(1, root.GetProperty("restart_count").GetInt32());
            ViewsListPollBehaviourTests.AssertReadyMadeLineKeysAreIn("get_pg_checkpoint_trend", root);
        });
    }

    /// <summary>
    /// #13296: a standby completes one restart point a minute and no checkpoint. Its counter falls once with the stamp unmoved, which counts nothing.
    /// The trend and the window total both carry them, and the total carries the other two PostgreSQL 18 columns.
    /// </summary>
    [Fact]
    public async Task AStandbysRestartPoints_AreInTheTrendAndInTheWindowTotal()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            async Task Seed(int minute, long done)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_write_stats
    (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, slru_written, restartpoints_timed, restartpoints_req, restartpoints_done,
     checkpoint_write_time_ms, checkpointer_stats_reset, wal_bytes, wal_stats_reset, postmaster_start_time)
VALUES ($1, $2, $3, $4, 0, 0, 0, $5, $5 + 2, 3, $5, 100, $6, $5 * 1000, $6, $6)",
                    CollectionIdGenerator.Next(), new DateTime(2026, 3, 4, 10, minute, 0), ServerId, ServerName, done, new DateTime(2026, 3, 1));
            }

            await Seed(0, 40);
            await Seed(1, 41);
            await Seed(2, 42);
            await Seed(6, 30);
            await Seed(7, 31);

            var trend = Root(await DarlingMcpPgTrendTools.GetPgCheckpointTrend(postgres, ServerName, 2, AsOf, bucket_minutes: 5));
            Assert.Equal(new[] { 2L, 1L }, trend.GetProperty("points").EnumerateArray().Select(p => p.GetProperty("restartpoints").GetInt64()));

            var total = Root(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, ServerName, 2, AsOf));
            Assert.Equal(0, total.GetProperty("checkpoints_timed").GetInt64());
            Assert.Equal(3, total.GetProperty("restartpoints_timed").GetInt64());
            Assert.Equal(0, total.GetProperty("restartpoints_requested").GetInt64());
            Assert.Equal(3, total.GetProperty("restartpoints_done").GetInt64());
            Assert.Equal(3_000, total.GetProperty("wal_bytes").GetDecimal());
            Assert.Equal(0, total.GetProperty("checkpoints_done").GetInt64());
            Assert.Equal(3, total.GetProperty("slru_written_checkpoint").GetInt64());
        });
    }

    /// <summary>A server whose checkpointer rows all sit before the window answers unavailable, one sample answers empty (too early), never ok with no points.</summary>
    [Fact]
    public async Task CheckpointTrend_NoSamplesInTheWindow_IsUnavailable_AndOneSampleIsEmpty()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var old = new DateTime(2026, 3, 1, 10, 0, 0);
            await SeedWriteAsync(connection, ct, old, 5);
            await SeedWriteAsync(connection, ct, old.AddMinutes(1), 6);

            var unavailable = Root(await DarlingMcpPgTrendTools.GetPgCheckpointTrend(postgres, ServerName, 2, AsOf, bucket_minutes: 5));
            Assert.Equal("unavailable", unavailable.GetProperty("status").GetString());

            /* #12948: the collector ran over the whole window, so one sample is too early and not a gap. */
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "pg_write_stats", new DateTime(2026, 3, 4, 8, 45, 0), new DateTime(2026, 3, 4, 11, 0, 0), ct);
            await SeedWriteAsync(connection, ct, new DateTime(2026, 3, 4, 10, 30, 0), 7);
            var tooEarly = Root(await DarlingMcpPgTrendTools.GetPgCheckpointTrend(postgres, ServerName, 2, AsOf, bucket_minutes: 5));
            Assert.Equal("empty", tooEarly.GetProperty("status").GetString());
        });
    }

    /// <summary>
    /// The only sample sits exactly on the window start (10:00 on a one-hour window ending 11:00). Every windowed read is half-open, (start, end],
    /// so that row belongs to the previous window and this window holds no sample: the answer is unavailable, not empty (#12325). The server
    /// trend shares the same coverage bound over pg_database_stats.
    /// </summary>
    [Fact]
    public async Task Trends_AOnlySampleOnTheWindowStart_BelongsToThePreviousWindow_SoUnavailable()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var start = new DateTime(2026, 3, 4, 10, 0, 0);
            await SeedWriteAsync(connection, ct, start, 5);
            await SeedDatabaseAsync(connection, ct, start, "appdb", 100, 1, 0);

            var checkpoint = Root(await DarlingMcpPgTrendTools.GetPgCheckpointTrend(postgres, ServerName, 1, AsOf, bucket_minutes: 5));
            Assert.Equal("unavailable", checkpoint.GetProperty("status").GetString());
            var server = Root(await DarlingMcpPgTrendTools.GetPgServerTrend(postgres, ServerName, 1, AsOf, bucket_minutes: 5));
            Assert.Equal("unavailable", server.GetProperty("status").GetString());
        });
    }

    private static async Task SeedWriteAsync(NpgsqlConnection connection, CancellationToken ct, DateTime t, long timed) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done)
VALUES ($1, $2, $3, $4, $5, 0, $5)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, timed);

    private static async Task SeedDatabaseAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime t, string database, long commit, long rollback, long tempBytes) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
VALUES ($1, $2, $3, $4, $5, $6, $7, 0, 0, 0, $8, 0, NULL)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, database, commit, rollback, tempBytes);

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server and checkpoint trend tests.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "pg_database_stats", "pg_write_stats", "collection_log", "servers" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", ServerId);
        }
    }

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement;
}
