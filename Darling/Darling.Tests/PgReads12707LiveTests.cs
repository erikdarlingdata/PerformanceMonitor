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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12707: three PostgreSQL reads. A long active query is not "idle inside a transaction", a crash the postmaster
/// survives is listed, and the checkpoint, I/O, database and server trends take the new value whole after a counter reset.
/// </summary>
/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class PgReads12707LiveTests
{
    private const int ServerId = -1270700;
    private const string ServerName = "pg-reads-12707";

    [Fact]
    public async Task SessionStates_ALongActiveQuery_IsNotLongIdleInTransaction()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-20);
            /* Backend 1: a 40 minute active query, then a moment idle in transaction. Backend 2: idle in transaction for 10 minutes. */
            await SeedSessionAsync(connection, ct, at, 1L, 101, "active", 2_400_000L, idle: false);
            await SeedSessionAsync(connection, ct, at.AddMinutes(1), 1L, 101, "idle in transaction", 1_000L, idle: true);
            await SeedSessionAsync(connection, ct, at, 2L, 102, "idle in transaction", 600_000L, idle: true);

            using var doc = JsonDocument.Parse(await DarlingMcpPgSessionStatesTools.GetPgSessionStates(postgres, ServerName, 24, 25, null, false, cancellationToken: ct));
            var rows = doc.RootElement.GetProperty("sessions").EnumerateArray().ToDictionary(r => r.GetProperty("pid").GetInt32());

            Assert.Equal("Healthy", rows[101].GetProperty("severity").GetString());
            Assert.DoesNotContain("idle inside a transaction", rows[101].GetProperty("finding").GetString()!, StringComparison.Ordinal);
            Assert.Equal(1_000, rows[101].GetProperty("peak_idle_in_transaction_duration_ms").GetInt64());
            Assert.Equal(2_400_000, rows[101].GetProperty("peak_state_duration_ms").GetInt64());

            Assert.Equal("Warning", rows[102].GetProperty("severity").GetString());
            Assert.Contains("at 10m idle inside a transaction", rows[102].GetProperty("finding").GetString()!, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task WriteStats_ACrashThePostmasterSurvived_IsListedApartFromRestarts()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-60);
            var oldStart = first.AddDays(-3);
            var newStart = first.AddMinutes(37);
            for (var i = 0; i < 10; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,0,$5,$6)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100L + i, i < 8 ? oldStart : newStart);
            }

            var lines = new (double Minute, string Message)[]
            {
                (2, "archiver process (PID 5) was terminated by signal 15: Terminated"),
                (10, "server process (PID 7) was terminated by signal 9: Killed"),
                (10.1, "database system was not properly shut down; automatic recovery in progress"),
                (10.5, "database system is ready to accept connections"),
                /* A signal line that a shutdown request follows belongs to an asked-for restart. */
                (20, "server process (PID 8) was terminated by signal 11: Segmentation fault"),
                (25, "received fast shutdown request"),
                (26, "database system is ready to accept connections"),
                /* A child replaced on its own: the next line that could confirm it belongs to the listed restart (gap 35 to 40). */
                (30, "archiver process (PID 6) was terminated by signal 15: Terminated"),
                (35.5, "database system was not properly shut down; automatic recovery in progress"),
                (36, "server process (PID 9) was terminated by signal 9: Killed"),
                (38, "database system is ready to accept connections"),
                /* No ready line yet. */
                (46, "server process (PID 10) was terminated by signal 6: Aborted"),
                (47, "database system was not properly shut down; automatic recovery in progress"),
            };
            for (var i = 0; i < lines.Length; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, raw_line_hash)
VALUES ($1,$2,$3,$4,$2,'lifecycle','LOG',$5,$6)",
                    CollectionIdGenerator.Next(), first.AddMinutes(lines[i].Minute), ServerId, ServerName, lines[i].Message, "c-" + i.ToString(CultureInfo.InvariantCulture));
            }

            var asOf = now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            using var doc = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, ServerName, 2, as_of: asOf));
            var crashes = doc.RootElement.GetProperty("crashes").EnumerateArray().ToList();

            Assert.Equal(2, crashes.Count);
            Assert.Contains("signal 6", crashes[0].GetProperty("cause").GetString()!, StringComparison.Ordinal);
            Assert.Equal(JsonValueKind.Null, crashes[0].GetProperty("recovered_at").ValueKind);
            Assert.Contains("signal 9", crashes[1].GetProperty("cause").GetString()!, StringComparison.Ordinal);
            Assert.Equal(first.AddMinutes(10), crashes[1].GetProperty("crashed_at").GetDateTime());
            Assert.Equal(first.AddMinutes(10.5), crashes[1].GetProperty("recovered_at").GetDateTime());
            Assert.False(doc.RootElement.GetProperty("crashes_truncated").GetBoolean());
            Assert.Equal("restart", Assert.Single(doc.RootElement.GetProperty("restarts").EnumerateArray().ToList()).GetProperty("kind").GetString());
        });
    }

    [Fact]
    public async Task CheckpointTrend_AResetThatClimbedPastTheOldValue_IsCountedWhole()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var started = t0.AddDays(-3);
            var rows = new (long Timed, long Requested, double WriteMs, DateTime? Reset)[]
            {
                (100, 10, 1_000, null),
                (101, 10, 1_100, t0.AddDays(-2)),     // the row before has no stamp: a difference, not a reset
                (105, 11, 1_300, t0.AddSeconds(90)),  // reset, and every counter climbed past its old value
                (104, 12, 1_250, t0.AddSeconds(90)),  // restored from a saved copy: two counters fell under the same stamp (#13294)
            };
            for (var i = 0; i < rows.Length; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, checkpoint_write_time_ms, checkpointer_stats_reset, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,$6,$5,$7,$8,$9)",
                    CollectionIdGenerator.Next(), t0.AddMinutes(i), ServerId, ServerName, rows[i].Timed, rows[i].Requested, rows[i].WriteMs, (object?)rows[i].Reset ?? DBNull.Value, started);
            }

            using var doc = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgCheckpointTrend(postgres, ServerName, 2, "2026-03-04T10:30:00Z", bucket_minutes: 5));
            var point = Assert.Single(doc.RootElement.GetProperty("points").EnumerateArray().ToList());

            Assert.Equal(106, point.GetProperty("checkpoints_timed").GetInt64());
            Assert.Equal(12, point.GetProperty("checkpoints_requested").GetInt64());
            Assert.Equal(1_400.0, point.GetProperty("write_ms").GetDouble(), 1);
            Assert.True(point.GetProperty("counter_reset").GetBoolean());
        });
    }

    /* The three trends below read a stats_reset stamp alike: a NULL stamp that becomes a stamp counts only when it is later than the
       previous sample. The I/O trend takes the new value whole on a moved stamp, the two database reads only when a counter fell. */
    [Fact]
    public async Task IoTrend_AResetThatClimbedPastTheOldValue_IsCountedWhole()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var rows = new (string Context, int Minute, long Reads, long? ReadBytes, DateTime? Reset)[]
            {
                ("normal", 0, 6_000, 60_000, null),
                ("normal", 1, 6_600, 66_000, t0.AddDays(-2)),     // the row before has no stamp: a difference, not a reset
                ("normal", 2, 9_000, 90_000, t0.AddSeconds(90)),  // reset, and the counters climbed past their old values
                ("vacuum", 0, 6_000, null, null),                 // bytes derived from op_bytes
                ("vacuum", 1, 9_000, null, t0.AddSeconds(30)),    // the first reset ever
            };
            foreach (var row in rows)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context, reads, op_bytes, read_bytes, stats_reset)
VALUES ($1,$2,$3,$4,'client backend','relation',$5,$6,8192,$7,$8)",
                    CollectionIdGenerator.Next(), t0.AddMinutes(row.Minute), ServerId, ServerName, row.Context, row.Reads,
                    (object?)row.ReadBytes ?? DBNull.Value, (object?)row.Reset ?? DBNull.Value);
            }

            async Task<(double Reads, double Bytes, bool Reset)[]> PointsAsync(string context)
            {
                using var doc = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgIoTrend(
                    postgres, ServerName, "client backend", context, 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, cancellationToken: ct));
                return doc.RootElement.GetProperty("points").EnumerateArray()
                    .Select(p => (p.GetProperty("reads_per_second").GetDouble(), p.GetProperty("read_bytes_per_second").GetDouble(),
                        p.GetProperty("counter_reset").GetBoolean()))
                    .ToArray();
            }

            Assert.Equal(new[] { (10.0, 100.0, false), (150.0, 1_500.0, true) }, await PointsAsync("normal"));
            Assert.Equal(new[] { (150.0, 1_228_800.0, true) }, await PointsAsync("vacuum"));
        });
    }

    [Fact]
    public async Task DatabaseTrend_AResetThatSomeCountersClimbedPast_IsCountedWhole()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var rows = new (string Database, int Minute, long Commits, long TempBytes, long Hits, DateTime? Reset, long? Sessions)[]
            {
                ("app", 0, 1_000, 5_000, 9_000, null, 100),
                ("app", 1, 1_100, 5_100, 9_100, t0.AddDays(-2), null),    // the row before has no stamp: a difference, not a reset
                ("app", 2, 1_500, 5_600, 200, t0.AddSeconds(90), null), // reset (the hits fell), on a row without session counters
                ("app", 3, 1_600, 5_700, 300, t0.AddSeconds(90), 150),  // the session step spans that reset
                ("fresh", 0, 2_000, 3_000, 9_000, null, null),
                ("fresh", 1, 2_300, 3_300, 300, t0.AddSeconds(30), null), // the first reset ever
                ("fresh", 2, 2_350, 3_350, 350, t0.AddSeconds(30), 7),    // the first filled row: no session step
            };
            foreach (var row in rows)
            {
                await SeedDatabaseAsync(connection, ct, t0.AddMinutes(row.Minute), row.Database, row.Commits, row.TempBytes, row.Hits, row.Reset, row.Sessions);
            }

            async Task<JsonElement[]> PointsAsync(string database)
            {
                using var doc = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(
                    postgres, ServerName, database, 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, include_sessions: true, cancellationToken: ct));
                return doc.RootElement.GetProperty("points").EnumerateArray().Select(p => p.Clone()).ToArray();
            }

            var app = await PointsAsync("app");
            Assert.Equal(new long[] { 100, 5_600, 100 }, app.Select(p => p.GetProperty("temp_bytes").GetInt64()).ToArray());
            Assert.Equal(new[] { false, true, false }, app.Select(p => p.GetProperty("counter_reset").GetBoolean()).ToArray());
            Assert.Equal(25.0, app[1].GetProperty("transactions_per_second").GetDouble(), 3);
            Assert.Equal(JsonValueKind.Null, app[1].GetProperty("sessions").ValueKind);
            Assert.Equal(150, app[2].GetProperty("sessions").GetInt64());

            var fresh = await PointsAsync("fresh");
            Assert.Equal(new long[] { 3_300, 50 }, fresh.Select(p => p.GetProperty("temp_bytes").GetInt64()).ToArray());
            Assert.Equal(new[] { true, false }, fresh.Select(p => p.GetProperty("counter_reset").GetBoolean()).ToArray());
            Assert.Equal(JsonValueKind.Null, fresh[1].GetProperty("sessions").ValueKind);
        });
    }

    [Fact]
    public async Task ServerTrend_AResetThatSomeCountersClimbedPast_IsCountedWhole()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var rows = new (string Database, int Minute, long Commits, long TempBytes, long Hits, DateTime? Reset)[]
            {
                ("app", 0, 1_000, 5_000, 9_000, null),
                ("app", 1, 1_100, 5_100, 9_100, t0.AddDays(-2)),       // the row before has no stamp: a difference
                ("app", 2, 1_500, 5_600, 200, t0.AddSeconds(90)),    // reset: the hits fell, the rest climbed past
                ("fresh", 0, 2_000, 3_000, 9_000, null),
                ("fresh", 1, 2_300, 3_300, 300, t0.AddSeconds(30)),  // the first reset ever
                ("fresh", 2, 2_350, 3_350, 350, t0.AddSeconds(30)),
            };
            foreach (var row in rows)
            {
                await SeedDatabaseAsync(connection, ct, t0.AddMinutes(row.Minute), row.Database, row.Commits, row.TempBytes, row.Hits, row.Reset, null);
            }

            using var doc = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgServerTrend(
                postgres, ServerName, 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, cancellationToken: ct));
            var points = doc.RootElement.GetProperty("points").EnumerateArray().ToArray();

            Assert.Equal(new long[] { 2_400, 1_550 }, points.Select(p => p.GetProperty("xact_commit").GetInt64()).ToArray());
            Assert.Equal(new long[] { 3_400, 5_650 }, points.Select(p => p.GetProperty("temp_bytes").GetInt64()).ToArray());
            Assert.All(points, p => Assert.True(p.GetProperty("counter_reset").GetBoolean()));
        });
    }

    /* pg_stat_reset_single_table_counters() moves the database's stats_reset and leaves the database's counters running. */
    [Fact]
    public async Task DatabaseAndServerTrend_AResetOfOneTable_KeepsTheDifference()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            await SeedDatabaseAsync(connection, ct, t0, "app", 2_000_000, 7_000_000, 9_000_000, t0.AddDays(-2), 100);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(1), "app", 2_000_600, 7_000_100, 9_000_500, t0.AddSeconds(30), 130);

            using var database = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(
                postgres, ServerName, "app", 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, include_sessions: true, cancellationToken: ct));
            var point = Assert.Single(database.RootElement.GetProperty("points").EnumerateArray().ToArray());
            Assert.Equal(10.0, point.GetProperty("transactions_per_second").GetDouble(), 3);
            Assert.Equal(100, point.GetProperty("temp_bytes").GetInt64());
            Assert.Equal(30, point.GetProperty("sessions").GetInt64());
            Assert.True(point.GetProperty("counter_reset").GetBoolean());

            using var server = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgServerTrend(
                postgres, ServerName, 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, cancellationToken: ct));
            var total = Assert.Single(server.RootElement.GetProperty("points").EnumerateArray().ToArray());
            Assert.Equal(600, total.GetProperty("xact_commit").GetInt64());
            Assert.Equal(100, total.GetProperty("temp_bytes").GetInt64());
            Assert.True(total.GetProperty("counter_reset").GetBoolean());
        });
    }

    /* #13294: AlloyDB brings its counters back from a saved copy at a restart. Some fall, others are past their old value, and the
       stamp stays. With no stamp on either row the same fall is a crash restart, and the new values count whole. */
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DatabaseAndServerTrend_AFallWithTheSameStamp_IsARestoredCopyAndNotGrowth(bool stamped)
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            DateTime? stamp = stamped ? t0.AddDays(-2) : null;
            await SeedDatabaseAsync(connection, ct, t0, "app", 71_000, 66_000_000, 294_000_000, stamp, 500);
            await SeedDatabaseAsync(connection, ct, t0.AddMinutes(1), "app", 71_600, 66_000_000, 292_000_000, stamp, 490);

            using var database = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(
                postgres, ServerName, "app", 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, include_sessions: true, cancellationToken: ct));
            var point = Assert.Single(database.RootElement.GetProperty("points").EnumerateArray().ToArray());
            Assert.Equal((stamped ? 600 : 71_600) / 60.0, point.GetProperty("transactions_per_second").GetDouble(), 1);
            Assert.Equal(stamped ? 0 : 66_000_000, point.GetProperty("temp_bytes").GetInt64());
            Assert.Equal(stamped ? 0 : 490, point.GetProperty("sessions").GetInt64());
            Assert.True(point.GetProperty("counter_reset").GetBoolean());

            using var server = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgServerTrend(
                postgres, ServerName, 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, cancellationToken: ct));
            var total = Assert.Single(server.RootElement.GetProperty("points").EnumerateArray().ToArray());
            Assert.Equal(stamped ? 600 : 71_600, total.GetProperty("xact_commit").GetInt64());
            Assert.Equal(stamped ? 0 : 66_000_000, total.GetProperty("temp_bytes").GetInt64());
        });
    }

    [Theory]
    [InlineData(true, 0.0)]
    [InlineData(false, 150.0)]
    public async Task IoTrend_AFallWithTheSameStamp_IsARestoredCopyAndNotGrowth(bool stamped, double readsPerSecond)
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            foreach (var (minute, reads) in new[] { (0, 9_600L), (1, 9_000L) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context, reads, op_bytes, read_bytes, stats_reset)
VALUES ($1,$2,$3,$4,'client backend','relation','normal',$5,8192,$5,$6)",
                    CollectionIdGenerator.Next(), t0.AddMinutes(minute), ServerId, ServerName, reads, stamped ? t0.AddDays(-2) : DBNull.Value);
            }

            using var doc = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgIoTrend(
                postgres, ServerName, "client backend", "normal", 1, "2026-03-04T10:30:00Z", bucket_minutes: 1, cancellationToken: ct));
            var point = Assert.Single(doc.RootElement.GetProperty("points").EnumerateArray().ToArray());
            Assert.Equal(readsPerSecond, point.GetProperty("reads_per_second").GetDouble(), 1);
            Assert.Equal(readsPerSecond, point.GetProperty("read_bytes_per_second").GetDouble(), 1);
            Assert.True(point.GetProperty("counter_reset").GetBoolean());
        });
    }

    /// <summary>
    /// #13421: samples of node A, of node B that counted for days before it became the writer, and of node A again. The first and the last
    /// stamp are the same, and no step between the two nodes is work.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WriteStats_AFailoverAndBack_WithholdsTheFamilies_AndTheTrendCountsNothing(bool stamped)
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var rows = new (long Timed, DateTime Start)[] { (10, t0.AddDays(-3)), (1_000, t0.AddDays(-5)), (12, t0.AddDays(-3)), (13, t0.AddDays(-3)) };
            for (var i = 0; i < rows.Length; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, buffers_clean, wal_records, checkpointer_stats_reset, bgwriter_stats_reset, wal_stats_reset, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,$5,$5,$5,$5,$6,$6,$6,$7)",
                    CollectionIdGenerator.Next(), t0.AddMinutes(i), ServerId, ServerName, rows[i].Timed, stamped ? rows[i].Start : DBNull.Value, rows[i].Start);
            }

            var window = await DarlingPgWriteStatsReader.GetPgWriteStatsAsync(postgres, ServerId, t0, t0.AddMinutes(10), ct);
            Assert.NotNull(window);
            Assert.True(window.ResetDuringWindow);
            Assert.Null(window.CheckpointsTimed);
            Assert.Null(window.BuffersClean);
            Assert.Null(window.WalRecords);

            var point = Assert.Single(await DarlingPgWriteStatsReader.GetPgCheckpointTrendAsync(postgres, ServerId, t0, t0.AddMinutes(10), 60, ct));
            Assert.Equal(1, point.CheckpointsTimed);
            Assert.True(point.CounterReset);
        });
    }

    /// <summary>#13421: the reads of <c>pg_database_stats</c> and <c>pg_io_stats</c> over the same failover and back.</summary>
    [Fact]
    public async Task DatabaseServerAndIoReads_AFailoverAndBack_CountOnlyWhatOneNodeDid()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            DateTime a = t0.AddDays(-3), b = t0.AddDays(-5);
            var rows = new (long Count, DateTime Reset, long Sessions)[] { (1_000, a, 10), (900_000, b, 5_000), (1_020, a, 12), (1_050, a, 15) };
            for (var i = 0; i < rows.Length; i++)
            {
                await SeedDatabaseAsync(connection, ct, t0.AddMinutes(i), "app", rows[i].Count, rows[i].Count, rows[i].Count, rows[i].Reset, rows[i].Sessions);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context, reads, stats_reset)
VALUES ($1,$2,$3,$4,'client backend','relation','normal',$5,$6)",
                    CollectionIdGenerator.Next(), t0.AddMinutes(i), ServerId, ServerName, rows[i].Count, rows[i].Reset);
            }

            var server = Assert.Single(await DarlingPgTrendReader.GetServerTrendAsync(postgres, ServerId, t0, t0.AddMinutes(10), 60, ct));
            Assert.Equal(30, server.XactCommit);
            Assert.True(server.CounterReset);

            async Task<object[]> RowAsync(string sql, params object[] values)
            {
                await using var command = new NpgsqlCommand(sql, connection);
                foreach (var value in values)
                {
                    command.Parameters.AddWithValue(value);
                }

                await using var reader = await command.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                return Enumerable.Range(0, reader.FieldCount).Select(reader.GetValue).ToArray();
            }

            var end = t0.AddMinutes(10);
            var database = await RowAsync($"SELECT xact_commit, sessions, counter_resets FROM ({DarlingPgTrendReader.DatabaseTrendSql}) AS t", ServerId, "app", t0, end, 60);
            Assert.Equal(30, Convert.ToInt64(database[0]));
            Assert.Equal(3, Convert.ToInt64(database[1]));
            Assert.Equal(2, Convert.ToInt64(database[2]));

            var summary = await RowAsync($"SELECT xact_commit, stats_reset_count FROM ({DarlingPgDatabaseReader.PgDatabaseSql}) AS t", ServerId, t0, end, 10);
            Assert.Equal(30, Convert.ToInt64(summary[0]));
            Assert.Equal(2, Convert.ToInt32(summary[1]));

            var io = await DarlingPgTrendReader.GetIoTrendAsync(postgres, ServerId, "client backend", "normal", t0, end, 60, ct);
            Assert.Equal(30, Assert.Single(io).Reads);
        });
    }

    /// <summary>
    /// #13421: every read of the deadlock and session counters, over node A, node B with days of higher totals, and node A again. Each
    /// counts what node A did between two samples of its own.
    /// </summary>
    [Fact]
    public async Task DeadlocksAndSessions_AFailoverAndBack_AreTheSameInEveryRead()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var end = t0.AddMinutes(10);
            DateTime a = t0.AddDays(-3), b = t0.AddDays(-5);
            var rows = new (long Count, DateTime Reset, long Sessions)[] { (1_000, a, 10), (900_000, b, 5_000), (1_020, a, 12), (1_050, a, 15) };
            for (var i = 0; i < rows.Length; i++)
            {
                await SeedDatabaseAsync(connection, ct, t0.AddMinutes(i), "app", rows[i].Count, 0, 0, rows[i].Reset, rows[i].Sessions);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, wal_bytes, wal_records, checkpointer_stats_reset, wal_stats_reset, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,$5,$5,$6,$6,$6)",
                    CollectionIdGenerator.Next(), t0.AddMinutes(i), ServerId, ServerName, rows[i].Count, rows[i].Reset);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_database_stats SET deadlocks = xact_commit WHERE server_id = $1", ServerId);

            async Task<long> CountAsync(string sql, int ordinal, params object[] values)
            {
                await using var command = new NpgsqlCommand(sql, connection);
                foreach (var value in values)
                {
                    command.Parameters.AddWithValue(value);
                }

                await using var reader = await command.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                return Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture);
            }

            var counters = Assert.Single(await DarlingPgDatabaseReader.GetPgDatabaseCountersAsync(postgres, ServerId, t0, end, ct));
            var midpoint = t0.AddMinutes(5);
            var counted = new (string Read, long Count)[]
            {
                ("database", await CountAsync($"SELECT deadlocks FROM ({DarlingPgDatabaseReader.PgDatabaseSql}) AS t", 0, ServerId, t0, end, 10)),
                ("fleet", await CountAsync(DarlingFleetReader.FleetPgDeadlockSql, 1, t0, end)),
                ("card", await CountAsync(ViewerDataService.ServerSummaryPgDeadlockSql, 0, ServerId, t0)),
                ("cards", await CountAsync(ViewerDataService.FleetSummaryPgDeadlockSql, 1, new[] { ServerId }, t0)),
                ("deadlock fact", await CountAsync($"SELECT deadlocks FROM ({PgTargetFactCollector.PgTargetDatabaseCountersSql}) AS t", 0, ServerId, t0, end, midpoint, 600d)),
                ("timed checkpoints fact", await CountAsync($"SELECT checkpoints_timed FROM ({PgTargetFactCollector.PgTargetCheckpointSql}) AS t", 0, ServerId, t0, end, 600d)),
                ("WAL fact", await CountAsync($"SELECT wal_bytes FROM ({PgTargetFactCollector.PgTargetWalVolumeSql}) AS t", 0, ServerId, t0, end)),
            };

            Assert.All(counted, read => Assert.Equal((read.Read, 30L), read));
            Assert.Equal(3, counters.Sessions);
            Assert.Equal(3, await CountAsync(PgTargetFactCollector.PgTargetSessionEndingsSql, 1, ServerId, t0, end));
        });
    }

    /* A filled row (sessions not null) carries tup_returned, as the collector stores it. */
    private static Task SeedDatabaseAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string database, long commits, long tempBytes, long hits, DateTime? reset, long? sessions) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset, tup_returned, sessions)
VALUES ($1,$2,$3,$4,$5,$6,0,0,$11,0,$7,0,$8,$9,$10)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, database, commits, tempBytes, (object?)reset ?? DBNull.Value,
            sessions is null ? DBNull.Value : 1L, (object?)sessions ?? DBNull.Value, hits);

    internal static async Task SeedSessionAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, long backendId, int pid, string state, long stateMs, bool idle,
        int serverId = ServerId, string serverName = ServerName)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_session_states (collection_id, collection_time, server_id, server_name, backend_id, pid, state, xact_duration_ms, state_duration_ms, query_duration_ms, backend_duration_ms, horizon_age, is_idle_in_transaction, is_horizon_holder, state_is_redacted, total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions) "
            + "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $8, $8, -1, $9, FALSE, FALSE, 10, 2, 4, 4)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, backendId, pid, state, stateMs, idle);
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #12707 reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
