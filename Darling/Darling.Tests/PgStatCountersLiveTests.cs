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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test makes its own scratch database through ScratchPostgres and reads that database's own statistics. */
/// <summary>
/// The counters #12051 and #12053 keep, read live: the collector statements return them from the server's own views, a
/// statistics reset makes them fall and moves <c>stats_reset</c>, and the store tables hold a column for every payload column.
/// </summary>
public sealed class PgStatCountersLiveTests
{
    private static string? Pg => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task DatabaseCounters_AreReadAndFallAfterAStatisticsReset()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live counter tests.");
        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            var major = await MajorAsync(connection, ct);
            Assert.SkipWhen(major < 14, "The session columns need PostgreSQL 14 or later.");

            await ExecAsync(connection, "CREATE TABLE pg_counter_probe (id int, pad text)", ct);
            await ExecAsync(connection, "INSERT INTO pg_counter_probe SELECT g, 'x' FROM generate_series(1, 500) AS g", ct);
            await ExecAsync(connection, "UPDATE pg_counter_probe SET pad = 'y'", ct);
            await ExecAsync(connection, "DELETE FROM pg_counter_probe WHERE id <= 100", ct);

            var before = await ReadDatabaseRowAsync(connection, major, ct);
            Assert.True(before["tup_inserted"] >= 500, "the inserts are not in tup_inserted");
            Assert.True(before["tup_updated"] >= 500, "the updates are not in tup_updated");
            Assert.True(before["tup_deleted"] >= 100, "the deletes are not in tup_deleted");
            Assert.True(before["sessions"] >= 1, "the session is not in sessions");
            Assert.True(before["session_time"] > 0, "session_time is empty on a server that has the column");

            /* An unknown or old server reads the seven session columns as NULL, never as zero. */
            var oldRow = await ReadDatabaseRowAsync(connection, 13, ct);
            Assert.All(new[] { "session_time", "active_time", "idle_in_transaction_time", "sessions", "sessions_abandoned", "sessions_fatal", "sessions_killed" },
                name => Assert.True(double.IsNaN(oldRow[name]), name + " is not NULL on the pre-14 statement"));
            Assert.True(oldRow["tup_inserted"] >= 500, "the pre-14 statement dropped a counter that needs no gate");

            var resetBefore = await ScalarAsync(connection, "SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()", ct);
            await ExecAsync(connection, "SELECT pg_stat_reset()", ct);
            var after = await ReadDatabaseRowAsync(connection, major, ct);
            Assert.True(after["tup_inserted"] < before["tup_inserted"], "tup_inserted did not fall after pg_stat_reset");
            var resetAfter = await ScalarAsync(connection, "SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()", ct);
            Assert.NotEqual(resetBefore, resetAfter);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TableCounters_AreReadAndFallAfterAStatisticsReset()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live counter tests.");
        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);

            /* Above the collector's size floor, with room in each page so an update that touches no index can be a HOT update. */
            await ExecAsync(connection, "CREATE TABLE pg_counter_probe (id int PRIMARY KEY, pad text, filler text) WITH (fillfactor = 50)", ct);
            await ExecAsync(connection, "INSERT INTO pg_counter_probe SELECT g, 'x', repeat('f', 400) FROM generate_series(1, 6000) AS g", ct);
            await ExecAsync(connection, "SELECT count(*) FROM pg_counter_probe WHERE pad = 'x'", ct);
            await ExecAsync(connection, "SELECT count(*) FROM pg_counter_probe WHERE pad = 'x'", ct);
            await ExecAsync(connection, "SELECT pad FROM pg_counter_probe WHERE id = 7", ct);
            await ExecAsync(connection, "UPDATE pg_counter_probe SET pad = 'y' WHERE id <= 50", ct);

            var before = await ReadTableRowAsync(connection, ct);
            Assert.True(before["seq_scan"] >= 2, "the table scans are not in seq_scan");
            Assert.True(before["seq_tup_read"] >= 12000, "the rows the scans read are not in seq_tup_read");
            Assert.True(before["n_tup_ins"] >= 6000, "the inserts are not in n_tup_ins");
            Assert.True(before["n_tup_upd"] >= 50, "the updates are not in n_tup_upd");
            Assert.True(before["n_tup_hot_upd"] > 0, "no update was counted as HOT");

            await ExecAsync(connection, "SELECT pg_stat_reset()", ct);
            var after = await ReadTableRowAsync(connection, ct);
            Assert.True(after["seq_scan"] < before["seq_scan"], "seq_scan did not fall after pg_stat_reset");
            Assert.True(after["n_tup_upd"] < before["n_tup_upd"], "n_tup_upd did not fall after pg_stat_reset");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// pg_stat_user_tables.idx_scan and idx_tup_fetch are NULL for a table with no index (#12051). The collector keeps a
    /// measured zero for them, so a large heap with no index reads as every scan sequential rather than as not recorded.
    /// </summary>
    [Fact]
    public async Task ATableWithNoIndex_ReadsZeroIndexScans_NotNull()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live counter tests.");
        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);

            await ExecAsync(connection, "CREATE TABLE pg_counter_noindex (id int, pad text, filler text)", ct);
            await ExecAsync(connection, "INSERT INTO pg_counter_noindex SELECT g, 'x', repeat('f', 400) FROM generate_series(1, 6000) AS g", ct);
            await ExecAsync(connection, "SELECT count(*) FROM pg_counter_noindex WHERE pad = 'x'", ct);

            var row = await ReadTableRowAsync(connection, ct, "pg_counter_noindex");
            Assert.True(row["seq_scan"] >= 1, "the table scan is not in seq_scan");
            Assert.Equal(0d, row["idx_scan"]);
            Assert.Equal(0d, row["idx_tup_fetch"]);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheStoreTablesHoldEveryColumnTheCollectorsWrite()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live counter tests.");
        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            foreach (var collector in new (string Table, IReadOnlyList<CollectorColumn> Columns)[]
                     {
                         (PgDatabaseStatsCollector.Instance.TargetTable, PgDatabaseStatsCollector.Instance.PayloadColumns),
                         (PgTableBloatStatsCollector.Instance.TargetTable, PgTableBloatStatsCollector.Instance.PayloadColumns),
                     })
            {
                var held = new HashSet<string>(StringComparer.Ordinal);
                await using var command = new NpgsqlCommand(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = $1", connection);
                command.Parameters.AddWithValue(collector.Table);
                await using (var reader = await command.ExecuteReaderAsync(ct))
                {
                    while (await reader.ReadAsync(ct))
                    {
                        held.Add(reader.GetString(0));
                    }
                }

                var missing = collector.Columns.Select(c => c.Name).Where(n => !held.Contains(n)).ToList();
                Assert.True(missing.Count == 0, collector.Table + " has no column for: " + string.Join(", ", missing));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<int> MajorAsync(NpgsqlConnection connection, CancellationToken ct)
        => (int.Parse((string)(await ScalarAsync(connection, "SHOW server_version_num", ct))!, System.Globalization.CultureInfo.InvariantCulture)) / 10000;

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
        await FlushStatsAsync(connection, ct);
    }

    /* The cumulative statistics of 15 and later are shared-memory counters a session publishes at the end of a transaction, at most once a second unless forced. */
    private static async Task FlushStatsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var probe = new NpgsqlCommand("SELECT count(*) FROM pg_proc WHERE proname = 'pg_stat_force_next_flush'", connection);
        if ((long)(await probe.ExecuteScalarAsync(ct))! > 0)
        {
            await using var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush()", connection);
            await flush.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        var value = await command.ExecuteScalarAsync(ct);
        return value is DBNull ? null : value;
    }

    /// <summary>The collector's own statement, one row for the connected database. NULL reads as NaN.</summary>
    private static async Task<Dictionary<string, double>> ReadDatabaseRowAsync(NpgsqlConnection connection, int major, CancellationToken ct)
    {
        await FlushStatsAsync(connection, ct);
        await using var command = new NpgsqlCommand(PgDatabaseStatsCollector.BuildQueryText(major), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var database = (string)(await Task.FromResult(connection.Database));
        while (await reader.ReadAsync(ct))
        {
            if (!reader.IsDBNull(0) && reader.GetString(0) == database)
            {
                return Row(reader, skip: 1);
            }
        }

        throw new Xunit.Sdk.XunitException("the collector statement returned no row for the connected database");
    }

    private static async Task<Dictionary<string, double>> ReadTableRowAsync(NpgsqlConnection connection, CancellationToken ct, string table = "pg_counter_probe")
    {
        await FlushStatsAsync(connection, ct);
        await using var command = new NpgsqlCommand(PgTableBloatStatsCollector.QueryText, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (reader.GetString(reader.GetOrdinal("table_name")) == table)
            {
                return Row(reader, skip: 0);
            }
        }

        throw new Xunit.Sdk.XunitException("the collector statement returned no row for the probe table, which is above its size floor");
    }

    private static Dictionary<string, double> Row(NpgsqlDataReader reader, int skip)
    {
        var row = new Dictionary<string, double>(StringComparer.Ordinal);
        for (var i = skip; i < reader.FieldCount; i++)
        {
            var type = reader.GetFieldType(i);
            if (type == typeof(long) || type == typeof(int) || type == typeof(double))
            {
                row[reader.GetName(i)] = reader.IsDBNull(i) ? double.NaN : Convert.ToDouble(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture);
            }
        }

        return row;
    }
}
