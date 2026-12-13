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
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and touches nothing on the shared one, so it is not
   serialized against the live-postgres collection. */

/// <summary>
/// #11246: Lite reads the plan handle of every bad actor in one pass over the window, because a DuckDB lookup per plan scans every
/// archived file of the window again. Darling keeps one lookup per plan, and this pins why that is cheap here: the lookup walks
/// <c>idx_query_stats_server_hash_time</c> (server, hash, newest first) and stops at the first row that has a handle, so what it reads
/// is the handful of newest rows of one hash, however long the window is. A batched read over the hashes would read the whole window
/// of each hash instead, so Darling does not batch it. The test reads the plan from EXPLAIN (ANALYZE) on a seed of a week of hourly
/// collections for 1,500 hashes, where the newest rows of the probed hash have no handle, so the lookup has to read past them.
/// </summary>
public sealed class PlanHandleLookupReadShapeLiveTests
{
    private const string ServerName = "a11246-handle-lookup";
    private const int Hashes = 1_500;
    private const int Hours = 168;
    private const int HandlelessNewest = 6;

    [Fact]
    public async Task TheHandleLookup_ReadsTheNewestRowsOfOneHash_NotTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live plan tests (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var serverId = ServerIdHelper.GetDeterministicHashCode(ServerName);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, ServerName, ct);
        var now = DarlingMcpTestData.Naive(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));

        /* The newest HandlelessNewest rows of every hash carry an empty handle (the lookup skips them), the older ones a handle. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_stats
                  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                   statement_start_offset, statement_end_offset, query_text, delta_execution_count, delta_worker_time, delta_elapsed_time,
                   delta_logical_reads, delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time,
                   max_elapsed_time, min_dop, max_dop, sample_interval_seconds)
              SELECT $1 + g * 1000 + h, $2 - (h * interval '1 hour'), $3, $4, 'PlanDb', '0xH' || g, '0xP' || g, '0xS' || g,
                     CASE WHEN h <= $7 THEN '' ELSE '0xL' || g || '_' || h END, 10, 20, 'SELECT 1', 10, 100, 100, 100, 0, 0, 1, 100, 1, 100, 1, 1, 3600
              FROM generate_series(1, $5) AS g CROSS JOIN generate_series(0, $6) AS h",
            CollectionIdGenerator.Next(), now, serverId, ServerName, Hashes, Hours - 1, HandlelessNewest);
        /* The index is created by the service at start, not by a migration, so a test store makes sure it is there. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "CREATE INDEX IF NOT EXISTS idx_query_stats_server_hash_time ON collect.query_stats (server_id, query_hash, collection_time DESC)");
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_stats");

        foreach (var database in new[] { "", "PlanDb" })
        {
            await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + PgDrillDownCollector.PlanHandleLookupSql, connection);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "0xH" + (Hashes / 2) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = database });
            var doc = JsonDocument.Parse((string)(await command.ExecuteScalarAsync(ct))!).RootElement[0];

            var read = Reads(doc.GetProperty("Plan"), "query_stats").ToList();
            var rows = read.Sum(n => (n.Rows + n.Removed) * n.Loops);
            TestContext.Current.SendDiagnosticMessage(string.Format(CultureInfo.InvariantCulture,
                "database '{0}': {1} ms, {2} rows of query_stats read [{3}], table has {4}", database,
                doc.GetProperty("Execution Time").GetDouble(), rows,
                string.Join("; ", read.Select(n => $"{n.NodeType} loops={n.Loops} rows={n.Rows} removed={n.Removed}")), Hashes * Hours));

            /* The hash has Hours rows. A read past the HandlelessNewest empty ones and the one that answers is a few rows, a scan of the window is 168. */
            Assert.NotEmpty(read);
            Assert.True(rows <= HandlelessNewest + 4,
                $"the handle lookup read {rows} rows of query_stats for one hash (database '{database}'), where the newest {HandlelessNewest} have no handle and the next answers: " +
                "it has to stop at the first row with a handle, not read the hash's window");
        }
    }

    /// <summary>
    /// A tie on collection time takes the row Lite's batch read takes: the database that sorts first by bytes (a NULL one before any name, a
    /// capital before a lowercase letter whatever the store's collation), then the smaller handle (#11246).
    /// </summary>
    [Fact]
    public async Task ARowsTie_TakesTheDatabaseThatSortsFirstByBytes_ThenTheSmallerHandle()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live plan tests (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var serverId = ServerIdHelper.GetDeterministicHashCode(ServerName);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, ServerName, ct);
        var tie = DarlingMcpTestData.Naive(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc)).AddMinutes(-30);

        /* All at one instant. A wrong row goes in first and another goes in last, so a scan of the heap in either direction, or a collation that
           ignores case, does not land on the expected one. */
        foreach (var (database, handle, start) in new[] { ("dbA", "H2", 3), ("DbB", "H0", 5), ("DbB", "H1", 1) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO query_stats
                      (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                       statement_start_offset, statement_end_offset, query_text, delta_execution_count, delta_worker_time, delta_elapsed_time,
                       delta_logical_reads, delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time,
                       max_elapsed_time, min_dop, max_dop, sample_interval_seconds)
                  VALUES ($1, $2, $3, $4, $5, '0xT', '0xP', '0xS', $6, $7, $8, 'SELECT 1', 10, 100, 100, 100, 0, 0, 1, 100, 1, 100, 1, 1, 3600)",
                CollectionIdGenerator.Next(), tie, serverId, ServerName, database, handle, start, start + 1);
        }

        async Task<string> LookupAsync(string database)
        {
            await using var command = new NpgsqlCommand(PgDrillDownCollector.PlanHandleLookupSql, connection);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "0xT" });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = database });
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            return reader.GetString(0) + " " + reader.GetInt32(1);
        }

        Assert.Equal("H0 5", await LookupAsync(""));
        Assert.Equal("H0 5", await LookupAsync("DbB"));
        Assert.Equal("H2 3", await LookupAsync("dbA"));
    }

    private sealed record Read(string NodeType, long Loops, long Rows, long Removed);

    private static System.Collections.Generic.IEnumerable<Read> Reads(JsonElement node, string relation)
    {
        long Get(string p) => node.TryGetProperty(p, out var v) && v.ValueKind == JsonValueKind.Number ? (long)v.GetDouble() : 0;
        if (node.TryGetProperty("Relation Name", out var r) && r.GetString() == relation)
            yield return new Read(node.GetProperty("Node Type").GetString()!, Get("Actual Loops"), Get("Actual Rows"), Get("Rows Removed by Filter") + Get("Rows Removed by Index Recheck"));

        if (node.TryGetProperty("Plans", out var plans))
        {
            foreach (var child in plans.EnumerateArray())
            {
                foreach (var n in Reads(child, relation))
                    yield return n;
            }
        }
    }
}
