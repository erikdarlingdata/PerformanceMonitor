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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact seeds its own scratch database. */
/// <summary>#14004: a lookup at a known snapshot time reads that snapshot's chunk, not the kept history of the server.</summary>
public sealed class SnapshotLookupChunksLiveTests
{
    /// <summary>The readable secondary lookup reads no row of the group history that is older than the snapshots it needs.</summary>
    [Fact]
    public async Task TheRoleLookup_ReadsNoOlderGroupRows()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live role lookup test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        var now = LiveClock.AnchoredEnd();
        var days = Enumerable.Range(0, 12).Select(day => (now.AddDays(-2 * day).AddMinutes(-2), "ag1", day == 0 ? "SECONDARY" : "PRIMARY", "InGroup")).ToArray();
        await ReadableSecondaryIndexUsageLiveTests.SeedAsync(connection, 1400401, "ix-long-history", now, days, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.ag_replica_states, collect.ag_database_replica_states");

        await using var transaction = await connection.BeginTransactionAsync(ct);
        var copies = await DarlingReadableSecondaryDatabases.ReadAsync(connection, 1400401, [("InGroup", now.AddHours(-1))], now, 30, ct);
        /* Only the newest member row can give this answer, so the lookup did read the table. */
        Assert.Equal(["InGroup"], copies.Now);

        Assert.Equal(0, await OlderRowsReadAsync(connection, transaction, "ag_database_replica_states", now.AddDays(-1), ct));
    }

    /// <summary>
    /// #14044: the planner takes no chunk of the readable secondary lookup that lies before the time it needs: 15 days for the groups, the
    /// states and the properties, the last days for the runs and the health capture. A chunk in a plan stays locked until the transaction ends.
    /// One server has group members and was a secondary, the other has none and is judged by the Query Store runs.
    /// </summary>
    [Fact]
    public async Task TheRoleLookup_PlansNoChunkBeforeItsBounds()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live role lookup plan test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        var now = LiveClock.AnchoredEnd();
        await DarlingMcpTestData.RegisterServerAsync(connection, 1404401, "plan-members", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 1404402, "plan-no-members", ct);
        const string days = " FROM generate_series(0, 27) AS d (day), (VALUES (1404401, 'plan-members'), (1404402, 'plan-no-members')) AS s (id, name)";
        const string key = "d.day * 10 + s.id - 1404400, $1::timestamp - make_interval(days => d.day, mins => 5), s.id, s.name";
        foreach (var insert in new[]
        {
            $"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, ag_replica_role) SELECT {key}, 'Primary' {days}",
            $"INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, is_local, role_desc) SELECT {key}, 'ag1', s.name, true, CASE WHEN d.day = 3 THEN 'SECONDARY' ELSE 'PRIMARY' END {days}",
            $"INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) SELECT {key}, 'ag1', 'InGroup', s.name, true {days} WHERE s.id = 1404401",
            $"INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local) SELECT {key}, 'dag', 'ag1', 'PRIMARY', true {days}",
            $"INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) SELECT {key}, 'InGroup', 5, 'ONLINE', false {days}",
            $"INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state) SELECT {key}, 'InGroup', 'READ_WRITE' {days}",
            $"INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, fanout_item_count) SELECT d.day * 10 + s.id - 1404400 + c.n * 1000, $1::timestamp - make_interval(days => d.day, mins => 2), s.id, s.name, c.name, 'SUCCESS', 5, 1, 1 {days}, (VALUES (1, 'query_store'), (2, 'query_store_hints'), (3, 'dag_link_states')) AS c (n, name)",
        })
        {
            await using var command = new NpgsqlCommand(insert, connection);
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now });
            await command.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE");
        var before = new Dictionary<string, uint[]>();
        foreach (var (table, bound) in new[]
        {
            ("server_properties", 17), ("ag_replica_states", 17), ("ag_database_replica_states", 17), ("dag_link_states", 17), ("database_states", 17),
            ("query_store_health", 4), ("collection_log", 4),
        })
        {
            await using var chunks = new NpgsqlCommand($"SELECT array_agg(c::oid) FROM show_chunks('collect.{table}', older_than => $1::timestamp) AS c", connection);
            chunks.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now.AddDays(-bound) });
            before[table] = await chunks.ExecuteScalarAsync(ct) as uint[] ?? [];
            Assert.True(before[table].Length >= 5, $"the history of {table} must lie in several chunks");
        }

        await using var transaction = await connection.BeginTransactionAsync(ct);
        var members = await DarlingReadableSecondaryDatabases.ReadAsync(connection, 1404401, [("InGroup", now.AddHours(-1))], now, 30, ct);
        var noMembers = await DarlingReadableSecondaryDatabases.ReadAsync(connection, 1404402, [("InGroup", now.AddHours(-1))], now, 30, ct);
        Assert.Equal(["InGroup"], members.Recent);
        Assert.Empty(noMembers.Now);

        var planned = new List<string>();
        foreach (var (table, chunks) in before)
        {
            await using var locks = new NpgsqlCommand("SELECT count(DISTINCT relation) FROM pg_locks WHERE pid = pg_backend_pid() AND relation = ANY($1)", connection, transaction);
            locks.Parameters.Add(new NpgsqlParameter { Value = chunks, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Oid });
            var count = (long)(await locks.ExecuteScalarAsync(ct))!;
            if (count > 0)
            {
                planned.Add($"{table}: {count}");
            }
        }

        Assert.Empty(planned);
    }

    /// <summary>
    /// #14089: the readable-secondary facts of servers with recent rows take no chunk that lies before the first look back, asked for one server
    /// or for several. A server whose rows all are 10 days old or older is still judged by them.
    /// </summary>
    [Fact]
    public async Task TheSecondaryFacts_PlanNoChunkBeforeTheirBounds()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live readable-secondary facts plan test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        var now = LiveClock.AnchoredEnd();
        const int first = 1408901, second = 1408902, old = 1408903;
        const string rows = " FROM generate_series(0, 27) AS d (day), (VALUES (1408901, 'facts-first', 0), (1408902, 'facts-second', 0), (1408903, 'facts-old', 10)) AS s (id, name, from_day) WHERE d.day >= s.from_day";
        const string key = "d.day * 10 + s.id - 1408900, $1::timestamp - make_interval(days => d.day, mins => 5), s.id, s.name";
        foreach (var insert in new[]
        {
            $"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, ag_replica_role) SELECT {key}, 'Primary' {rows}",
            $"INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, is_local, role_desc) SELECT {key}, 'ag1', s.name, true, CASE WHEN s.from_day = 0 THEN 'PRIMARY' ELSE 'SECONDARY' END {rows}",
            $"INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, readonly_reason) SELECT {key}, 'db1', 'READ_ONLY', CASE WHEN s.from_day = 0 THEN 0 ELSE 8 END {rows}",
            $"INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, fanout_item_count) SELECT d.day * 10 + s.id - 1408900 + c.n * 1000, $1::timestamp - make_interval(days => d.day, mins => 2), s.id, s.name, c.name, 'SUCCESS', 5, 1, 0 FROM generate_series(0, 27) AS d (day), (VALUES (1408901, 'facts-first', 0), (1408902, 'facts-second', 0), (1408903, 'facts-old', 10)) AS s (id, name, from_day), (VALUES (1, 'query_store'), (2, 'query_store_hints')) AS c (n, name) WHERE d.day >= s.from_day",
        })
        {
            await using var command = new NpgsqlCommand(insert, connection);
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now });
            await command.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE");
        var before = new Dictionary<string, uint[]>();
        foreach (var table in new[] { "server_properties", "ag_replica_states", "query_store_health", "collection_log" })
        {
            await using var chunks = new NpgsqlCommand($"SELECT array_agg(c::oid) FROM show_chunks('collect.{table}', older_than => $1::timestamp) AS c", connection);
            chunks.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now.AddDays(-4) });
            before[table] = await chunks.ExecuteScalarAsync(ct) as uint[] ?? [];
            Assert.True(before[table].Length >= 5, $"the history of {table} must lie in several chunks");
        }

        var planned = new List<string>();
        foreach (var ids in new int[][] { [first], [first, second] })
        {
            await using var transaction = await connection.BeginTransactionAsync(ct);
            var facts = await DarlingQueryStoreReadableSecondary.ReadFactsAsync(connection, ids, now, 30, ct);
            Assert.Equal(ids, facts.Select(f => f.ServerId).Order());
            Assert.All(facts, f => Assert.Equal(("Primary", 1L, 0L, true, (long?)1L), (f.Role, f.HealthDatabases, f.HealthSecondaryDatabases, f.RunExists, f.HintsRows)));
            foreach (var (table, chunks) in before)
            {
                await using var locks = new NpgsqlCommand("SELECT count(DISTINCT relation) FROM pg_locks WHERE pid = pg_backend_pid() AND relation = ANY($1)", connection, transaction);
                locks.Parameters.Add(new NpgsqlParameter { Value = chunks, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Oid });
                var count = (long)(await locks.ExecuteScalarAsync(ct))!;
                if (count > 0)
                {
                    planned.Add($"{ids.Length} servers, {table}: {count}");
                }
            }
        }

        Assert.Empty(planned);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.NotNull(await DarlingQueryStoreReadableSecondary.MessageAsync(dataSource, old, "facts-old", 30, ct));
        Assert.Null(await DarlingQueryStoreReadableSecondary.MessageAsync(dataSource, first, "facts-first", 30, ct));
        var fleet = await DarlingQueryStoreReadableSecondary.MessagesAsync(
            dataSource, [new(first, "facts-first", true), new(second, "facts-second", true), new(old, "facts-old", true)], 30, ct);
        Assert.Equal(old, Assert.Single(fleet).Key);
    }

    /// <summary>The stored plans of a few snapshot rows come from the chunks of those rows.</summary>
    [Fact]
    public async Task TheStoredPlanBatch_ReadsNoOlderSnapshotRows()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live stored plan batch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        var now = LiveClock.AnchoredEnd();
        await DarlingMcpTestData.RegisterServerAsync(connection, 1400402, "plan-history", ct);
        foreach (var day in Enumerable.Range(0, 12))
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, request_id, query_plan) VALUES ($1,$2,1400402,'plan-history',51,0,'<plan/>')",
                CollectionIdGenerator.Next(), now.AddDays(-day));
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_snapshots");

        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (var batch = new NpgsqlCommand(DarlingStoredPlanReader.QuerySnapshotPlansBatchSql, connection, transaction))
        {
            batch.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 1400402 });
            batch.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = [now] });
            batch.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = [51] });
            batch.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = [0] });
            await using var reader = await batch.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal((now, "<plan/>"), (reader.GetDateTime(0), reader.GetString(3)));
            Assert.False(await reader.ReadAsync(ct));
        }

        Assert.Equal(0, await OlderRowsReadAsync(connection, transaction, "query_snapshots", now.AddDays(-1), ct));
    }

    /// <summary>The rows this transaction read from the table's chunks that end before <paramref name="olderThan"/>.</summary>
    private static async Task<long> OlderRowsReadAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string table, DateTime olderThan, CancellationToken ct)
    {
        await using var counts = new NpgsqlCommand($@"
SELECT count(*), COALESCE(sum(COALESCE(s.seq_tup_read, 0) + COALESCE(s.idx_tup_fetch, 0)), 0)::bigint
FROM show_chunks('collect.{table}', older_than => $1::timestamp) AS c
LEFT JOIN pg_stat_xact_all_tables AS s ON s.relid = c", connection, transaction);
        counts.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = olderThan });
        await using var older = await counts.ExecuteReaderAsync(ct);
        Assert.True(await older.ReadAsync(ct));
        Assert.True(older.GetInt64(0) >= 5, "the history must lie in several chunks");
        return older.GetInt64(1);
    }
}
