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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact seeds its own scratch database. */
/// <summary>#14090: the data start read plans the oldest chunk and the window's chunks, and answers what the open walk answers.</summary>
public sealed class DataWindowFloorChunksLiveTests
{
    private const int OldServer = -1409001;
    private const int LateServer = -1409002;
    private const int QuietServer = -1409003;
    private const int HistoryDays = 70;
    private const int DroppedDays = 25;

    /// <summary>
    /// Each chunk between the oldest one and the window is held under an exclusive lock, so a read that plans one fails on lock_timeout.
    /// The oldest chunks are dropped first, as a purge leaves a store.
    /// </summary>
    [Fact]
    public async Task TheRead_PlansNoChunkBetweenTheOldestAndTheWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        /* The quiet server's start is its first collection, which only the open walk can prove. */
        await DarlingMcpTestData.ExecAsync(holder, ct, $"DELETE FROM collect.servers WHERE server_id = {QuietServer}");
        await using var store = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=1000" });

        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-6);
        var planned = new List<string>();
        foreach (var (relation, source, walks) in Sources())
        {
            await using var transaction = await holder.BeginTransactionAsync(ct);
            var kept = await ChunksBeforeAsync(holder, source, relation, walks, start.AddDays(-4), ct);
            Assert.True(kept.Length >= 2, $"the history of {relation} must lie in several chunks");
            await using (var hold = new NpgsqlCommand($"LOCK TABLE {string.Join(", ", kept)} IN ACCESS EXCLUSIVE MODE", holder, transaction))
            {
                await hold.ExecuteNonQueryAsync(ct);
            }

            foreach (var (form, read) in new (string, Func<Task>)[]
            {
                ("one server", () => DataWindowFloor.GetForServerAsync(store, source, OldServer, start, end, 30, ct)),
                ("by name", () => DataWindowFloor.GetAsync(store, [source], [Name(OldServer)], start, end, 30, ct)),
                ("fleet", () => DataWindowFloor.GetAsync(store, [source], null, start, end, 30, ct)),
            })
            {
                try
                {
                    await read();
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
                {
                    planned.Add($"{relation}, {form}");
                }
            }

            await transaction.RollbackAsync(ct);
        }

        Console.WriteLine("KEEP: planned an older chunk: " + (planned.Count == 0 ? "none" : string.Join(" | ", planned)));
        Assert.Empty(planned);
    }

    /// <summary>
    /// The answers are those of the open walk for a server as old as the store, one added late, one whose runs are logged but whose rows
    /// are gone, a window before the history, and sources together.
    /// </summary>
    [Fact]
    public async Task TheAnswers_AreTheOpenWalks()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = LiveClock.AnchoredEnd();
        var sources = Sources().Select(s => new[] { s.Source }).Append(Sources().Select(s => s.Source).ToArray()).ToArray();
        DataWindowFloor.Source.TryForRollup(TimescaleSupport.QueryStatsHourlyView, out var stitched, end.AddDays(-20));

        foreach (var set in sources.Append([stitched]))
        {
            var label = string.Join("+", set.Select(s => s.Relation));
            foreach (var (from, to) in new[] { (end.AddHours(-6), end), (end.AddDays(-90), end), (end.AddDays(-30), end.AddDays(-29)), (end.AddDays(-90), end.AddDays(-80)) })
            {
                foreach (var server in new[] { OldServer, LateServer, QuietServer })
                {
                    Same($"{label} {server} {from:s}", await OpenAsync(store, set, DataWindowFloor.Scope.ServerId, server, from, to, ct),
                        await DataWindowFloor.ReadForServerAsync(store, set, server, from, to, 30, ct));
                }

                Same($"{label} fleet {from:s}", await OpenAsync(store, set, DataWindowFloor.Scope.Fleet, null, from, to, ct),
                    await DataWindowFloor.GetAsync(store, set, null, from, to, 30, ct));
                string[] names = [Name(LateServer), Name(QuietServer)];
                Same($"{label} names {from:s}", await OpenAsync(store, set, DataWindowFloor.Scope.ServerNames, names, from, to, ct),
                    await DataWindowFloor.GetAsync(store, set, names, from, to, 30, ct));

                foreach (var (name, answer) in await DataWindowFloor.GetPerServerAsync(store, set, from, to, 30, ct))
                {
                    Same($"{label} {name} {from:s}", await OpenAsync(store, set, DataWindowFloor.Scope.ServerNames, new[] { name }, from, to, ct), answer);
                }
            }
        }
    }

    /// <summary>A purge cutoff follows the clock each read binds, so two reads of it lie a moment apart.</summary>
    private static void Same(string label, DateTime? expected, DateTime? actual) =>
        Assert.True(
            expected is null ? actual is null : actual is not null && (expected.Value - actual.Value).Duration() < TimeSpan.FromMinutes(1),
            $"{label}: expected {expected:s}, got {actual:s}");

    private static string Name(int serverId) => $"floor-chunks{serverId}";

    private static List<(string Relation, DataWindowFloor.Source Source, bool Walks)> Sources()
    {
        Assert.True(DataWindowFloor.Source.TryForRollup(TimescaleSupport.QueryStatsHourlyView, out var rollup));
        return
        [
            ("waiting_tasks", DataWindowFloor.Source.ForCollectorTable("waiting_tasks"), false),
            ("collection_log", DataWindowFloor.Source.ForCollectorRuns("waiting_tasks"), false),
            ("memory_pressure_events", DataWindowFloor.Source.ForMemoryPressureEvents(), false),
            ("pg_replication_stats", DataWindowFloor.Source.ForCollectorTable("pg_replication_stats"), false),
            ("wait_stats", DataWindowFloor.Source.ForCollectorTable("wait_stats"), false),
            ("file_io_stats", DataWindowFloor.Source.ForCollectorTable("file_io_stats"), true),
            ("query_stats", DataWindowFloor.Source.ForCollectorTable("query_stats"), true),
            (TimescaleSupport.QueryStatsHourlyView, rollup, true),
        ];
    }

    /// <summary>The answer of the one statement whose walk has no upper bound but the window's end.</summary>
    private static async Task<DateTime?> OpenAsync(
        NpgsqlDataSource store, DataWindowFloor.Source[] sources, DataWindowFloor.Scope scope, object? servers, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = store.CreateCommand(DataWindowFloor.FloorSql(sources, scope));
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(end));
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(start));
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(DateTime.UtcNow));
        if (servers is not null)
        {
            command.Parameters.AddWithValue(servers);
        }

        foreach (var bound in sources.Where(s => s.LowerBoundUtc is not null))
        {
            command.Parameters.AddWithValue(DarlingMcpTestData.Naive(bound.LowerBoundUtc!.Value));
        }

        return await command.ExecuteScalarAsync(ct) is DateTime at && at < end ? at : null;
    }

    /// <summary>The chunks before an instant, without the one that holds the oldest row when the source walks to it.</summary>
    private static async Task<string[]> ChunksBeforeAsync(
        NpgsqlConnection connection, DataWindowFloor.Source source, string relation, bool walks, DateTime before, CancellationToken ct)
    {
        var newer = walks ? $", newer_than => (SELECT min({source.TimeColumn}) FROM collect.{relation})" : string.Empty;
        await using var command = new NpgsqlCommand(
            $"SELECT array_agg(c::text) FROM show_chunks('collect.{relation}', older_than => $1::timestamp{newer}) AS c", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = DarlingMcpTestData.Naive(before), NpgsqlDbType = NpgsqlDbType.Timestamp });
        return await command.ExecuteScalarAsync(ct) as string[] ?? [];
    }

    private static async Task<ScratchPostgres> SeedAsync(CancellationToken ct)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live data start chunk tests.");
        var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The data start chunk tests need TimescaleDB.");
            await ScratchPostgres.StopSchedulerAsync(connection, ct);
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

            var end = LiveClock.AnchoredEnd();
            foreach (var (server, addedDaysAgo) in new[] { (OldServer, HistoryDays), (LateServer, 10), (QuietServer, HistoryDays) })
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, server, Name(server), ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1",
                    server, DarlingMcpTestData.Naive(end.AddDays(-addedDaysAgo)));
            }

            /* The quiet server's rows end 60 days back, below the drop, and its runs go on. */
            var days = $"FROM generate_series({HistoryDays}, 0, -1) AS d (day) JOIN collect.servers AS s ON d.day <= extract(day FROM $1::timestamp - s.created_date)";
            var rows = days + $" WHERE (s.server_id <> {QuietServer} OR d.day > 60)";
            const string key = "row_number() OVER (), $1::timestamp - make_interval(days => d.day, mins => 65), s.server_id, s.server_name";
            foreach (var insert in new[]
            {
                $"INSERT INTO collect.waiting_tasks (collection_id, collection_time, server_id, server_name) SELECT {key} {rows}",
                $"INSERT INTO collect.pg_replication_stats (collection_id, collection_time, server_id, server_name) SELECT {key} {rows}",
                $"INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type) SELECT {key}, 'LCK_M_X' {rows}",
                $"INSERT INTO collect.file_io_stats (collection_id, collection_time, server_id, server_name) SELECT {key} {rows}",
                $"INSERT INTO collect.memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time) SELECT {key}, $1::timestamp - make_interval(days => d.day, mins => 66) {rows}",
                $"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds) SELECT {key}, 'FloorDb', 'HASHFLOOR', '0xFLOOR', 1000, 1000, 10, 300 {rows}",
                $"INSERT INTO collect.collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected) SELECT {key}, c.name, 'SUCCESS', 5, CASE WHEN c.name = 'query_stats' THEN 1 ELSE 0 END {days} CROSS JOIN (VALUES ('waiting_tasks'), ('wait_stats'), ('file_io_stats'), ('query_stats'), ('pg_replication_stats'), ('memory_pressure_events')) AS c (name)",
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, insert, DarlingMcpTestData.Naive(end));
            }

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsHourlyView}'::regclass, $1::timestamp, $2::timestamp)",
                DarlingMcpTestData.Naive(end.AddDays(-HistoryDays - 1)), DarlingMcpTestData.Naive(end.Date.AddDays(1)));

            foreach (var relation in Sources().Select(s => s.Relation))
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, $"SELECT drop_chunks('collect.{relation}', older_than => $1::timestamp)",
                    DarlingMcpTestData.Naive(end.AddDays(-HistoryDays + DroppedDays)));
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE");
            return scratch;
        }
        catch
        {
            await scratch.DisposeAsync();
            throw;
        }
    }
}
