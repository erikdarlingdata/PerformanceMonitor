/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Darling.Tests;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch database, because it materializes continuous aggregates and compresses their chunks, which no other class sharing the store may see. */
/// <summary>
/// #11356, live: the procedure_stats count guard takes the child's mark and the pending hours as parameters
/// (<see cref="IntervalRollupCountGuard.SqlForBound"/>) so TimescaleDB drops every chunk outside the window at plan time. The bound text answers what the
/// unbound text (<see cref="IntervalRollupCountGuard.SqlFor(string, bool, bool, string, bool)"/>) answers, for every shape of store the guard meets, and its plan
/// names no chunk of a compressed rollup that lies outside the window.
/// </summary>
public sealed class ProcedureStatsGuardBoundLiveTests
{
    private const int ServerId = -1135602;
    private const string ServerName = "a11356-guard-bound";
    private const string Source = "procedure_stats";
    private static readonly string View = TimescaleSupport.ProcedureStatsIoHourlyView;
    private static readonly string ChildView = IoHourlySampleCounts.ChildOf(TimescaleSupport.ProcedureStatsIoHourlyView)!;

    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private readonly record struct Verdict(long Unbound, long Bound, DateTime Mark, DateTime[] Pending);

    /// <summary>
    /// The bound text and the unbound text answer the same count for each shape: every hour counted and matching, no pending hours, a pending hour inside the
    /// window, one hour whose ledger count differs, and the child's mark after, inside and before the window. The shapes build on one store, each kept for the next.
    /// </summary>
    [Fact]
    public Task TheBoundText_AnswersWhatTheUnboundTextAnswers_ForEveryShapeOfStore() =>
        WithStoreAsync(async (c, ct) =>
        {
            await SeedHoursAsync(c, ct);
            var h = WindowStart;

            /* All hours counted and matching, no pending hours: the mark (the refresh's end, five hours in) is after a window that ends at hour 3. */
            var after = await AskAsync(c, h.AddHours(1), h.AddHours(3), ct);
            Assert.Equal(0, after.Unbound);
            Assert.Empty(after.Pending);
            Assert.Equal(h.AddHours(3), after.Mark);

            /* The mark inside the window, with nothing built or counted past it. */
            var inside = await AskAsync(c, h.AddHours(2), h.AddHours(8), ct);
            Assert.Equal(0, inside.Unbound);
            Assert.True(inside.Mark > h.AddHours(2) && inside.Mark < h.AddHours(8), $"the mark {inside.Mark:O} falls inside the window");

            /* The mark before the window clamps to the window's start. */
            var before = await AskAsync(c, h.AddHours(6), h.AddHours(9), ct);
            Assert.Equal(0, before.Unbound);
            Assert.Equal(h.AddHours(6), before.Mark);

            /* A pending hour inside the window: a raw row the rollup refreshed over and its child did not, counted in the ledger. */
            await InsertAsync(c, "usp_Pending", h.AddHours(2).AddMinutes(30), ct);
            await RecountAsync(c, ct);
            await RefreshAsync(c, View, h, h.AddHours(5), ct);
            var pending = await AskAsync(c, h.AddHours(1), h.AddHours(3), ct);
            Assert.Equal(0, pending.Unbound);
            Assert.Contains(h.AddHours(2), pending.Pending);

            /* One mismatching hour: a counted raw row that no rollup refreshed over. The window with the pending hour still agrees with its own answer. */
            await InsertAsync(c, "usp_Late", h.AddHours(1).AddMinutes(40), ct);
            await RecountAsync(c, ct);
            var mismatch = await AskAsync(c, h.AddHours(1), h.AddHours(3), ct);
            Assert.Equal(1, mismatch.Unbound);
            Assert.Contains(h.AddHours(2), mismatch.Pending);

            /* An hour past the mark that only raw has, in a window that holds the mark, and in one that starts after it. */
            await InsertAsync(c, "usp_Unbuilt", h.AddHours(6).AddMinutes(10), ct);
            await RecountAsync(c, ct);
            Assert.Equal(1, (await AskAsync(c, h.AddHours(2), h.AddHours(8), ct)).Unbound);
            Assert.Equal(1, (await AskAsync(c, h.AddHours(6), h.AddHours(9), ct)).Unbound);

            /* A ledger that does not cover the window start answers the uncovered result under both texts. */
            await using (var since = new NpgsqlCommand($"UPDATE {ProcedureStatsHourLedger.StateTable} SET counted_since = $1", c))
            {
                since.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = h.AddHours(2) });
                Assert.Equal(1, await since.ExecuteNonQueryAsync(ct));
            }

            Assert.Equal(IntervalRollupCountGuard.UncoveredResult, (await AskAsync(c, h.AddHours(1), h.AddHours(3), ct)).Unbound);
        });

    /// <summary>
    /// The plan of the bound guard, as the collector runs it, reaches no chunk of the rollup or its child outside the window, though both hold many chunks
    /// there and the rollup's are compressed. The unbound text cannot say the same, because its mark and its pending hours are subqueries the planner cannot read.
    /// </summary>
    [Fact]
    public Task TheBoundGuard_PlansNoChunkOutsideTheWindow() =>
        WithStoreAsync(async (c, ct) =>
        {
            await SeedCompressedHistoryAsync(c, ct);
            /* The refresh's end (the mark) falls inside the window, so the guard reads the child below it and the rollup above it. */
            var from = WindowStart.AddHours(1);
            var to = WindowStart.AddHours(8);

            var (mark, pendingHours) = await ReadGateAsync(c, from, to, ct);
            Assert.True(mark > from && mark < to);
            var plan = await ExplainAsync(c, IntervalRollupCountGuard.SqlForBound(Source, false, View, byResolvedIds: true), from, to, mark, pendingHours, ct);
            var reached = PlanRelations(plan);

            /* An unexpanded hypertable in the plan means the planner could not narrow the relation to chunks. The unbound text plans that way. */
            Assert.DoesNotContain(reached, name => name.StartsWith("_materialized_hypertable_", StringComparison.Ordinal));

            /* A compressed chunk is scanned through its twin, named for the chunk it holds. */
            var reachedChunks = reached.Where(name => name.StartsWith("_hyper_", StringComparison.Ordinal))
                .Select(name => name.EndsWith("_compressed", StringComparison.Ordinal) ? name[..^"_compressed".Length] : name).ToHashSet(StringComparer.Ordinal);
            Assert.NotEmpty(reachedChunks);
            foreach (var relation in new[] { View, ChildView })
            {
                var outside = await ChunksOutsideAsync(c, relation, from, to, ct);
                Assert.True(outside.Count >= 3, $"{relation} holds chunks outside the window, so a plan that reaches none of them proves the exclusion");
                Assert.Empty(reachedChunks.Intersect(outside));
            }

            Assert.Contains(reached, name => name.StartsWith("_hyper_", StringComparison.Ordinal) && name.EndsWith("_compressed", StringComparison.Ordinal));
        });

    /// <summary>
    /// The bound text has no place for the unregistered-name arm (it needs <c>$4</c> for the mark), and, like the unbound text, serves only the source's own
    /// rollups, so a call that asks for either fails loudly instead of building a statement with a wrong parameter.
    /// </summary>
    [Fact]
    public void TheBoundText_RefusesTheUnregisteredNameArm()
    {
        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SqlForBound(Source, withUnregisteredServers: true, View, byResolvedIds: true));
        Assert.Throws<ArgumentException>(() => IntervalRollupCountGuard.SqlForBound(Source, false, TimescaleSupport.QueryStatsIoHourlyView, byResolvedIds: true));
    }

    private static async Task<Verdict> AskAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var begin = new NpgsqlCommand("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", c);
        await begin.ExecuteNonQueryAsync(ct);
        try
        {
            var (mark, pending) = await ReadGateAsync(c, from, to, ct);
            var unbound = await ScalarAsync(c, IntervalRollupCountGuard.SqlFor(Source, false, true, View, byResolvedIds: true), from, to, null, null, ct);
            var bound = await ScalarAsync(c, IntervalRollupCountGuard.SqlForBound(Source, false, View, byResolvedIds: true), from, to, mark, pending, ct);
            Assert.Equal(unbound, bound);
            return new Verdict(unbound, bound, mark, pending);
        }
        finally
        {
            await using var end = new NpgsqlCommand("ROLLBACK", c);
            await end.ExecuteNonQueryAsync(ct);
        }
    }

    internal static async Task<(DateTime Mark, DateTime[] Pending)> ReadGateAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var gate = new NpgsqlCommand(IntervalRollupCountGuard.BoundGateSql(Source, View), c);
        gate.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
        gate.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
        await using var reader = await gate.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetFieldValue<DateTime>(0), reader.GetFieldValue<DateTime[]>(1));
    }

    private static NpgsqlCommand GuardCommand(NpgsqlConnection c, string sql, DateTime from, DateTime to, DateTime? mark, DateTime[]? pending)
    {
        var command = new NpgsqlCommand(sql, c);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = new[] { ServerId } });
        if (mark is not null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = mark.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = pending! });
        }

        return command;
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection c, string sql, DateTime from, DateTime to, DateTime? mark, DateTime[]? pending, CancellationToken ct)
    {
        await using var command = GuardCommand(c, sql, from, to, mark, pending);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>EXPLAIN of the guard's statement with its parameters bound, as the collector sends it (a custom plan over the bound values).</summary>
    internal static async Task<string> ExplainAsync(
        NpgsqlConnection c, string guardSql, DateTime from, DateTime to, DateTime? mark, DateTime[]? pending, CancellationToken ct)
    {
        await using (var set = new NpgsqlCommand("SET plan_cache_mode = force_custom_plan", c))
        {
            await set.ExecuteNonQueryAsync(ct);
        }

        await using var command = GuardCommand(c, "EXPLAIN (FORMAT JSON, SUMMARY ON)\n" + guardSql, from, to, mark, pending);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
    }

    internal static double PlanningMs(string planJson) =>
        JsonDocument.Parse(planJson).RootElement[0].GetProperty("Planning Time").GetDouble();

    private static HashSet<string> PlanRelations(string planJson)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        Walk(JsonDocument.Parse(planJson).RootElement, names);
        return names;

        static void Walk(JsonElement element, HashSet<string> into)
        {
            switch (element.ValueKind)
            {
                case JsonValueKind.Object:
                    foreach (var property in element.EnumerateObject())
                    {
                        if (property.Name == "Relation Name" && property.Value.ValueKind == JsonValueKind.String)
                        {
                            into.Add(property.Value.GetString()!);
                        }

                        Walk(property.Value, into);
                    }

                    break;
                case JsonValueKind.Array:
                    foreach (var item in element.EnumerateArray())
                    {
                        Walk(item, into);
                    }

                    break;
            }
        }
    }

    /// <summary>The names of the relation's chunks that lie wholly before the window or at and after its end.</summary>
    private static async Task<HashSet<string>> ChunksOutsideAsync(NpgsqlConnection c, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(c, view, ct);
        Assert.NotNull(materialization);
        var relation = $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
        var names = new HashSet<string>(StringComparer.Ordinal);
        await using var command = new NpgsqlCommand($@"
SELECT split_part(ch::text, '.', 2) FROM show_chunks('{relation}'::regclass, older_than => $1::timestamp) AS ch
UNION
SELECT split_part(ch::text, '.', 2) FROM show_chunks('{relation}'::regclass, newer_than => $2::timestamp) AS ch", c);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0).Trim('"'));
        }

        return names;
    }

    /// <summary>Four hours of seed rows from the window start, the rollup and its child refreshed over them, the ledger counted from the year 2000.</summary>
    private static async Task SeedHoursAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await IoRollupOracleSeed.PlantAsync(c, ct, ServerId, ServerName, WindowStart);
        await RefreshAsync(c, View, WindowStart, WindowStart.AddHours(5), ct);
        await RefreshAsync(c, ChildView, WindowStart, WindowStart.AddHours(5), ct);
        await RecountAsync(c, ct);
        await using var since = new NpgsqlCommand($"UPDATE {ProcedureStatsHourLedger.StateTable} SET counted_since = $1", c);
        since.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Unspecified) });
        Assert.Equal(1, await since.ExecuteNonQueryAsync(ct));
    }

    /// <summary>
    /// Raw rows every four hours for <paramref name="days"/> days before the window plus the seed hours, both rollups refreshed over all of it and the rollup's chunks compressed, so
    /// each holds many chunks that lie outside a two-hour window, the rollup's compressed.
    /// </summary>
    internal static async Task SeedCompressedHistoryAsync(NpgsqlConnection c, CancellationToken ct, int days = 130)
    {
        await using (var history = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, delta_logical_writes, sample_interval_seconds)
SELECT 9000000000 + g, $1::timestamp - make_interval(hours => g * 4), {ServerId}, '{ServerName}', 'SeedDb1', 'dbo', 'usp_History' || (g % 5), 'h1', 1, 100, 200, 10, 1, 1, 3600
FROM generate_series(1, {days * 6}) AS g", c))
        {
            history.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart });
            await history.ExecuteNonQueryAsync(ct);
        }

        await SeedHoursAsync(c, ct);
        var from = WindowStart.AddDays(-days - 10);
        await RefreshAsync(c, View, from, WindowStart.AddHours(5), ct);
        await RefreshAsync(c, ChildView, from, WindowStart.AddHours(5), ct);
        await RecountAsync(c, ct);
        Assert.True(await TimescaleSupport.EnsureAggregateCompressionAsync(c, null, ct) >= 0);
        /* The rollup compresses, as a store's does. Its sample-count child is a small per-hour view that has no compression policy, so its chunks stay plain. */
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(c, View, ct);
        Assert.NotNull(materialization);
        await using var compress = new NpgsqlCommand(
            $"SELECT count(compress_chunk(ch, if_not_compressed => true)) FROM show_chunks('\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"'::regclass) AS ch", c);
        Assert.True(Convert.ToInt64(await compress.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) >= 4, $"{View} holds several compressed chunks");
    }

    private static async Task InsertAsync(NpgsqlConnection c, string name, DateTime at, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            @"INSERT INTO collect.procedure_stats
                  (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                   delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, delta_logical_writes, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, 'SeedDb1', 'dbo', $5, 'h1', 1, 4000, 8000, 100, 1, 1, 3600)", c);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        cmd.Parameters.AddWithValue(ServerId);
        cmd.Parameters.AddWithValue(ServerName);
        cmd.Parameters.AddWithValue(name);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection c, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", c) { CommandTimeout = 300 };
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task RecountAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ProcedureStatsHourLedger.RecountSql, c) { CommandTimeout = 300 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart.AddDays(-800) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart.AddHours(10) });
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
    }

    internal static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11356 bound guard tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11356 bound guard tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
