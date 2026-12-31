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
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10225: what a service restart does to the Query Store plan map's liveness touch, against a real store. A restart
/// empties everything the process holds in memory (the backfill's slice span and failure ledger, the plan probe
/// cache) and keeps everything the store holds (the stored rows, the backfill's done and hole keys, the stamps).
///
/// <para>Two causes are separated. The backfill never calls the touch: a slice writes its rows and its state and
/// nothing in the plan map, and a restarted backfill resumes at the boundary the store derives (or does nothing at
/// all when the store already holds a done key or history that reaches the horizon). The live path calls the touch
/// with the cycle's referenced plans, and a restart only empties the probe cache in front of it, so the first
/// cycles probe every referenced plan. The touch itself rewrites a row only when its stamp is older than the
/// guard, so the rows a restart can touch are exactly the rows past the guard and no row is touched twice inside
/// one guard window.</para>
///
/// <para>What the empty cache does change is when each row is probed next. An entry counts from the stamp the store
/// holds for the row, so it expires when the guard lets the row be written again and a restart leaves the touches
/// where the stamps put them. Counted from the cycle that confirmed it, every entry the first cycle writes expires in
/// one cycle, and one guard window after a restart the whole referenced set is touched at once and keeps that phase.</para>
///
/// <para><b>#1776 own-store</b>: every test mints its own scratch database. Times are whole seconds, so the store's
/// microsecond timestamps compare equal to the values written.</para>
/// </summary>
public sealed class QueryStorePlanMapRestartLiveTests
{
    private const int Server = -1022501;
    private const string Database = "restart_db";
    private const string PlanHash = "0xAA";
    private static long s_collectionId = 1022500;

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> CreateStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10225 restart tests (each mints its own scratch database).");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        return (scratch, connection);
    }

    private static ServerRuntime RuntimeFor() => new()
    {
        Config = new MonitoredServer { Name = "restart-qs", Host = "restart-qs" },
        ConnectionString = "Server=restart-qs",
        Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
        StorageName = "restart-qs",
        ServerId = Server,
        EngineEdition = 3,
    };

    /// <summary>A process start: a new runner and a new backfill over the same store, so nothing in memory survives.</summary>
    private static (DarlingCollectorRunner Runner, QueryStoreBackfill Backfill, CollectorDeltaCalculator Deltas) StartProcess(NpgsqlDataSource postgres)
    {
        var deltas = new CollectorDeltaCalculator();
        var runner = new DarlingCollectorRunner(postgres, deltas);
        return (runner, new QueryStoreBackfill(postgres, runner, deltas, logger: null, hasContinuousAggregates: () => true), deltas);
    }

    private static DateTime WholeSecondNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }

    private static NpgsqlParameter Bytea(byte[] value) => new() { NpgsqlDbType = NpgsqlDbType.Bytea, Value = value };

    private static async Task<int> ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 300;
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(parameter is NpgsqlParameter typed ? typed : new NpgsqlParameter { Value = parameter });
        }

        return await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(parameter is NpgsqlParameter typed ? typed : new NpgsqlParameter { Value = parameter });
        }

        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>One stored fact row, as the live path or a backfill slice leaves it.</summary>
    private static Task SeedStoredRowAsync(
        NpgsqlConnection connection, DateTime collectionTime, DateTime lastExecution, long planId, CancellationToken ct) => ExecAsync(
        connection,
        @"INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time, last_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, min_duration_us, max_duration_us)
VALUES
    ($1, $2, $3, 'SQL01', $4, 'dbo.GetOrders', '0xABCD', $5, $5, 'Regular', 'Primary',
     $5, $2, $2, $6, 1, 100, 100, 100, 100)",
        ct, Interlocked.Increment(ref s_collectionId), collectionTime, Server, Database, planId, lastExecution);

    private static Task SetStateAsync(NpgsqlConnection connection, string key, string value, CancellationToken ct) => ExecAsync(
        connection,
        "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5)",
        ct, Server, QueryStoreBackfill.StateCollectorName, key, value, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WholeSecondNow() });

    private static async Task<(string? Value, DateTime? UpdatedAt)> StateAsync(NpgsqlConnection connection, string key, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT state_value, updated_at FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3", connection);
        command.Parameters.AddWithValue(Server);
        command.Parameters.AddWithValue(QueryStoreBackfill.StateCollectorName);
        command.Parameters.AddWithValue(key);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? (reader.GetString(0), reader.GetDateTime(1)) : (null, null);
    }

    /// <summary>A plan dimension row, the stamp row its insert trigger writes (at the same stamp) and a plan map row, all at
    /// <paramref name="stamp"/>, as a plan the Query Store collector has fetched. Returns the digest.</summary>
    private static async Task<byte[]> SeedPlanAsync(NpgsqlConnection connection, long planId, DateTime stamp, CancellationToken ct)
    {
        var payload = "plan-" + planId.ToString(CultureInfo.InvariantCulture);
        var digest = PayloadDimensions.Digest(payload);
        await ExecAsync(
            connection,
            $"INSERT INTO collect.{PayloadDimensions.QueryPlanDimTable} (digest, {PayloadDimensions.PayloadColumnOf(PayloadDimensions.QueryPlanDimTable)}, last_seen) VALUES ($1, $2, $3)",
            ct, Bytea(digest), payload, stamp);
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, $2, $3, $4, $5, $6)",
            ct, Server, Database, planId, Bytea(digest), PlanHash, stamp);
        return digest;
    }

    private sealed record RowState(DateTime LastSeen, string Xmin, string Ctid);

    private static async Task<Dictionary<string, RowState>> StatesAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = parameter });
        }

        var states = new Dictionary<string, RowState>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            states[reader.GetString(0)] = new RowState(reader.GetDateTime(1), reader.GetString(2), reader.GetString(3));
        }

        return states;
    }

    private static Task<Dictionary<string, RowState>> MapStatesAsync(NpgsqlConnection connection, CancellationToken ct) => StatesAsync(
        connection,
        "SELECT plan_id::text, last_seen, xmin::text, ctid::text FROM collect.query_store_plan_map WHERE server_id = $1 AND database_name = $2",
        ct, Server, Database);

    private static Task<Dictionary<string, RowState>> SeenStatesAsync(NpgsqlConnection connection, CancellationToken ct) => StatesAsync(
        connection,
        $"SELECT encode(digest, 'hex'), last_seen, xmin::text, ctid::text FROM {PayloadDimensionSeen.TableName(PayloadDimensions.QueryPlanDimTable)}",
        ct);

    private static Task<Dictionary<string, RowState>> DimStatesAsync(NpgsqlConnection connection, CancellationToken ct) => StatesAsync(
        connection,
        $"SELECT encode(digest, 'hex'), last_seen, xmin::text, ctid::text FROM collect.{PayloadDimensions.QueryPlanDimTable}",
        ct);

    private static string Hex(byte[] digest) => Convert.ToHexString(digest).ToLowerInvariant();

    /// <summary>Counts the slices a backfill would run. The slice body is replaced, so no monitored server is read.</summary>
    private sealed class SliceCounter
    {
        public int Slices;

        public Func<string, TimeSpan, Task> Body => (_, _) =>
        {
            Slices++;
            return Task.CompletedTask;
        };
    }

    /// <summary>Plans the store already resolves, with stamps past the guard in all three tables (map, stamp row, wide row), so any
    /// touch that reaches them moves them.</summary>
    private static async Task<(Dictionary<string, RowState> Map, Dictionary<string, RowState> Seen, Dictionary<string, RowState> Dim)> SeedStalePlansAsync(
        NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        var stale = now.AddHours(-(PayloadDimensionSeen.WideRowRefreshHours + QueryStoreLivenessTouchGuard.GuardHours + 4));
        await SeedPlanAsync(connection, 1, stale, ct);
        await SeedPlanAsync(connection, 2, stale, ct);
        await SeedPlanAsync(connection, 3, stale, ct);
        return (await MapStatesAsync(connection, ct), await SeenStatesAsync(connection, ct), await DimStatesAsync(connection, ct));
    }

    private static async Task AssertPlanMapUntouchedAsync(
        NpgsqlConnection connection, (Dictionary<string, RowState> Map, Dictionary<string, RowState> Seen, Dictionary<string, RowState> Dim) before, CancellationToken ct)
    {
        Assert.Equal(3, before.Map.Count);
        Assert.Equal(before.Map, await MapStatesAsync(connection, ct));
        Assert.Equal(before.Seen, await SeenStatesAsync(connection, ct));
        Assert.Equal(before.Dim, await DimStatesAsync(connection, ct));
    }

    /// <summary>A restart over a completed backfill: the store holds the done key and the history that reaches the horizon.
    /// Neither tick of the new process runs a slice or changes the done key, and no plan map, stamp or wide row moves.</summary>
    [Fact]
    public async Task ARestartedBackfill_OverACompletedBackfill_RunsNoSlice_AndChangesNoStateOrStamp()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = WholeSecondNow();
        var floorLimit = now - QueryStoreBackfill.HorizonFor(hasContinuousAggregates: true);
        await SeedStoredRowAsync(connection, now.AddMinutes(-30), now.AddMinutes(-30), 1, ct);
        await SeedStoredRowAsync(connection, floorLimit.AddHours(-1), floorLimit.AddHours(-1), 2, ct);
        var doneKey = QueryStoreBackfillState.DoneKeyPrefix + Database;
        await SetStateAsync(connection, doneKey, now.AddDays(-1).ToString("o", CultureInfo.InvariantCulture), ct);
        var doneBefore = await StateAsync(connection, doneKey, ct);
        var stored = await CountAsync(connection, "SELECT count(*) FROM collect.query_store_stats WHERE server_id = $1", ct, Server);
        var before = await SeedStalePlansAsync(connection, now, ct);

        var process = StartProcess(postgres);
        var counter = new SliceCounter();
        process.Backfill.SliceOverrideForTests = counter.Body;
        Assert.False(await process.Backfill.RunServerSliceAsync(RuntimeFor(), ct), "the first tick after the restart has no slice to run");
        Assert.False(await process.Backfill.RunServerSliceAsync(RuntimeFor(), ct), "the second tick has none either");

        Assert.Equal(0, counter.Slices);
        Assert.Equal(doneBefore, await StateAsync(connection, doneKey, ct));
        Assert.Equal(stored, await CountAsync(connection, "SELECT count(*) FROM collect.query_store_stats WHERE server_id = $1", ct, Server));
        await AssertPlanMapUntouchedAsync(connection, before, ct);
    }

    /// <summary>A restart over a store whose history reaches the horizon but whose done key was never written: the new process
    /// writes the done key without a slice, and the process after that one reads nothing more and writes nothing.</summary>
    [Fact]
    public async Task ARestartedBackfill_OverHistoryThatReachesTheHorizon_MarksDoneOnceWithoutASlice()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = WholeSecondNow();
        var floorLimit = now - QueryStoreBackfill.HorizonFor(hasContinuousAggregates: true);
        await SeedStoredRowAsync(connection, now.AddMinutes(-30), now.AddMinutes(-30), 1, ct);
        await SeedStoredRowAsync(connection, floorLimit.AddHours(-1), floorLimit.AddHours(-1), 2, ct);
        var before = await SeedStalePlansAsync(connection, now, ct);
        var doneKey = QueryStoreBackfillState.DoneKeyPrefix + Database;
        Assert.Null((await StateAsync(connection, doneKey, ct)).Value);

        var first = StartProcess(postgres);
        var firstCounter = new SliceCounter();
        first.Backfill.SliceOverrideForTests = firstCounter.Body;
        Assert.False(await first.Backfill.RunServerSliceAsync(RuntimeFor(), ct));
        var marked = await StateAsync(connection, doneKey, ct);
        Assert.NotNull(marked.Value);

        var second = StartProcess(postgres);
        var secondCounter = new SliceCounter();
        second.Backfill.SliceOverrideForTests = secondCounter.Body;
        Assert.False(await second.Backfill.RunServerSliceAsync(RuntimeFor(), ct));

        Assert.Equal(0, firstCounter.Slices + secondCounter.Slices);
        Assert.Equal(marked, await StateAsync(connection, doneKey, ct));
        await AssertPlanMapUntouchedAsync(connection, before, ct);
    }

    /// <summary>A restart in the middle of a first-contact tail: the store holds the rows the first process shipped, so the
    /// derived ceiling the new process reads is the oldest of them. Its one slice digs below that boundary, so no stored interval
    /// is asked for again, and the plan map is as the first process left it.</summary>
    [Fact]
    public async Task ARestartedBackfill_OverAnUnfinishedTail_ResumesAtTheBoundaryTheStoreHolds()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = WholeSecondNow();
        var floorLimit = now - QueryStoreBackfill.HorizonFor(hasContinuousAggregates: true);
        var newest = now.AddHours(-2);
        await SeedStoredRowAsync(connection, newest, newest, 1, ct);
        var before = await SeedStalePlansAsync(connection, now, ct);

        var first = StartProcess(postgres);
        var shippedTo = newest.AddHours(-3);
        first.Backfill.SliceOverrideForTests = async (database, _) =>
        {
            var rows = new List<QueryStoreCollector.Row> { SliceRow(11, newest.AddHours(-1)), SliceRow(12, shippedTo) };
            var server = RuntimeFor();
            var context = new CollectorContext
            {
                ServerId = Server,
                ServerName = server.StorageName,
                CollectionTime = DateTime.UtcNow,
                Deltas = first.Deltas,
                Target = server.Target,
                PerItemShippedBoundary = shippedTo,
            };
            await first.Backfill.StoreSliceAsync(server, database, floorLimit, newest, shippedTo, isHole: false, rows, context, ct);
        };
        Assert.True(await first.Backfill.RunServerSliceAsync(RuntimeFor(), ct), "the first process runs the tail slice");
        Assert.Null((await StateAsync(connection, QueryStoreBackfillState.DoneKeyPrefix + Database, ct)).Value);

        var second = StartProcess(postgres);
        var counter = new SliceCounter();
        second.Backfill.SliceOverrideForTests = counter.Body;
        Assert.Equal(shippedTo, await second.Backfill.GetStoredFloorAsync(Server, Database, floorLimit, ct));
        Assert.True(await second.Backfill.RunServerSliceAsync(RuntimeFor(), ct), "the new process runs the next slice");

        Assert.Equal(1, counter.Slices);
        Assert.Equal(3, await CountAsync(connection, "SELECT count(DISTINCT plan_id) FROM collect.query_store_stats WHERE server_id = $1", ct, Server));
        Assert.Equal(3, await CountAsync(connection, "SELECT count(*) FROM collect.query_store_stats WHERE server_id = $1", ct, Server));
        await AssertPlanMapUntouchedAsync(connection, before, ct);
    }

    private static QueryStoreCollector.Row SliceRow(long queryId, DateTime when) => new()
    {
        DatabaseName = Database,
        QueryId = queryId,
        PlanId = queryId,
        ExecutionTypeDesc = "Regular",
        FirstExecutionTime = when,
        LastExecutionTime = when,
        QueryHash = "0x0000" + queryId,
        QueryPlanHash = "0x0000" + queryId,
        ExecutionCount = 1,
        AvgCpuTimeUs = 10,
        AvgDurationUs = 20,
        RuntimeStatsIntervalId = queryId,
    };

    /// <summary>A backfill slice that ships rows referencing plans the map holds with stamps past the guard writes the rows and
    /// nothing in the plan map: only the live fetch calls the touch.</summary>
    [Fact]
    public async Task ABackfillSliceWrite_ReferencingStalePlans_RewritesNoPlanMapStampOrDimensionRow()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = WholeSecondNow();
        var floorLimit = now - QueryStoreBackfill.HorizonFor(hasContinuousAggregates: true);
        var before = await SeedStalePlansAsync(connection, now, ct);

        var process = StartProcess(postgres);
        var rows = new List<QueryStoreCollector.Row> { SliceRow(1, floorLimit.AddHours(2)), SliceRow(2, floorLimit.AddHours(3)), SliceRow(3, floorLimit.AddHours(4)) };
        var server = RuntimeFor();
        var context = new CollectorContext
        {
            ServerId = Server,
            ServerName = server.StorageName,
            CollectionTime = DateTime.UtcNow,
            Deltas = process.Deltas,
            Target = server.Target,
            PerItemShippedBoundary = floorLimit.AddHours(2),
        };
        await process.Backfill.StoreSliceAsync(server, Database, floorLimit, floorLimit.AddHours(6), floorLimit, isHole: false, rows, context, ct);

        Assert.Equal(3, await CountAsync(connection, "SELECT count(*) FROM collect.query_store_stats WHERE server_id = $1", ct, Server));
        await AssertPlanMapUntouchedAsync(connection, before, ct);
    }

    /// <summary>The live touch (the statement a cycle's batch runs). A plan inside the guard keeps all three rows as they were (same
    /// stamp, same row version). A plan past the guard moves its map row and its stamp row, and never its legacy row, however
    /// old that row is: liveness lives on the stamp. A digest referenced only by a genuinely new interval, with every stamp past
    /// its guard, moves its map row and its stamp, so it stays out of the dimension GC's reach.</summary>
    [Fact]
    public async Task TheLiveTouch_RewritesOnlyRowsPastTheirGuard_AndStampsADigestReferencedOnlyByANewInterval()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;

        var now = WholeSecondNow();
        var guard = QueryStoreLivenessTouchGuard.GuardHours;
        Assert.True(guard + 1 < PayloadDimensionSeen.WideRowRefreshHours, "a stamp one hour past the guard is still inside the wide row's interval");
        var inside = await SeedPlanAsync(connection, 1, now.AddHours(-(guard - 1)), ct);
        var pastGuard = await SeedPlanAsync(connection, 2, now.AddHours(-(guard + 1)), ct);
        var pastEverything = await SeedPlanAsync(connection, 3, now.AddHours(-(PayloadDimensionSeen.WideRowRefreshHours + 1)), ct);
        var mapBefore = await MapStatesAsync(connection, ct);
        var seenBefore = await SeenStatesAsync(connection, ct);
        var dimBefore = await DimStatesAsync(connection, ct);

        var verdicts = await QueryStoreFetchProbe.TouchAndProbePlansAsync(
            connection, Server, Database, new (long, string?)[] { (1L, PlanHash), (2L, PlanHash), (3L, PlanHash) }, now, 60, ct);
        Assert.All(verdicts, verdict => Assert.True(verdict.Resolved && !verdict.HashStale));

        var mapAfter = await MapStatesAsync(connection, ct);
        var seenAfter = await SeenStatesAsync(connection, ct);
        var dimAfter = await DimStatesAsync(connection, ct);

        Assert.Equal(mapBefore["1"], mapAfter["1"]);
        Assert.Equal(seenBefore[Hex(inside)], seenAfter[Hex(inside)]);
        Assert.Equal(dimBefore[Hex(inside)], dimAfter[Hex(inside)]);

        Assert.Equal(now, mapAfter["2"].LastSeen);
        Assert.Equal(now, seenAfter[Hex(pastGuard)].LastSeen);
        Assert.Equal(dimBefore[Hex(pastGuard)], dimAfter[Hex(pastGuard)]);

        Assert.Equal(now, mapAfter["3"].LastSeen);
        Assert.Equal(now, seenAfter[Hex(pastEverything)].LastSeen);
        Assert.Equal(dimBefore[Hex(pastEverything)], dimAfter[Hex(pastEverything)]);
    }

    /// <summary>One simulated cycle of the live path.</summary>
    private sealed record Cycle(int Index, DateTime Now, int Referenced, int Probed, int Touched, long WalBytes, long Fpi);

    private static readonly TimeSpan CycleSpan = TimeSpan.FromMinutes(15);
    private static readonly DateTime SimStart = new(2026, 6, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A cycle's batch time: the cadence plus a few seconds that differ from cycle to cycle, as a service's cycles do, so no
    /// cycle lands exactly one guard window after another. Whole seconds, so the store's timestamps compare equal.</summary>
    private static DateTime CycleTime(int cycle) => SimStart + (CycleSpan * cycle) + TimeSpan.FromSeconds((cycle * 37L) % 45);

    /// <summary>Which plans a cycle's batch references: six in ten every cycle, three in ten about every eighth, one in ten about
    /// every sixty-fourth. A fixed function of the plan and the cycle, so a run repeats exactly.</summary>
    private static bool IsReferenced(long planId, int cycle)
    {
        var shape = planId % 10;
        if (shape < 6)
        {
            return true;
        }

        return (planId * 31 + (long)cycle * 17) % (shape < 9 ? 8 : 64) == 0;
    }

    /// <summary>What a probe cache entry counts from. <c>FromTheRowStamp</c> is the live path. <c>FromTheBatchTime</c> counts every
    /// confirmation from the cycle that made it, so it is the control: it shows that the harness sees the wave that counting
    /// produces, which is what makes a pass of the live path mean something.</summary>
    private enum Confirmation
    {
        FromTheRowStamp,
        FromTheBatchTime,
    }

    private static bool WalLab => Environment.GetEnvironmentVariable("DARLING_LAB_WAL") == "1";

    private static async Task<(long WalBytes, long Fpi)> WalAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        var bytes = await CountAsync(connection, "SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint", ct);
        var fpi = await CountAsync(connection, "SELECT wal_fpi FROM pg_stat_wal", ct);
        return (bytes, fpi);
    }

    /// <summary>Runs the live path's probe over simulated 15 minute cycles against the real statement and the real probe cache, from
    /// a store that has been running: every stamp inside its guard window and a cache entry at each stamp. A restart cycle replaces
    /// the cache with an empty one and changes nothing in the store. Every cycle checks the store against a model of the guard: the
    /// rows the statement touched are exactly the probed rows whose stamp was older than the guard, no other row moved, and the
    /// stamp each verdict reports is the one its row holds afterwards.</summary>
    private static async Task<List<Cycle>> SimulateAsync(
        int plans, int cycles, IReadOnlySet<int> restartCycles, Confirmation confirmation, CancellationToken ct)
    {
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;

        var guard = TimeSpan.FromHours(QueryStoreLivenessTouchGuard.GuardHours);
        var column = PayloadDimensions.PayloadColumnOf(PayloadDimensions.QueryPlanDimTable);
        var digest = "decode(md5('d' || plan_id::text) || md5('e' || plan_id::text), 'hex')";
        var stamp = "$1::timestamp - interval '1 minute' - ((plan_id * 7919) % ($2 * 60 + 1)) * interval '1 minute'";
        await ExecAsync(
            connection,
            $"INSERT INTO collect.{PayloadDimensions.QueryPlanDimTable} (digest, {column}, last_seen) SELECT {digest}, 'plan-' || plan_id::text, {stamp} FROM generate_series(1, $3::bigint) AS plan_id",
            ct, SimStart, QueryStoreLivenessTouchGuard.GuardHours, plans);
        await ExecAsync(
            connection,
            $"INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) SELECT $4, $5, plan_id, {digest}, '{PlanHash}', {stamp} FROM generate_series(1, $3::bigint) AS plan_id",
            ct, SimStart, QueryStoreLivenessTouchGuard.GuardHours, plans, Server, Database);

        var stamps = (await MapStatesAsync(connection, ct)).ToDictionary(pair => long.Parse(pair.Key, CultureInfo.InvariantCulture), pair => pair.Value.LastSeen);
        var cache = new QueryStoreProbeCache();
        foreach (var (id, seeded) in stamps)
        {
            cache.Confirm(Server, Database, id, PlanHash, seeded);
        }

        var records = new List<Cycle>(cycles);
        for (var cycle = 0; cycle < cycles; cycle++)
        {
            var now = CycleTime(cycle);
            if (restartCycles.Contains(cycle))
            {
                cache = new QueryStoreProbeCache();
            }

            if (WalLab && cycle % 2 == 0)
            {
                await ExecAsync(connection, "CHECKPOINT", ct);
            }

            var references = new List<(long Id, string? Hash)>();
            for (long id = 1; id <= plans; id++)
            {
                if (IsReferenced(id, cycle))
                {
                    references.Add((id, PlanHash));
                }
            }

            var toProbe = cache.SelectNeedingProbe(Server, Database, references, now, guard);
            var walBefore = WalLab ? await WalAsync(connection, ct) : default;
            var touchedIds = new HashSet<long>();
            var reportedStamps = new Dictionary<long, DateTime?>();
            if (toProbe.Count > 0)
            {
                var verdicts = await QueryStoreFetchProbe.TouchAndProbePlansAsync(connection, Server, Database, toProbe, now, 300, ct);
                foreach (var verdict in verdicts.Where(v => v.Resolved && !v.HashStale))
                {
                    cache.Confirm(Server, Database, verdict.Id, PlanHash, confirmation == Confirmation.FromTheRowStamp ? verdict.ConfirmedAtUtc(now) : now);
                    reportedStamps[verdict.Id] = verdict.StampedAtUtc;
                }

                await using var touched = new NpgsqlCommand(
                    "SELECT plan_id FROM collect.query_store_plan_map WHERE server_id = $1 AND database_name = $2 AND last_seen = $3", connection);
                touched.Parameters.Add(new NpgsqlParameter { Value = Server });
                touched.Parameters.Add(new NpgsqlParameter { Value = Database });
                touched.Parameters.Add(new NpgsqlParameter { Value = now });
                await using var reader = await touched.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    touchedIds.Add(reader.GetInt64(0));
                }
            }

            var walAfter = WalLab ? await WalAsync(connection, ct) : default;
            var due = toProbe.Where(probe => stamps[probe.Id] < now - guard).Select(probe => probe.Id).ToHashSet();
            Assert.True(
                due.SetEquals(touchedIds),
                $"cycle {cycle}: the statement touched {touchedIds.Count} rows and the guard makes {due.Count} of the {toProbe.Count} probed rows due");
            foreach (var (id, reported) in reportedStamps)
            {
                Assert.Equal((DateTime?)(touchedIds.Contains(id) ? now : stamps[id]), reported);
            }

            foreach (var id in touchedIds)
            {
                stamps[id] = now;
            }

            records.Add(new Cycle(cycle, now, references.Count, toProbe.Count, touchedIds.Count, walAfter.WalBytes - walBefore.WalBytes, walAfter.Fpi - walBefore.Fpi));
        }

        return records;
    }

    private static void WriteLab(string title, IReadOnlyList<Cycle> records, IReadOnlySet<int> restartCycles)
    {
        var path = Environment.GetEnvironmentVariable("DARLING_LAB_OUT");
        if (string.IsNullOrEmpty(path))
        {
            return;
        }

        var lines = new List<string> { title, "hour_from_start,restart,referenced,probed,touched,wal_bytes,wal_fpi" };
        foreach (var hour in records.GroupBy(record => record.Index / 4).OrderBy(group => group.Key))
        {
            var restart = hour.Any(record => restartCycles.Contains(record.Index)) ? "restart" : string.Empty;
            lines.Add(string.Join(
                ',',
                hour.Key.ToString(CultureInfo.InvariantCulture),
                restart,
                hour.Sum(record => (long)record.Referenced).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => (long)record.Probed).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => (long)record.Touched).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => record.WalBytes).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => record.Fpi).ToString(CultureInfo.InvariantCulture)));
        }

        File.AppendAllLines(path, lines);
    }

    /// <summary>The probe reports the stamp each row holds once the statement has run: the batch time for a row the touch wrote and
    /// the stored stamp for a row inside the guard, which the statement does not write. An id the store does not hold reports none.
    /// A reference named twice reports the same stamp twice and adds no row to the answer.</summary>
    [Fact]
    public async Task TheProbe_ReportsTheStampEachRowHoldsAfterTheTouch_AndNothingForAnId_TheStoreDoesNotHold()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;

        var now = WholeSecondNow();
        var guard = QueryStoreLivenessTouchGuard.GuardHours;
        var insideStamp = now.AddHours(-(guard - 1));
        await SeedPlanAsync(connection, 1, insideStamp, ct);
        await SeedPlanAsync(connection, 2, now.AddHours(-(guard + 1)), ct);
        var before = await MapStatesAsync(connection, ct);

        var verdicts = await QueryStoreFetchProbe.TouchAndProbePlansAsync(
            connection, Server, Database, new (long, string?)[] { (1L, PlanHash), (2L, PlanHash), (3L, PlanHash), (2L, PlanHash) }, now, 60, ct);

        Assert.Equal(new long[] { 1, 2, 2, 3 }, verdicts.Select(verdict => verdict.Id).ToArray());
        var after = await MapStatesAsync(connection, ct);
        Assert.Equal(before["1"], after["1"]);
        Assert.Equal(now, after["2"].LastSeen);
        Assert.Equal(
            new DateTime?[] { insideStamp, now, now, null },
            verdicts.Select(verdict => verdict.StampedAtUtc).ToArray());
        Assert.Equal(new[] { true, true, true, false }, verdicts.Select(verdict => verdict.Resolved).ToArray());
    }

    /// <summary>#14311: a fetch without XML keeps the stored digest while the hash is the same or unknown. When the hash changed, that
    /// digest is another plan's, so the row holds none, and it still counts as looked up.</summary>
    [Theory]
    [InlineData("0xAAAA", "0xBBBB", false)]
    [InlineData("0xAAAA", "0xAAAA", true)]
    [InlineData("0xAAAA", null, true)]
    [InlineData(null, "0xBBBB", true)]
    public async Task AFetchWithoutXml_KeepsTheDigest_UnlessTheHashChanged(string? storedHash, string? fetchedHash, bool keeps)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;

        var now = WholeSecondNow();
        async Task FetchAsync(byte[]? digest, string? hash, DateTime stamp)
        {
            await using var upsert = new NpgsqlCommand(QueryStorePlanMap.UpsertSql, connection);
            upsert.Parameters.Add(new NpgsqlParameter { Value = new[] { Server } });
            upsert.Parameters.Add(new NpgsqlParameter { Value = new[] { Database } });
            upsert.Parameters.Add(new NpgsqlParameter { Value = new[] { 77L } });
            upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bytea, Value = new byte[]?[] { digest } });
            upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = new string?[] { hash } });
            upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp, Value = new[] { DateTime.SpecifyKind(stamp, DateTimeKind.Unspecified) } });
            await upsert.ExecuteNonQueryAsync(ct);
        }

        await FetchAsync(new byte[32], storedHash, now.AddMinutes(-10));
        await FetchAsync(null, fetchedHash, now);

        Assert.Equal(keeps ? 1L : 0L, await CountAsync(
            connection, "SELECT COUNT(*) FROM collect.query_store_plan_map WHERE plan_id = 77 AND digest IS NOT NULL", ct));
        var verdict = Assert.Single(await QueryStoreFetchProbe.TouchAndProbePlansAsync(
            connection, Server, Database, new (long, string?)[] { (77L, fetchedHash ?? storedHash) }, now, 60, ct));
        Assert.True(verdict.Resolved);
        Assert.False(verdict.HashStale);
    }

    /// <summary>A cache entry counts from the stamp the store holds for the row, so it expires when the guard lets the row be written
    /// again. A stamp in the future (a skewed clock) and no stamp at all count from the batch time, so an entry never outlives
    /// the batch time's window.</summary>
    [Fact]
    public void TheConfirmation_CountsFromTheRowStamp_NeverFromTheFuture_AndFromTheBatchTimeWithoutOne()
    {
        var now = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc);
        var ttl = TimeSpan.FromHours(QueryStoreLivenessTouchGuard.GuardHours);

        Assert.Equal(now, new FetchProbeVerdict(1, true, false).ConfirmedAtUtc(now));
        Assert.Equal(now, new FetchProbeVerdict(1, true, false, now).ConfirmedAtUtc(now));
        Assert.Equal(now, new FetchProbeVerdict(1, true, false, now.AddMinutes(5)).ConfirmedAtUtc(now));
        var stamp = now.AddHours(-5);
        Assert.Equal(stamp, new FetchProbeVerdict(1, true, false, stamp).ConfirmedAtUtc(now));

        var cache = new QueryStoreProbeCache();
        cache.Confirm(1, "db", 7, "h", new FetchProbeVerdict(7, true, false, stamp).ConfirmedAtUtc(now));
        Assert.True(cache.IsFresh(1, "db", 7, "h", stamp + ttl - TimeSpan.FromSeconds(1), ttl));
        Assert.False(cache.IsFresh(1, "db", 7, "h", stamp + ttl, ttl));
    }

    /// <summary>Five simulated days of cycles three times over the same seed: with no restart, with two restarts (the second at 05:30
    /// of day four, the first twelve and three quarter hours before it), and with two restarts under a cache that counts every
    /// confirmation from the cycle that made it. The model check in every cycle holds in all three runs. A restart changes only the
    /// probe: its cold cycle probes every referenced plan, and the rows it touches in every cycle are exactly the rows the run
    /// without a restart touches. Counted from the batch time, a restart puts every continuously referenced row in one guard window
    /// of its own, and one guard window later the whole set is touched in a single cycle.</summary>
    [Fact]
    public async Task AfterARestart_TheTouchesAreTheSteadyStateOnes_AndTheControlShowsTheWaveACachedBatchTimeMakes()
    {
        var ct = TestContext.Current.CancellationToken;
        var plans = int.TryParse(Environment.GetEnvironmentVariable("DARLING_LAB_PLANMAP_ROWS"), NumberStyles.None, CultureInfo.InvariantCulture, out var rows) ? rows : 1000;
        const int days = 5;
        const int cyclesPerDay = 96;
        var firstRestart = (3 * cyclesPerDay) + (16 * 4) + 3;
        var secondRestart = (4 * cyclesPerDay) + (5 * 4) + 2;
        var restarts = new HashSet<int> { firstRestart, secondRestart };
        var none = new HashSet<int>();

        var steady = await SimulateAsync(plans, days * cyclesPerDay, none, Confirmation.FromTheRowStamp, ct);
        var restarted = await SimulateAsync(plans, days * cyclesPerDay, restarts, Confirmation.FromTheRowStamp, ct);
        var control = await SimulateAsync(plans, days * cyclesPerDay, restarts, Confirmation.FromTheBatchTime, ct);
        WriteLab($"no restart, {plans} plans", steady, none);
        WriteLab($"restarts at cycles {firstRestart} and {secondRestart}, {plans} plans, counting from the row stamp", restarted, restarts);
        WriteLab($"restarts at cycles {firstRestart} and {secondRestart}, {plans} plans, counting from the batch time", control, restarts);

        Assert.Equal(steady.Select(record => record.Touched), restarted.Select(record => record.Touched));
        foreach (var restart in restarts)
        {
            Assert.Equal(restarted[restart].Referenced, restarted[restart].Probed);
            Assert.True(steady[restart].Probed < steady[restart].Referenced, "without a restart the warm cache answers for the plans it confirmed inside the guard");
        }

        const int window = 60;
        var steadyPeak = steady.Skip(firstRestart).Take(window).Max(record => record.Touched);
        var restartedPeak = restarted.Skip(firstRestart).Take(window).Max(record => record.Touched);
        var controlPeak = control.Skip(firstRestart).Take(window).Max(record => record.Touched);
        Assert.Equal(steadyPeak, restartedPeak);
        Assert.True(controlPeak >= plans / 4, $"counted from the batch time, the busiest cycle after the restart touches {controlPeak} of {plans} plans");
        Assert.True(controlPeak > 2 * steadyPeak, $"counted from the batch time, the busiest cycle after the restart touches {controlPeak} rows against {steadyPeak} in the run without a restart");
    }
}
