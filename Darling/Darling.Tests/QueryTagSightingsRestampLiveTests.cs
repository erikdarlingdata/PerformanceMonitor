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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #10099: the purge's handling of a sighting whose last plain re-sighting is in the stamp table
/// (<c>collect.query_tag_sighting_stamps</c>). A live key's row is restamped out of the expired slice, a key that went cold after its
/// stamp moves with the stamp's time on its slim row and its sighting row is not rewritten, the rest of the slice moves as it did,
/// the restamp runs a chunk at a time with each chunk committed, and the joins plan as one hash join with one scan of the stamps
/// over a bitmap scan of the slice. The pairs class (<see cref="QueryTagSightingsMovePairsLiveTests"/>) covers the settings that combine.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class QueryTagSightingsRestampLiveTests
{
    private const string Wide = "collect.query_tag_sightings";
    private const string Stamps = "collect.query_tag_sighting_stamps";
    private const string Slim = "collect.query_tag_sightings_slim";
    private const int CutoffDaysBack = 5;
    private const int BarrierSeconds = 30;

    private static DateTime Cutoff => DateTime.UtcNow.AddDays(-CutoffDaysBack);

    /* The slice the probe would find: the day that starts 8 days back, which is wholly under the cutoff 5 days back. */
    private static (DateTime Start, DateTime End) Slice(DateTime now) => (now.AddDays(-8), now.AddDays(-7));

    private static async Task SeedAsync(NpgsqlConnection store, string wideRows, string stampRows, CancellationToken ct)
    {
        if (wideRows.Length > 0)
        {
            await ExecAsync(store, "INSERT INTO " + Wide + " (server_id, key_kind, key, first_seen, last_seen) " + wideRows, ct);
        }

        if (stampRows.Length > 0)
        {
            await ExecAsync(store, "INSERT INTO " + Stamps + " (server_id, key_kind, key, last_seen) " + stampRows, ct);
        }
    }

    private static async Task<List<(string Key, DateTimeOffset LastSeen)>> ReadAsync(NpgsqlConnection store, string table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT key, last_seen FROM {table} ORDER BY key", store);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<(string, DateTimeOffset)>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), new DateTimeOffset(reader.GetDateTime(1).ToUniversalTime())));
        }

        return rows;
    }

    private static async Task<long> PurgeSliceAsync(NpgsqlConnection store, DateTime cutoff, CancellationToken ct)
    {
        var (moved, cursor) = await DarlingRetention.ExecuteSightingsMoveSliceAsync(store, cutoff, null, ct);
        for (var i = 0; i < 4 && cursor is not null; i++)
        {
            var (more, next) = await DarlingRetention.ExecuteSightingsMoveSliceAsync(store, cutoff, cursor, ct);
            moved += more;
            cursor = next;
        }

        return moved;
    }

    private static QueryTagSighting SightingOf(string key) => new(QueryTagKeyKind.Hash, key, "Sales", null, "App", "svc", "H1", "select 1");

    /// <summary>
    /// The race between a slice's restamp and its move, run in order: the restamp has committed and found no live stamp for a key, the
    /// writer then re-sights that key (its stamp moves to just now), and the move runs. The key's sighting row stays with its stamp
    /// and leaves nothing behind in the slim table, the key that stayed cold moves with its own time, and the stamp table holds no
    /// stamp without a sighting row, so the rule test read, which cuts its rows before it joins them, counts no orphan against its limit.
    /// </summary>
    [Fact]
    public async Task AKeyReSightedBetweenTheRestampAndTheMove_StaysInTheSightings_WithItsStamp_AndLeavesNoOrphanStamp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (start, end) = Slice(DateTime.UtcNow);
        var cutoff = Cutoff;

        /* Two keys with a sighting row each, in the slice, and no stamp for either: the one that is re-sighted and the one that stays cold. */
        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK"), SightingOf("0xJ")], null, ct);
        await ExecAsync(store, $"UPDATE {Wide} SET last_seen = now() - CASE key WHEN '0xK' THEN interval '7 days 12 hours' ELSE interval '7 days 6 hours' END", ct);
        var coldSeen = (await ReadAsync(store, Wide, ct)).Single(r => r.Key == "0xJ").LastSeen;

        var bound = await DarlingRetention.TakeRestampBarrierAsync(store, BarrierSeconds, ct);
        Assert.NotNull(bound);
        Assert.Equal(0, await DarlingRetention.RestampLiveSightingsAsync(store, cutoff, start, end, ct));
        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK")], null, ct);
        var stamped = Assert.Single(await ReadAsync(store, Stamps, ct));
        Assert.Equal("0xK", stamped.Key);

        Assert.Equal(1, await DarlingRetention.MoveSightingsSliceAsync(store, cutoff, start, end, bound, ct));

        Assert.Equal(["0xK"], (await ReadAsync(store, Wide, ct)).Select(r => r.Key).ToArray());
        var slim = Assert.Single(await ReadAsync(store, Slim, ct));
        Assert.Equal("0xJ", slim.Key);
        Assert.Equal(coldSeen, slim.LastSeen);
        Assert.Equal(["0xK"], (await ReadAsync(store, Stamps, ct)).Select(r => r.Key).ToArray());
        Assert.Equal(0, await CountAsync(
            store,
            $"SELECT count(*) FROM {Stamps} AS p WHERE NOT EXISTS (SELECT 1 FROM {Wide} AS w WHERE w.server_id = p.server_id AND w.key_kind = p.key_kind AND w.key = p.key)",
            ct));

        var read = Assert.Single(await new QueryTagRuleStore(postgres).ReadSightingsAsync(1, DateTimeOffset.UtcNow.AddDays(-30), 100, ct));
        Assert.Equal("0xK", read.Key);
        Assert.Equal(stamped.LastSeen, read.LastSeen);
    }

    /// <summary>
    /// The other order of the same race: the move's transaction already holds its lock when the writer re-sights a key of the slice.
    /// The flush does not wait and writes no stamp, so the move deletes the row and leaves no stamp behind, and the next flush
    /// inserts the key again as a new sighting row.
    /// </summary>
    [Fact]
    public async Task AKeyReSightedWhileTheMoveHoldsItsLock_IsNotStamped_SoTheMoveLeavesNoStampBehind()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (start, end) = Slice(DateTime.UtcNow);
        var cutoff = Cutoff;

        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK"), SightingOf("0xJ")], null, ct);
        await ExecAsync(store, $"UPDATE {Wide} SET last_seen = now() - CASE key WHEN '0xK' THEN interval '7 days 12 hours' ELSE interval '7 days 6 hours' END", ct);
        var wideBefore = (await ReadAsync(store, Wide, ct)).ToDictionary(r => r.Key, r => r.LastSeen);

        await using (var holder = await postgres.OpenConnectionAsync(ct))
        await using (var transaction = await holder.BeginTransactionAsync(ct))
        {
            await using (var take = new NpgsqlCommand(QueryTagSightingStamps.MoveLockSql, holder, transaction))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            /* The call returns while the lock is held: the flush's gate does not wait for it. */
            await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK")], null, ct);
            Assert.Empty(await ReadAsync(store, Stamps, ct));
            await transaction.CommitAsync(ct);
        }

        Assert.Equal(2, await DarlingRetention.MoveSightingsSliceAsync(store, cutoff, start, end, await DarlingRetention.TakeRestampBarrierAsync(store, BarrierSeconds, ct), ct));
        Assert.Empty(await ReadAsync(store, Wide, ct));
        Assert.Empty(await ReadAsync(store, Stamps, ct));
        var slim = (await ReadAsync(store, Slim, ct)).ToDictionary(r => r.Key, r => r.LastSeen);
        Assert.Equal(["0xJ", "0xK"], slim.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
        Assert.Equal(wideBefore["0xK"], slim["0xK"]);

        /* The next flush finds no row for the key and inserts one. */
        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK")], null, ct);
        var again = Assert.Single(await ReadAsync(store, Wide, ct));
        Assert.Equal("0xK", again.Key);
        Assert.True(again.LastSeen > cutoff);
        Assert.Empty(await ReadAsync(store, Stamps, ct));
    }

    /// <summary>
    /// The move's restamp reads only the stamps at or past the bound the pass took before its chunked restamp. A stamp one second past
    /// the bound (a flush that committed during the chunked restamp, as the bound allows for) lifts its row. A stamp one second below it
    /// is left to the chunked restamp, which read every stamp committed before it began, so the move reads it only for the slim row's
    /// time. A key with no stamp moves with its own time.
    /// </summary>
    [Fact]
    public async Task AStampJustPastTheBound_IsLiftedByTheMovesRestamp_AndOneJustBelowItIsNot()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (start, end) = Slice(DateTime.UtcNow);
        var cutoff = Cutoff;

        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xA"), SightingOf("0xB"), SightingOf("0xC")], null, ct);
        await ExecAsync(store, $"UPDATE {Wide} SET last_seen = now() - interval '7 days 6 hours'", ct);
        var coldSeen = (await ReadAsync(store, Wide, ct)).Single(r => r.Key == "0xC").LastSeen;

        var bound = (await DarlingRetention.TakeRestampBarrierAsync(store, BarrierSeconds, ct))!.Value;
        var inside = bound.AddSeconds(1);
        var below = bound.AddSeconds(-1);
        string Stamp(string key, DateTime at) =>
            $"INSERT INTO {Stamps} (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen) VALUES (1, 'hash', '{key}', 'Sales', 'App', 'svc', 'H1', '{at:O}'::timestamptz)";
        await ExecAsync(store, Stamp("0xA", inside), ct);
        await ExecAsync(store, Stamp("0xB", below), ct);

        Assert.Equal(2, await DarlingRetention.MoveSightingsSliceAsync(store, cutoff, start, end, bound, ct));

        var kept = Assert.Single(await ReadAsync(store, Wide, ct));
        Assert.Equal("0xA", kept.Key);
        Assert.Equal(new DateTimeOffset(inside), kept.LastSeen);
        var slim = (await ReadAsync(store, Slim, ct)).ToDictionary(r => r.Key, r => r.LastSeen);
        Assert.Equal(["0xB", "0xC"], slim.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
        Assert.Equal(new DateTimeOffset(below), slim["0xB"]);
        Assert.Equal(coldSeen, slim["0xC"]);
    }

    /// <summary>
    /// The stamp transaction of the writer, driven by hand so a test holds it open between its steps: the production gate, then the
    /// production stamp statement for one identity of <see cref="SightingOf"/>, in the transaction the caller owns. Returns false when
    /// the gate was refused.
    /// </summary>
    private static async Task<bool> StampInAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string key, CancellationToken ct)
    {
        if (!await TakeGateAsync(connection, transaction, ct))
        {
            return false;
        }

        await StampStatementAsync(connection, transaction, key, ct);
        return true;
    }

    /// <summary>The production stamp statement alone, for a transaction that already holds the gate.</summary>
    private static async Task StampStatementAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string key, CancellationToken ct)
    {
        await using var stamp = new NpgsqlCommand(QueryTagSightingStamps.StampSql, connection, transaction);
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = new[] { 1 } });
        foreach (var value in new[] { "hash", key, "Sales", "App", "svc", "H1" })
        {
            stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = new[] { value } });
        }

        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = QueryTagSightingWriter.ReSightingBackdate });
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = QueryTagSightingWriter.ReSightingRefreshWidth });
        await stamp.ExecuteNonQueryAsync(ct);
    }

    private static async Task<bool> TakeGateAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken ct)
    {
        await using var gate = new NpgsqlCommand(QueryTagSightingStamps.StampGateSql, connection, transaction);
        return await gate.ExecuteScalarAsync(ct) is true;
    }

    /// <summary>Waits until a request for the move lock is queued behind a holder, which <c>pg_locks</c> shows as an ungranted advisory lock.</summary>
    private static async Task WaitForQueuedMoveLockAsync(NpgsqlConnection store, CancellationToken ct)
    {
        for (var attempt = 0; attempt < 1200; attempt++)
        {
            if (await CountAsync(store, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = 10099 AND objid = 327 AND NOT granted", ct) > 0)
            {
                return;
            }

            await Task.Delay(50, ct);
        }

        Assert.Fail("the barrier's request for the move lock was never queued");
    }

    /// <summary>
    /// A stamp transaction that began before the barrier and takes its gate after the barrier committed, which is after the chunked
    /// restamp has run: its stamp is the statement's own start less the backdate, so it is at or past the barrier's bound and the
    /// move's restamp lifts the key. A stamp written at the transaction's start (<c>now()</c>) falls below the bound, and the move
    /// takes the live key's row.
    /// </summary>
    [Fact]
    public async Task AStampTransactionBegunBeforeTheBarrier_AndStampedAfterTheChunkedRestamp_StillKeepsItsRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (start, end) = Slice(DateTime.UtcNow);
        var cutoff = Cutoff;

        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK"), SightingOf("0xJ")], null, ct);
        await ExecAsync(store, $"UPDATE {Wide} SET last_seen = now() - CASE key WHEN '0xK' THEN interval '7 days 12 hours' ELSE interval '7 days 6 hours' END", ct);

        /* The writer's transaction begins and runs one statement, which fixes its now(), and then stays open. */
        await using var writer = await postgres.OpenConnectionAsync(ct);
        await using var transaction = await writer.BeginTransactionAsync(ct);
        await using (var begun = new NpgsqlCommand("SELECT 1", writer, transaction))
        {
            await begun.ExecuteScalarAsync(ct);
        }

        var bound = await DarlingRetention.TakeRestampBarrierAsync(store, BarrierSeconds, ct);
        Assert.NotNull(bound);
        Assert.Equal(0, await DarlingRetention.RestampLiveSightingsAsync(store, cutoff, start, end, ct));

        Assert.True(await StampInAsync(writer, transaction, "0xK", ct));
        await transaction.CommitAsync(ct);

        Assert.Equal(1, await DarlingRetention.MoveSightingsSliceAsync(store, cutoff, start, end, bound, ct));
        Assert.Equal(["0xK"], (await ReadAsync(store, Wide, ct)).Select(r => r.Key).ToArray());
        Assert.Equal(["0xJ"], (await ReadAsync(store, Slim, ct)).Select(r => r.Key).ToArray());
    }

    /// <summary>
    /// A stamp transaction that holds the gate when the barrier asks for the lock: the barrier is queued behind it (shown by
    /// <c>pg_locks</c>), a flush that arrives while it waits is refused its gate and writes no stamp, and once the holder has stamped
    /// and committed the barrier completes, so the chunked restamp, which starts after it, reads that stamp and lifts the key.
    /// </summary>
    [Fact]
    public async Task ABarrierThatFindsAStampTransactionInFlight_WaitsForIt_AndTheChunkedRestampReadsItsStamp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (start, end) = Slice(DateTime.UtcNow);
        var cutoff = Cutoff;

        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK"), SightingOf("0xJ")], null, ct);
        await ExecAsync(store, $"UPDATE {Wide} SET last_seen = now() - CASE key WHEN '0xK' THEN interval '7 days 12 hours' ELSE interval '7 days 6 hours' END", ct);

        await using var writer = await postgres.OpenConnectionAsync(ct);
        await using var transaction = await writer.BeginTransactionAsync(ct);
        Assert.True(await TakeGateAsync(writer, transaction, ct));

        await using var barrierConnection = await postgres.OpenConnectionAsync(ct);
        var barrier = DarlingRetention.TakeRestampBarrierAsync(barrierConnection, BarrierSeconds, ct);
        await WaitForQueuedMoveLockAsync(store, ct);
        Assert.False(barrier.IsCompleted);

        /* A flush that arrives while the barrier waits is refused its gate: it writes no stamp for the due key. */
        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xJ")], null, ct);
        Assert.Empty(await ReadAsync(store, Stamps, ct));

        await StampStatementAsync(writer, transaction, "0xK", ct);
        await transaction.CommitAsync(ct);
        var bound = await barrier;
        Assert.NotNull(bound);
        Assert.Equal(1, await DarlingRetention.RestampLiveSightingsAsync(store, cutoff, start, end, ct));

        Assert.Equal(1, await DarlingRetention.MoveSightingsSliceAsync(store, cutoff, start, end, bound, ct));
        Assert.Equal(["0xK"], (await ReadAsync(store, Wide, ct)).Select(r => r.Key).ToArray());
        Assert.Equal(["0xJ"], (await ReadAsync(store, Slim, ct)).Select(r => r.Key).ToArray());
    }

    /// <summary>
    /// A stamp transaction that holds the gate for longer than the barrier waits: the barrier's lock request times out (SQLSTATE
    /// 55P03) and it returns no bound, the connection stays usable, and the move then restamps its whole slice, which lifts the key
    /// the stalled transaction stamped after the chunked restamp ran.
    /// </summary>
    [Fact]
    public async Task ABarrierThatTimesOut_ReturnsNoBound_AndTheMoveRestampsTheWholeSlice()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (start, end) = Slice(DateTime.UtcNow);
        var cutoff = Cutoff;

        await QueryTagSightingWriter.RecordAsync(postgres, 1, [SightingOf("0xK"), SightingOf("0xJ")], null, ct);
        await ExecAsync(store, $"UPDATE {Wide} SET last_seen = now() - CASE key WHEN '0xK' THEN interval '7 days 12 hours' ELSE interval '7 days 6 hours' END", ct);

        await using var writer = await postgres.OpenConnectionAsync(ct);
        await using var transaction = await writer.BeginTransactionAsync(ct);
        Assert.True(await TakeGateAsync(writer, transaction, ct));

        Assert.Null(await DarlingRetention.TakeRestampBarrierAsync(store, 1, ct));
        Assert.Equal(0, await DarlingRetention.RestampLiveSightingsAsync(store, cutoff, start, end, ct));

        await StampStatementAsync(writer, transaction, "0xK", ct);
        await transaction.CommitAsync(ct);

        Assert.Equal(1, await DarlingRetention.MoveSightingsSliceAsync(store, cutoff, start, end, null, ct));
        Assert.Equal(["0xK"], (await ReadAsync(store, Wide, ct)).Select(r => r.Key).ToArray());
        Assert.Equal(["0xJ"], (await ReadAsync(store, Slim, ct)).Select(r => r.Key).ToArray());
    }

    private static async Task<long> WideUpdatesAsync(string connectionString, CancellationToken ct)
    {
        await using var c = new NpgsqlConnection(connectionString);
        await c.OpenAsync(ct);
        return await CountAsync(c, $"SELECT n_tup_upd FROM pg_stat_user_tables WHERE relid = '{Wide}'::regclass", ct);
    }

    /// <summary>
    /// A live key in an expired slice is kept and carries its stamp's time, a key that went cold after its stamp moves out with the
    /// stamp's time on its slim row, and a key with no stamp moves with its own time. The sighting rows written by the whole purge
    /// are the live keys' alone: the key that went cold is deleted, not rewritten first.
    /// </summary>
    [Fact]
    public async Task ALiveKey_IsKeptWithItsStampsTime_AndAKeyThatWentColdMovesWithTheStampsTime_WithoutARewrite()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);

        /* Three live keys (the sighting row eight days old, the stamp an hour old) spread over the slice so they fall in different
           chunks, one key whose stamp is seven days old (under the cutoff, newer than its row, behind the point the slice moves through), one with no stamp. */
        await SeedAsync(
            store,
            "SELECT 1, 'hash', k.key, now() - interval '9 days', now() - k.age FROM (VALUES ('live1', interval '7 days 23 hours'), ('live2', interval '7 days 12 hours'), ('live3', interval '7 days 1 hour'), "
            + "('stamped-cold', interval '7 days 6 hours'), ('cold', interval '7 days 3 hours')) AS k(key, age)",
            "SELECT 1, 'hash', k.key, now() - k.age FROM (VALUES ('live1', interval '1 hour'), ('live2', interval '2 hours'), ('live3', interval '3 hours'), ('stamped-cold', interval '7 days')) AS k(key, age)",
            ct);
        var wideBefore = (await ReadAsync(store, Wide, ct)).ToDictionary(r => r.Key, r => r.LastSeen);
        var stamps = (await ReadAsync(store, Stamps, ct)).ToDictionary(r => r.Key, r => r.LastSeen);
        await store.CloseAsync();
        await store.DisposeAsync();

        long updatesBefore = await WideUpdatesAsync(scratch.ConnectionString, ct);
        var cutoff = Cutoff;
        long moved;
        await using (var purgeSource = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            await using var purge = await purgeSource.OpenConnectionAsync(ct);
            moved = await PurgeSliceAsync(purge, cutoff, ct);
        }

        Assert.Equal(2, moved);
        await using var after = await OpenStoreAsync(scratch, ct);

        /* The live keys stay, one new version each, at the time of their stamps. */
        var wide = await ReadAsync(after, Wide, ct);
        Assert.Equal(["live1", "live2", "live3"], wide.Select(r => r.Key).ToArray());
        foreach (var (key, lastSeen) in wide)
        {
            Assert.Equal(stamps[key], lastSeen);
            Assert.True(lastSeen > cutoff, $"{key} was restamped past the cutoff");
        }

        /* Two keys moved, and their slim rows say when each was last seen: the later of its two times. */
        var slim = (await ReadAsync(after, Slim, ct)).ToDictionary(r => r.Key, r => r.LastSeen);
        Assert.Equal(["cold", "stamped-cold"], slim.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
        Assert.Equal(wideBefore["cold"], slim["cold"]);
        Assert.Equal(stamps["stamped-cold"], slim["stamped-cold"]);
        Assert.True(stamps["stamped-cold"] > wideBefore["stamped-cold"]);

        /* The stamps of the two keys that moved are gone and the live keys keep theirs. */
        Assert.Equal(["live1", "live2", "live3"], (await ReadAsync(after, Stamps, ct)).Select(r => r.Key).ToArray());

        await after.CloseAsync();
        long updatesAfter = await WideUpdatesAsync(scratch.ConnectionString, ct);
        Assert.Equal(3, updatesAfter - updatesBefore);
    }

    /// <summary>
    /// With stamps present for live keys, for keys that went cold and for keys that have no sighting row, the slice still moves every
    /// cold row: the rows of a day over several restamp chunks, the live ones restamped once and never moved.
    /// </summary>
    [Fact]
    public async Task TheSlice_StillMovesItsColdRows_WhenStampsArePresent_AndRestampsEachLiveKeyOnce()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        var now = DateTime.UtcNow;

        /* 240 rows, one every six minutes through the day. Every fourth is live, every fourth after it went cold after its stamp.
           500 more stamps belong to keys with no sighting row. */
        await SeedAsync(
            store,
            "SELECT 1, 'hash', 'k' || g, now() - interval '9 days', now() - interval '8 days' + g * interval '6 minutes' FROM generate_series(0, 239) AS g",
            "SELECT 1, 'hash', 'k' || g, CASE WHEN g % 4 = 0 THEN now() - interval '30 minutes' ELSE now() - interval '8 days' + g * interval '6 minutes' + interval '5 minutes' END FROM generate_series(0, 239) AS g WHERE g % 4 IN (0, 1) "
            + "UNION ALL SELECT 1, 'hash', 'other' || g, now() - interval '1 hour' FROM generate_series(1, 500) AS g",
            ct);
        var wideBefore = (await ReadAsync(store, Wide, ct)).ToDictionary(r => r.Key, r => r.LastSeen);
        var stampBefore = (await ReadAsync(store, Stamps, ct)).ToDictionary(r => r.Key, r => r.LastSeen);
        Assert.Equal(240, wideBefore.Count);
        Assert.Equal(620, stampBefore.Count);
        var cutoff = Cutoff;
        var slice = Slice(now);

        /* The restamp alone, over the day and an hour more: the 60 live keys, in seven chunks, and a second run finds nothing left to do. */
        var restampFrom = slice.Start.AddMinutes(-1);
        Assert.Equal(60, await DarlingRetention.RestampLiveSightingsAsync(store, cutoff, restampFrom, slice.End.AddHours(1), ct));
        Assert.Equal(0, await DarlingRetention.RestampLiveSightingsAsync(store, cutoff, restampFrom, slice.End.AddHours(1), ct));

        Assert.Equal(180, await PurgeSliceAsync(store, cutoff, ct));

        /* The 60 live keys stay at the time of their stamps and are not moved. */
        var wide = await ReadAsync(store, Wide, ct);
        Assert.Equal(60, wide.Count);
        foreach (var (key, lastSeen) in wide)
        {
            Assert.Equal(stampBefore[key], lastSeen);
        }

        /* The other 180 keys moved, each with the later of its two times: the 60 that went cold after their stamp the stamp's, the
           other 120 their own. */
        var slim = await ReadAsync(store, Slim, ct);
        Assert.Equal(180, slim.Count);
        foreach (var (key, lastSeen) in slim)
        {
            var expected = stampBefore.TryGetValue(key, out var stamped) && stamped > wideBefore[key] ? stamped : wideBefore[key];
            Assert.Equal(expected, lastSeen);
        }

        Assert.Equal(60, slim.Count(r => stampBefore.ContainsKey(r.Key)));

        /* The stamps of the keys that moved are pruned. The live keys keep theirs, and so do the stamps of keys with no sighting row,
           which are not below the point this slice moved through. */
        Assert.Equal(60 + 500, await CountAsync(store, $"SELECT count(*) FROM {Stamps}", ct));
    }

    /// <summary>
    /// The restamp commits a chunk at a time, so a chunk that cannot finish does not undo the chunks before it: a lock held on a
    /// live key of the third chunk stops the restamp there, the first chunk's key is already restamped and visible to another
    /// session, and a rerun after the lock goes restamps only what is left.
    /// </summary>
    [Fact]
    public async Task AChunkThatCannotFinish_LeavesTheEarlierChunksRestamped_AndTheNextRunFinishesTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var holder = await OpenStoreAsync(scratch, ct);
        await using var watcher = await OpenStoreAsync(scratch, ct);
        var now = DateTime.UtcNow;
        var slice = Slice(now);

        /* The slice starts 8 days back: 'early' is 1 hour into it (chunk 1), 'late' is 9 hours into it (chunk 3). */
        await SeedAsync(
            store,
            "SELECT 1, 'hash', k.key, now() - interval '9 days', now() - interval '8 days' + k.at FROM (VALUES ('early', interval '1 hour'), ('late', interval '9 hours')) AS k(key, at)",
            "SELECT 1, 'hash', k.key, now() - interval '1 hour' FROM (VALUES ('early'), ('late')) AS k(key)",
            ct);
        Assert.Equal(2, await CountAsync(store, $"SELECT count(*) FROM {Wide} WHERE last_seen < now() - interval '7 days'", ct));

        await using var hold = await holder.BeginTransactionAsync(ct);
        await ExecInAsync(holder, $"SELECT 1 FROM {Wide} WHERE key = 'late' FOR UPDATE", ct, hold);

        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var running = DarlingRetention.RestampLiveSightingsAsync(store, Cutoff, slice.Start, slice.End, cancel.Token);
        await TestWait.UntilAsync(
            async () => await CountAsync(watcher, $"SELECT count(*) FROM {Wide} WHERE key = 'early' AND last_seen > now() - interval '2 hours'", ct) == 1,
            "the first chunk's key to be restamped and visible to another session while the third chunk waits on its lock",
            TimeSpan.FromSeconds(60),
            ct);
        Assert.False(running.IsCompleted, "the restamp finished past a locked row");

        await cancel.CancelAsync();
        var failure = await Record.ExceptionAsync(() => running);
        Assert.NotNull(failure);
        await hold.RollbackAsync(ct);

        Assert.Equal(1, await CountAsync(watcher, $"SELECT count(*) FROM {Wide} WHERE key = 'early' AND last_seen > now() - interval '2 hours'", ct));
        Assert.Equal(1, await CountAsync(watcher, $"SELECT count(*) FROM {Wide} WHERE key = 'late' AND last_seen < now() - interval '7 days'", ct));

        /* The rerun finds the first chunk done and restamps the one row left. */
        Assert.Equal(1, await DarlingRetention.RestampLiveSightingsAsync(store, Cutoff, slice.Start, slice.End, ct));
        Assert.Equal(0, await CountAsync(store, $"SELECT count(*) FROM {Wide} WHERE last_seen < now() - interval '7 days'", ct));
    }

    private static async Task ExecInAsync(NpgsqlConnection connection, string sql, CancellationToken ct, NpgsqlTransaction? transaction)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        await command.ExecuteNonQueryAsync(ct);
    }

    /* The node types of a plan, and the relation each scan reads. */
    private static void Walk(JsonElement node, List<(string Type, string? Relation, string? JoinType)> into)
    {
        var type = node.GetProperty("Node Type").GetString()!;
        string? relation = node.TryGetProperty("Relation Name", out var r) ? r.GetString() : null;
        string? join = node.TryGetProperty("Join Type", out var j) ? j.GetString() : null;
        into.Add((type, relation, join));
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Walk(child, into);
            }
        }
    }

    private static async Task<List<(string Type, string? Relation, string? JoinType)>> PlanOfAsync(
        NpgsqlConnection store, NpgsqlTransaction transaction, string sql, DateTime cutoff, (DateTime Start, DateTime End) slice, CancellationToken ct)
    {
        await using var explain = new NpgsqlCommand("EXPLAIN (FORMAT JSON) " + sql, store, transaction);
        explain.Parameters.AddWithValue(cutoff);
        explain.Parameters.AddWithValue(slice.Start);
        explain.Parameters.AddWithValue(slice.End);
        using var plan = JsonDocument.Parse((string)(await explain.ExecuteScalarAsync(ct))!);
        var nodes = new List<(string, string?, string?)>();
        Walk(plan.RootElement[0].GetProperty("Plan"), nodes);
        return nodes;
    }

    /// <summary>
    /// The plan of the two statements that join the sighting rows to the stamps, under the settings the purge runs them with, read
    /// as node types (not timings): the stamps are scanned once and joined by a hash join, the slice is a bitmap heap scan, and there
    /// is no nested loop, no merge join and no index scan on the sighting table. The stamp table is small and the sighting table large
    /// on a real store, where the planner's own pick can be a nested loop over the stamps with one probe a stamp into every day of the
    /// sightings, and the purge's settings are what hold the hash join there. The tables here are small enough that the planner picks
    /// the hash join without them, so this test pins the shape and fails on a statement that reads the stamps more than once (a
    /// per-row subquery), and the lab's plans at 10,000,000 sightings show the settings at work.
    /// </summary>
    [Fact]
    public async Task TheJoinsOfThePurge_PlanAsOneHashJoinWithOneScanOfTheStamps_OverABitmapScanOfTheSlice()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        var now = DateTime.UtcNow;

        /* Ten days of rows written in time order, 2,000 a day, and a stamp for every fourth, refreshed statistics for both tables. */
        await SeedAsync(
            store,
            "SELECT 7, 'hash', 'k' || g, t.at, t.at FROM generate_series(0, 19999) AS g "
            + "CROSS JOIN LATERAL (SELECT now() - interval '10 days' + g * interval '43.2 seconds' AS at) AS t ORDER BY g",
            "SELECT 7, 'hash', 'k' || g, now() - interval '1 hour' FROM generate_series(0, 19999, 4) AS g",
            ct);
        await ExecAsync(store, $"ANALYZE {Wide}", ct);
        await ExecAsync(store, $"ANALYZE {Stamps}", ct);
        var slice = (now.AddDays(-9), now.AddDays(-8));
        var cutoff = Cutoff;

        foreach (var (name, sql) in new[] { ("restamp", QueryTagSightingStamps.RestampLiveSql), ("move", QueryTagSlimSightings.MoveSliceSql) })
        {
            var nodes = await DarlingRetention.WithSliceDeleteScanSettingAsync(
                store,
                async (transaction, token) =>
                {
                    await using (var settings = new NpgsqlCommand(QueryTagSightingStamps.SliceJoinSettingsSql, store, transaction))
                    {
                        await settings.ExecuteNonQueryAsync(token);
                    }

                    return await PlanOfAsync(store, transaction, sql, cutoff, slice, token);
                },
                ct);

            string shape = name + ": " + string.Join(" > ", nodes.Select(n => n.Type + (n.Relation is null ? string.Empty : " on " + n.Relation)));
            Assert.True(nodes.Any(n => n.Type == "Hash Join"), "no hash join. " + shape);
            Assert.False(nodes.Any(n => n.Type is "Nested Loop" or "Merge Join"), "a nested loop or merge join. " + shape);
            Assert.Contains(nodes, n => n.Type == "Bitmap Heap Scan" && n.Relation == "query_tag_sightings");
            Assert.DoesNotContain(nodes, n => n.Type is "Index Scan" or "Index Only Scan" && n.Relation == "query_tag_sightings");
            Assert.Equal(1, nodes.Count(n => n.Relation == "query_tag_sighting_stamps"));
        }
    }
}
