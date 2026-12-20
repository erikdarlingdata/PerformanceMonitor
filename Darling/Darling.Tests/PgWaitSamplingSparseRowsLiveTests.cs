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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.ChangeWatch;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12233: the sampled-wait readers difference a series against its newest row at or before the window's start, so they answer the same from a
/// history the collector writes only when a series' tally moved (plus its whole tally once an hour and one row on a capture where nothing moved)
/// as from the history that holds every series at every capture. Each test seeds a dense history of captures five minutes apart, derives the sparse
/// history from it by the collector's rule, and reads both. Each test boots its own database through ScratchPostgres. Gated on
/// <c>DARLING_TEST_PG</c>.
/// </summary>
/* #1776 own-store: every test here boots its own database through ScratchPostgres and works entirely inside it, so it is
   left out of [Collection("live-postgres")] deliberately. */
public sealed class PgWaitSamplingSparseRowsLiveTests
{
    private const int DenseId = 122331;
    private const int SparseId = 122332;
    private const int QuietDenseId = 122333;
    private const int QuietSparseId = 122334;
    private const int MissedDenseId = 122335;
    private const int MissedSparseId = 122336;
    private const int RestartDenseId = 122337;
    private const int RestartSparseId = 122338;
    private const int CapDenseId = 122339;
    private const int CapSparseId = 122340;
    private const int OutageId = 122341;

    private const int Captures = 168;

    /// <summary>The capture the windows of the main history start at: inside the long quiet stretch of the rarely moving series, on a capture that
    /// is not a full one.</summary>
    private const int StartCapture = 65;

    private static readonly DateTime T0 = new(2026, 3, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly int[] MainSeries = [1, 2, 3, 4, 5, 6, 7, 8, 9];
    private static readonly int[] QuietSeries = [2, 6];
    private static readonly int[] RestartSeries = [11, 12, 13, 14, 15];

    private static long _nextId = 1_000_000_000;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static DateTime At(int capture) => T0.AddMinutes(5 * capture);

    private static long NextIdBase()
    {
        var value = _nextId;
        _nextId += 10_000_000;
        return value;
    }

    private sealed class Store(ScratchPostgres scratch, NpgsqlConnection connection, NpgsqlDataSource postgres) : IAsyncDisposable
    {
        public NpgsqlConnection Connection { get; } = connection;

        public NpgsqlDataSource Postgres { get; } = postgres;

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    private static async Task<Store> OpenStoreAsync(CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the sparse rows tests.");
        var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return new Store(scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    /// <summary>
    /// One dense history: every series of <paramref name="series"/> at every capture, five minutes apart from <see cref="T0"/>, minus the captures
    /// <paramref name="skipFrom"/> to <paramref name="skipTo"/> (which hold no row at all). Series 1 to 9 are the main set: 1 moves every capture,
    /// 2 moves every 5 hours (at captures 30, 90, 150), 3 is born at capture 100, 4 moves every third capture, 5 moves every second capture and
    /// resets to a small value at capture 110, 6 never moves, and 7, 8 and 9 share series 1's event (7 moves every fifth capture, 8 at captures 40,
    /// 90 and 140, 9 never). Series 11 to 15 start at 5000 and drop to 2 at capture <paramref name="restartAt"/>, moving at different paces.
    /// </summary>
    private static async Task SeedDenseAsync(
        NpgsqlConnection connection, int serverId, string serverName, int[] series, CancellationToken ct,
        int skipFrom = -1, int skipTo = -2, int restartAt = int.MaxValue)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
        await using var insert = new NpgsqlCommand(@"
WITH s(id, event_type, event, query_id, step, m) AS (VALUES
    (1, 'Lock', 'relation', 1::bigint, 0, 1),
    (2, 'IO', 'DataFileRead', 2::bigint, 0, 1),
    (3, 'LWLock', 'WALWrite', 3::bigint, 0, 1),
    (4, 'Client', 'ClientRead', 4::bigint, 0, 1),
    (5, 'IO', 'WALWrite', 5::bigint, 0, 1),
    (6, 'Timeout', 'PgSleep', 6::bigint, 0, 1),
    (7, 'Lock', 'relation', 7::bigint, 0, 1),
    (8, 'Lock', 'relation', 8::bigint, 0, 1),
    (9, 'Lock', 'relation', 9::bigint, 0, 1),
    (11, 'Lock', 'relation', 11::bigint, 1, 1),
    (12, 'IO', 'DataFileRead', 12::bigint, 2, 2),
    (13, 'LWLock', 'WALWrite', 13::bigint, 3, 3),
    (14, 'Client', 'ClientRead', 14::bigint, 4, 1),
    (15, 'Timeout', 'PgSleep', 15::bigint, 0, 1)),
g AS (SELECT generate_series(0, $4 - 1) AS i),
v AS (
    SELECT s.event_type, s.event, s.query_id, g.i,
           (CASE s.id
                WHEN 1 THEN 100 + 7 * g.i
                WHEN 2 THEN 500 + 40 * ((g.i + 30) / 60)
                WHEN 3 THEN CASE WHEN g.i >= 100 THEN 20 + 3 * (g.i - 100) END
                WHEN 4 THEN 1000 + 5 * (g.i / 3)
                WHEN 5 THEN CASE WHEN g.i < 110 THEN 300 + 10 * (g.i / 2) ELSE 4 + 10 * ((g.i - 110) / 2) END
                WHEN 6 THEN 77
                WHEN 7 THEN 50 + 3 * (g.i / 5)
                WHEN 8 THEN 200 + 25 * ((g.i + 10) / 50)
                WHEN 9 THEN 9
                ELSE CASE WHEN g.i < $9 THEN 5000 + s.step * (g.i / s.m) ELSE 2 + s.step * ((g.i - $9) / s.m) END
            END)::bigint AS value
    FROM s CROSS JOIN g
    WHERE s.id = ANY($8)
    AND   g.i NOT BETWEEN $5 AND $6
)
INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
SELECT $7 + row_number() OVER (ORDER BY v.i, v.query_id), $3 + v.i * interval '5 minutes', $1, $2,
       v.event_type, v.event, v.query_id, v.value, 1000, 1, 30000
FROM v
WHERE v.value IS NOT NULL", connection);
        insert.Parameters.AddWithValue(serverId);
        insert.Parameters.AddWithValue(serverName);
        insert.Parameters.AddWithValue(T0);
        insert.Parameters.AddWithValue(Captures);
        insert.Parameters.AddWithValue(skipFrom);
        insert.Parameters.AddWithValue(skipTo);
        insert.Parameters.AddWithValue(NextIdBase());
        insert.Parameters.AddWithValue(series);
        insert.Parameters.AddWithValue(restartAt);
        await insert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// A dense history of 500 series at every capture: 499 steady series at different paces, plus either series 2001 (absent from capture 20 up to
    /// capture 130, then at a large tally) or series 2002 (in its place while it is absent), so every capture holds exactly 500 rows.
    /// </summary>
    private static async Task SeedCapDenseAsync(NpgsqlConnection connection, int serverId, string serverName, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
        await using var insert = new NpgsqlCommand(@"
WITH g AS (SELECT generate_series(0, $4 - 1) AS i),
v AS (
    SELECT g.i, q.q AS query_id, 'Lock' AS event_type, 'relation' AS event, 100 + (q.q % 7 + 1) * (g.i / (1 + q.q % 5)) AS value
    FROM g CROSS JOIN generate_series(1001, 1499) AS q(q)
    UNION ALL
    SELECT g.i, 2001, 'IO', 'DataFileRead', 50 + g.i FROM g WHERE g.i < 20
    UNION ALL
    SELECT g.i, 2001, 'IO', 'DataFileRead', 9000 + 3 * (g.i - 130) FROM g WHERE g.i >= 130
    UNION ALL
    SELECT g.i, 2002, 'IO', 'WALWrite', 10 + 2 * g.i FROM g WHERE g.i >= 20 AND g.i < 130
)
INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
SELECT $5 + row_number() OVER (ORDER BY v.i, v.query_id), $3 + v.i * interval '5 minutes', $1, $2,
       v.event_type, v.event, v.query_id, v.value, 1000, 1, 30000
FROM v", connection);
        insert.Parameters.AddWithValue(serverId);
        insert.Parameters.AddWithValue(serverName);
        insert.Parameters.AddWithValue(T0);
        insert.Parameters.AddWithValue(Captures);
        insert.Parameters.AddWithValue(NextIdBase());
        await insert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// The sparse history of <paramref name="denseId"/>, by the collector's rule: a series' row is kept at a capture where its value differs from its
    /// previous row or it is the series' first, every series is kept at a full capture (the first capture, then the first capture 60 minutes or more
    /// after the last full one), and a capture that would keep no row keeps the series with the largest value.
    /// </summary>
    private static async Task SeedSparseFromAsync(NpgsqlConnection connection, int denseId, int sparseId, string sparseName, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, sparseId, sparseName, ct);
        await using var insert = new NpgsqlCommand(@"
WITH RECURSIVE caps AS (
    SELECT DISTINCT collection_time FROM collect.pg_wait_sampling WHERE server_id = $1
),
chain(t) AS (
    SELECT min(collection_time) FROM caps
    UNION ALL
    SELECT (SELECT min(c.collection_time) FROM caps AS c WHERE c.collection_time >= chain.t + interval '60 minutes')
    FROM chain
    WHERE chain.t IS NOT NULL
),
d AS (
    SELECT w.collection_id, w.collection_time, w.event_type, w.event, w.query_id, w.sample_count, w.profile_period_ms, w.backend_count, w.sampled_ms,
           lag(w.sample_count) OVER (PARTITION BY w.event_type, w.event, w.query_id ORDER BY w.collection_time) AS prev_count,
           (f.t IS NOT NULL) AS is_full
    FROM collect.pg_wait_sampling AS w
    LEFT JOIN chain AS f ON f.t = w.collection_time
    WHERE w.server_id = $1
),
k AS (
    SELECT d.*, (d.prev_count IS NULL OR d.sample_count <> d.prev_count OR d.is_full) AS keep
    FROM d
),
quiet AS (
    SELECT k.collection_time FROM k GROUP BY k.collection_time HAVING NOT bool_or(k.keep)
),
beat AS (
    SELECT DISTINCT ON (k.collection_time) k.collection_id
    FROM k
    JOIN quiet AS q ON q.collection_time = k.collection_time
    ORDER BY k.collection_time, k.sample_count DESC, k.query_id
)
INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
SELECT $4 + row_number() OVER (ORDER BY k.collection_time, k.query_id), k.collection_time, $2, $3,
       k.event_type, k.event, k.query_id, k.sample_count, k.profile_period_ms, k.backend_count, k.sampled_ms
FROM k
WHERE k.keep OR k.collection_id IN (SELECT collection_id FROM beat)", connection);
        insert.Parameters.AddWithValue(denseId);
        insert.Parameters.AddWithValue(sparseId);
        insert.Parameters.AddWithValue(sparseName);
        insert.Parameters.AddWithValue(NextIdBase());
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountRowsAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM collect.pg_wait_sampling WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(serverId);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }

    private static async Task SeedMainPairAsync(Store store, CancellationToken ct)
    {
        await SeedDenseAsync(store.Connection, DenseId, "sparse-main-dense", MainSeries, ct);
        await SeedSparseFromAsync(store.Connection, DenseId, SparseId, "sparse-main-sparse", ct);

        /* The sparse history is sparse (a fraction of the dense rows), or the equality below proves nothing. */
        var dense = await CountRowsAsync(store.Connection, DenseId, ct);
        var sparse = await CountRowsAsync(store.Connection, SparseId, ct);
        Assert.True(sparse > 0 && sparse * 2 < dense, $"the sparse history holds {sparse} rows against {dense} dense rows");
    }

    /// <summary>The window read as one line per series, sorted: <c>type:event:query=samples</c>, a trailing <c>!</c> when the counter reset.</summary>
    private static async Task<string> ReadWaitSamplingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, serverId, start, end, 10_000, ct);
        return string.Join("|", page.Rows
            .OrderBy(r => r.EventType, StringComparer.Ordinal).ThenBy(r => r.Event, StringComparer.Ordinal).ThenBy(r => r.QueryId)
            .Select(r => $"{r.EventType}:{r.Event}:{r.QueryId}={r.SampleCount}{(r.CounterReset ? "!" : string.Empty)}")) + "|";
    }

    private static async Task<string> ReadStatementWaitsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, long[] queryIds, CancellationToken ct)
    {
        var byQuery = await DarlingPgWaitSamplingReader.GetStatementWaitsAsync(postgres, serverId, start, end, queryIds, ct);
        return string.Join("|", byQuery
            .SelectMany(kv => kv.Value.Select(w => (QueryId: kv.Key, w.EventType, w.Event, w.SampleCount)))
            .OrderBy(x => x.QueryId).ThenBy(x => x.EventType, StringComparer.Ordinal).ThenBy(x => x.Event, StringComparer.Ordinal)
            .Select(x => $"{x.EventType}:{x.Event}:{x.QueryId}={x.SampleCount}")) + "|";
    }

    private static async Task<string> ReadPoisonAsync(NpgsqlDataSource postgres, int serverId, DateTime start, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(DarlingPostgresAlertReadAdapter.PoisonStatementsSampledSql);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue("Lock");
        command.Parameters.AddWithValue("relation");
        var statements = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            statements.Add($"{reader.GetInt64(0)}={reader.GetInt64(1)}");
        }

        return string.Join("|", statements) + "|";
    }

    /// <summary>The change watch's coverage read over the window as the evaluator binds it: seconds observed, span seconds, captures.</summary>
    private static async Task<string> ReadCoverageAsync(NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(ChangeWatchEvaluator.PgWaitSamplingCoverageSql);
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start.AddTicks(10) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return FormattableString.Invariant($"{reader.GetDouble(0):F3}/{reader.GetDouble(1):F3}/{reader.GetInt64(2)}");
    }

    [Fact]
    public async Task GetPgWaitSampling_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        var start = At(StartCapture);
        var expected = new Dictionary<int, string[]>
        {
            [15] = ["Client:ClientRead:4=5|", "Lock:relation:1=21|"],
            [60] = ["Client:ClientRead:4=20|", "Lock:relation:1=84|"],
            [360] = ["Client:ClientRead:4=120|", "LWLock:WALWrite:3=131|", "IO:WALWrite:5=134!|", "Lock:relation:1=504|"],
        };
        foreach (var minutes in new[] { 15, 60, 360 })
        {
            var end = start.AddMinutes(minutes);
            var dense = await ReadWaitSamplingAsync(store.Postgres, DenseId, start, end, ct);
            var sparse = await ReadWaitSamplingAsync(store.Postgres, SparseId, start, end, ct);
            Assert.Equal(dense, sparse);
            foreach (var want in expected[minutes])
            {
                Assert.Contains(want, dense);
            }
        }
    }

    [Fact]
    public async Task StatementWaits_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        var start = At(StartCapture);
        long[] ids = [1, 2, 3, 4, 5, 6, 7, 8, 9];
        foreach (var minutes in new[] { 15, 60, 360 })
        {
            var end = start.AddMinutes(minutes);
            var dense = await ReadStatementWaitsAsync(store.Postgres, DenseId, start, end, ids, ct);
            var sparse = await ReadStatementWaitsAsync(store.Postgres, SparseId, start, end, ids, ct);
            Assert.Equal(dense, sparse);
            Assert.Contains("Client:ClientRead:4=", dense);
        }
    }

    [Fact]
    public async Task PoisonStatements_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* The window runs from the start to the end of the history: statement 1 moves 7 a capture, 7 moves 3 every fifth capture and 8 moves 25 at
           capture 90 and again at 140. Statement 9 never moves. */
        var start = At(StartCapture);
        var dense = await ReadPoisonAsync(store.Postgres, DenseId, start, ct);
        var sparse = await ReadPoisonAsync(store.Postgres, SparseId, start, ct);
        Assert.Equal("1=714|7=60|8=50|", dense);
        Assert.Equal(dense, sparse);
    }

    [Fact]
    public async Task ASeriesFirstSeenInsideTheWindow_IsCreditedFromZero_OnBoth()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* Series 3 is born at capture 100 with 20 and holds 20 + 3 x 37 at capture 137: its whole tally is made inside the window. */
        var start = At(StartCapture);
        var end = start.AddMinutes(360);
        foreach (var id in new[] { DenseId, SparseId })
        {
            Assert.Contains("LWLock:WALWrite:3=131|", await ReadWaitSamplingAsync(store.Postgres, id, start, end, ct));
            Assert.Contains("LWLock:WALWrite:3=131|", await ReadStatementWaitsAsync(store.Postgres, id, start, end, [3], ct));
        }
    }

    [Fact]
    public async Task ASeriesWithNoRowInTheWindow_ReadsNoSamples_AndIsNotCreditedItsTally()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* Series 2, 6, 8 and 9 do not move across these 15 minutes, and the sparse history holds no row of theirs in it (full captures are hourly). */
        var start = At(StartCapture);
        var end = start.AddMinutes(15);
        var waits = await ReadWaitSamplingAsync(store.Postgres, SparseId, start, end, ct);
        Assert.Contains("Lock:relation:1=21|", waits);
        Assert.DoesNotContain(":2=", waits);
        Assert.DoesNotContain(":6=", waits);
        Assert.DoesNotContain(":8=", waits);
        Assert.DoesNotContain(":9=", waits);

        var byStatement = await ReadStatementWaitsAsync(store.Postgres, SparseId, start, end, [2, 6, 8, 9], ct);
        Assert.Equal("|", byStatement);
    }

    [Fact]
    public async Task ChangeWatchCoverage_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);
        await SeedDenseAsync(store.Connection, QuietDenseId, "sparse-quiet-dense", QuietSeries, ct);
        await SeedSparseFromAsync(store.Connection, QuietDenseId, QuietSparseId, "sparse-quiet-sparse", ct);

        var start = At(StartCapture);
        var end = start.AddMinutes(60);
        foreach (var (dense, sparse) in new[] { (DenseId, SparseId), (QuietDenseId, QuietSparseId) })
        {
            var denseCoverage = await ReadCoverageAsync(store.Postgres, dense, start, end, ct);
            var sparseCoverage = await ReadCoverageAsync(store.Postgres, sparse, start, end, ct);
            Assert.Equal(denseCoverage, sparseCoverage);
            /* Captures 66 to 77: 12 captures, 11 intervals of 30 s observed, a span of 55 minutes. */
            Assert.Equal("330.000/3300.000/12", denseCoverage);
        }

        /* The quiet history keeps one row per capture only through the heartbeat. */
        Assert.True(await CountRowsAsync(store.Connection, QuietSparseId, ct) < await CountRowsAsync(store.Connection, QuietDenseId, ct));
    }

    [Fact]
    public async Task AWindowStartingAfterAMissedCapture_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        /* Capture 72 is the hourly full one and holds no row in either history. Capture 73 is the first 60 minutes or more after the full capture
           at 60, so the sparse history writes its whole tally there. The window starts a minute after the missing capture. */
        await SeedDenseAsync(store.Connection, MissedDenseId, "sparse-missed-dense", MainSeries, ct, skipFrom: 72, skipTo: 72);
        await SeedSparseFromAsync(store.Connection, MissedDenseId, MissedSparseId, "sparse-missed-sparse", ct);

        var start = At(72).AddMinutes(1);
        foreach (var minutes in new[] { 15, 60, 360 })
        {
            var end = start.AddMinutes(minutes);
            var dense = await ReadWaitSamplingAsync(store.Postgres, MissedDenseId, start, end, ct);
            var sparse = await ReadWaitSamplingAsync(store.Postgres, MissedSparseId, start, end, ct);
            Assert.Contains("Lock:relation:1=", dense);
            Assert.Equal(dense, sparse);
            var denseWaits = await ReadStatementWaitsAsync(store.Postgres, MissedDenseId, start, end, [1, 2, 4, 6, 7, 8, 9], ct);
            Assert.Equal(denseWaits, await ReadStatementWaitsAsync(store.Postgres, MissedSparseId, start, end, [1, 2, 4, 6, 7, 8, 9], ct));
        }
    }

    [Fact]
    public async Task EverySeriesRestartingAtOneCapture_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        /* Every series drops from 5000 to 2 at capture 100 and counts up again, so each has a row there in the sparse history too. */
        await SeedDenseAsync(store.Connection, RestartDenseId, "sparse-restart-dense", RestartSeries, ct, restartAt: 100);
        await SeedSparseFromAsync(store.Connection, RestartDenseId, RestartSparseId, "sparse-restart-sparse", ct);

        var start = At(StartCapture);
        var end = start.AddMinutes(360);
        var dense = await ReadWaitSamplingAsync(store.Postgres, RestartDenseId, start, end, ct);
        var sparse = await ReadWaitSamplingAsync(store.Postgres, RestartSparseId, start, end, ct);
        Assert.Equal(dense, sparse);

        /* Capture 137 holds 2 + step x ((137 - 100) / pace) against a base of 5000 or more: the whole newest value, flagged. */
        Assert.Equal(
            "Client:ClientRead:14=150!|IO:DataFileRead:12=38!|LWLock:WALWrite:13=38!|Lock:relation:11=39!|Timeout:PgSleep:15=2!|",
            dense);

        Assert.Equal(
            await ReadStatementWaitsAsync(store.Postgres, RestartDenseId, start, end, [11, 12, 13, 14, 15], ct),
            await ReadStatementWaitsAsync(store.Postgres, RestartSparseId, start, end, [11, 12, 13, 14, 15], ct));
    }

    [Fact]
    public async Task ALookbackWithAnOutage_CreditsANewSeriesOnlyAfterItsFirstRow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        /* Captures 80 to 96 are missing: 90 minutes with no capture inside the 2 hours before the window's start at capture 98. Series 3 has its first
           row at capture 100 (20), so it is credited what it gained after that row (3 x 10) and not its tally. The same history without the outage
           credits it from zero. */
        await SeedDenseAsync(store.Connection, OutageId, "sparse-outage", MainSeries, ct, skipFrom: 80, skipTo: 96);
        await SeedDenseAsync(store.Connection, DenseId, "sparse-no-outage", MainSeries, ct);

        var start = At(98);
        var end = start.AddMinutes(60);
        Assert.Contains("LWLock:WALWrite:3=30|", await ReadWaitSamplingAsync(store.Postgres, OutageId, start, end, ct));
        Assert.Contains("LWLock:WALWrite:3=30|", await ReadStatementWaitsAsync(store.Postgres, OutageId, start, end, [3], ct));
        Assert.Contains("LWLock:WALWrite:3=50|", await ReadWaitSamplingAsync(store.Postgres, DenseId, start, end, ct));
        Assert.Contains("LWLock:WALWrite:3=50|", await ReadStatementWaitsAsync(store.Postgres, DenseId, start, end, [3], ct));
    }

    [Fact]
    public async Task AServerWhoseCapturesHoldFiveHundredSeries_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedCapDenseAsync(store.Connection, CapDenseId, "sparse-cap-dense", ct);
        await SeedSparseFromAsync(store.Connection, CapDenseId, CapSparseId, "sparse-cap-sparse", ct);

        /* Series 2001 has no row in the lookback and returns at capture 130 with 9000, a count with a history the window did not see: the largest
           capture of the lookback holds 500 rows, so it is credited only what it gains after its first row (3 x 7), not its tally. */
        var start = At(125);
        var end = start.AddMinutes(60);
        var dense = await ReadWaitSamplingAsync(store.Postgres, CapDenseId, start, end, ct);
        var sparse = await ReadWaitSamplingAsync(store.Postgres, CapSparseId, start, end, ct);
        Assert.Equal(dense, sparse);
        Assert.Contains("IO:DataFileRead:2001=21|", dense);
        Assert.Equal(
            await ReadStatementWaitsAsync(store.Postgres, CapDenseId, start, end, [2001, 2002, 1001, 1002, 1003], ct),
            await ReadStatementWaitsAsync(store.Postgres, CapSparseId, start, end, [2001, 2002, 1001, 1002, 1003], ct));
    }
}
