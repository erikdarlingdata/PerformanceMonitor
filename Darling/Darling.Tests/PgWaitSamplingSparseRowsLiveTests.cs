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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.ChangeWatch;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12233: the sampled-wait readers difference a series against the value it held at the window's first capture (its newest row at or before that
/// capture, within the lookback), so they answer the same from a history the collector writes only when a series' tally moved (plus its whole tally
/// once an hour and one row on a capture where nothing moved) as from the history that holds every series at every capture. Each test seeds a dense
/// history of captures five minutes apart, derives the sparse history from it by the collector's rule, reads both, and compares them with the answer
/// computed from the dense rows alone. The last two tests read a window that starts at the oldest stored capture, against figures worked out by hand. Each test boots
/// its own database through ScratchPostgres. Gated on <c>DARLING_TEST_PG</c>.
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
    private const int OldestSamplerId = 122342;
    private const int OldestExtensionId = 122343;
    private const int StaleCapId = 122344;
    private const int StaleUnderCapId = 122345;
    private const int StaleSamplerId = 122346;
    private const int BornLateId = 122347;
    private const int BornLateZeroId = 122348;
    private const int BornLateDenseId = 122349;
    private const int BornLateGapId = 122350;
    private const int BornLateCapId = 122351;

    private const int Captures = 168;

    /// <summary>The capture the windows of the main history start at: inside the long quiet stretch of the rarely moving series, on a capture that
    /// is not a full one.</summary>
    private const int StartCapture = 65;

    private static readonly DateTime T0 = new(2026, 3, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly int[] MainSeries = [1, 2, 3, 4, 5, 6, 7, 8, 9];
    private static readonly int[] QuietSeries = [2, 6];
    private static readonly int[] RestartSeries = [11, 12, 13, 14, 15];

    /// <summary>The starts the main history is read from: on <see cref="StartCapture"/>, and two minutes after it (between two captures).</summary>
    private static readonly DateTime[] MainStarts = [At(StartCapture), At(StartCapture).AddMinutes(2)];

    private static readonly long[] MainQueryIds = [1, 2, 3, 4, 5, 6, 7, 8, 9];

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

    /// <summary>One series' answer for a window: its samples, and whether the counter went backwards.</summary>
    private sealed record Reading(string? EventType, string? Event, long? QueryId, long Samples, bool Reset);

    /// <summary>The readings as one entry per series, sorted: <c>type:event:query=samples</c>, a trailing <c>!</c> when the counter reset.</summary>
    private static string FormatWaits(IEnumerable<Reading> readings) =>
        string.Join("|", readings
            .OrderBy(r => r.EventType, StringComparer.Ordinal).ThenBy(r => r.Event, StringComparer.Ordinal).ThenBy(r => r.QueryId)
            .Select(r => $"{r.EventType}:{r.Event}:{r.QueryId}={r.Samples}{(r.Reset ? "!" : string.Empty)}")) + "|";

    private static string FormatStatementWaits(IEnumerable<Reading> readings) =>
        string.Join("|", readings
            .OrderBy(r => r.QueryId).ThenBy(r => r.EventType, StringComparer.Ordinal).ThenBy(r => r.Event, StringComparer.Ordinal)
            .Select(r => $"{r.EventType}:{r.Event}:{r.QueryId}={r.Samples}")) + "|";

    private static async Task<string> ReadWaitSamplingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, serverId, start, end, 10_000, ct);
        return FormatWaits(page.Rows.Select(r => new Reading(r.EventType, r.Event, r.QueryId, r.SampleCount, r.CounterReset)));
    }

    private static async Task<string> ReadStatementWaitsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, long[] queryIds, CancellationToken ct)
    {
        var byQuery = await DarlingPgWaitSamplingReader.GetStatementWaitsAsync(postgres, serverId, start, end, queryIds, ct);
        return FormatStatementWaits(byQuery.SelectMany(kv => kv.Value.Select(w => new Reading(w.EventType, w.Event, kv.Key, w.SampleCount, false))));
    }

    /// <summary>
    /// The answer a window has over a dense history, computed from the seeded rows alone: each series' newest reading after the start, less its
    /// value at the window's first capture (the first capture at or after the start), the whole newest reading (flagged) when it is below that
    /// value, and 0 as the base of a series with no row at the first capture. Series that gained nothing are left out.
    /// </summary>
    private static async Task<List<Reading>> DenseAnswerAsync(
        NpgsqlConnection connection, int denseId, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT collection_time, event_type, event, query_id, sample_count FROM collect.pg_wait_sampling WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3",
            connection);
        command.Parameters.AddWithValue(denseId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        var rows = new List<(DateTime At, string? EventType, string? Event, long? QueryId, long Count)>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add((
                    reader.GetDateTime(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    reader.GetInt64(4)));
            }
        }

        var answer = new List<Reading>();
        if (rows.Count == 0)
        {
            return answer;
        }

        var firstCapture = rows.Min(r => r.At);
        foreach (var series in rows.GroupBy(r => (r.EventType, r.Event, r.QueryId)))
        {
            var newest = series.Where(r => r.At > start).OrderByDescending(r => r.At).ThenByDescending(r => r.Count).Select(r => (long?)r.Count).FirstOrDefault();
            if (newest is null)
            {
                continue;
            }

            var atFirstCapture = series.Where(r => r.At == firstCapture).OrderBy(r => r.Count).Select(r => (long?)r.Count).FirstOrDefault() ?? 0;
            var reset = newest.Value < atFirstCapture;
            var samples = reset ? newest.Value : newest.Value - atFirstCapture;
            if (samples > 0)
            {
                answer.Add(new Reading(series.Key.EventType, series.Key.Event, series.Key.QueryId, samples, reset));
            }
        }

        return answer;
    }

    /// <summary>The window's read of both histories, each against the answer computed from the dense rows. Returns that answer as one string.</summary>
    private static async Task<string> AssertWaitSamplingAsync(
        Store store, int denseId, int sparseId, DateTime start, DateTime end, CancellationToken ct)
    {
        var expected = FormatWaits(await DenseAnswerAsync(store.Connection, denseId, start, end, ct));
        Assert.Equal(expected, await ReadWaitSamplingAsync(store.Postgres, denseId, start, end, ct));
        Assert.Equal(expected, await ReadWaitSamplingAsync(store.Postgres, sparseId, start, end, ct));
        return expected;
    }

    private static async Task<string> AssertStatementWaitsAsync(
        Store store, int denseId, int sparseId, DateTime start, DateTime end, long[] queryIds, CancellationToken ct)
    {
        var answer = await DenseAnswerAsync(store.Connection, denseId, start, end, ct);
        var expected = FormatStatementWaits(answer.Where(r => r.QueryId is { } id && queryIds.Contains(id)));
        Assert.Equal(expected, await ReadStatementWaitsAsync(store.Postgres, denseId, start, end, queryIds, ct));
        Assert.Equal(expected, await ReadStatementWaitsAsync(store.Postgres, sparseId, start, end, queryIds, ct));
        return expected;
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

        foreach (var start in MainStarts)
        {
            foreach (var minutes in new[] { 15, 60, 360 })
            {
                var waits = await AssertWaitSamplingAsync(store, DenseId, SparseId, start, start.AddMinutes(minutes), ct);

                /* Series 1 moves at every capture, so every window has a reading for it; the long window holds series 5's reset. */
                Assert.Contains("Lock:relation:1=", waits);
                Assert.Equal(minutes == 360, waits.Contains("!|", StringComparison.Ordinal));
            }
        }
    }

    [Fact]
    public async Task StatementWaits_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        foreach (var start in MainStarts)
        {
            foreach (var minutes in new[] { 15, 60, 360 })
            {
                var waits = await AssertStatementWaitsAsync(store, DenseId, SparseId, start, start.AddMinutes(minutes), MainQueryIds, ct);
                Assert.Contains("Lock:relation:1=", waits);
            }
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
        foreach (var start in MainStarts)
        {
            var answer = await DenseAnswerAsync(store.Connection, DenseId, start, start.AddDays(30), ct);
            var expected = PoisonAnswer(answer);
            Assert.StartsWith("1=", expected, StringComparison.Ordinal);
            Assert.Equal(expected, await ReadPoisonAsync(store.Postgres, DenseId, start, ct));
            Assert.Equal(expected, await ReadPoisonAsync(store.Postgres, SparseId, start, ct));
        }
    }

    /// <summary>The top three statements on Lock / relation by samples, as the poison read lists them: <c>query=samples</c>.</summary>
    private static string PoisonAnswer(IEnumerable<Reading> answer) =>
        string.Join("|", answer
            .Where(r => string.Equals(r.EventType, "Lock", StringComparison.OrdinalIgnoreCase)
                        && string.Equals(r.Event, "relation", StringComparison.OrdinalIgnoreCase)
                        && r.QueryId is > 0)
            .OrderByDescending(r => r.Samples).ThenBy(r => r.QueryId)
            .Take(3)
            .Select(r => $"{r.QueryId}={r.Samples}")) + "|";

    [Fact]
    public async Task ASeriesFirstSeenInsideTheWindow_IsCreditedFromZero_OnBoth()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* Series 3 is born at capture 100 with 20 and holds 20 + 3 x 37 at capture 137: its whole tally is made inside the window. */
        var start = At(StartCapture);
        var end = start.AddMinutes(360);
        var whole = 20 + 3 * (137 - 100);
        Assert.Contains($"LWLock:WALWrite:3={whole}|", await AssertWaitSamplingAsync(store, DenseId, SparseId, start, end, ct));
        Assert.Contains($"LWLock:WALWrite:3={whole}|", await AssertStatementWaitsAsync(store, DenseId, SparseId, start, end, [3], ct));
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
    public async Task AWindowWithNoCapture_ReadsNothingOnEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* The history runs from capture 0 to capture 167. A window after it and a window before it hold no capture, so the window has no first capture and every read answers nothing. */
        foreach (var (start, end) in new[] { (At(Captures + 10), At(Captures + 70)), (At(-70), At(-10)) })
        {
            Assert.Equal("|", await AssertWaitSamplingAsync(store, DenseId, SparseId, start, end, ct));
            Assert.Equal("|", await AssertStatementWaitsAsync(store, DenseId, SparseId, start, end, MainQueryIds, ct));

            var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(store.Postgres, SparseId, start, end, 10_000, ct);
            Assert.Empty(page.Rows);
            Assert.Equal(0L, page.WindowTotalSamples);
        }

        var afterHistory = At(Captures + 10);
        Assert.Equal("|", await ReadPoisonAsync(store.Postgres, DenseId, afterHistory, ct));
        Assert.Equal("|", await ReadPoisonAsync(store.Postgres, SparseId, afterHistory, ct));
    }

    [Fact]
    public async Task AWindowStartingBetweenTwoCaptures_ReadsWhatTheFirstCaptureOnward_Gained_OnBoth()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* The window starts halfway between captures 65 and 66 and ends at capture 74. Its first capture is 66, so series 1 (7 a capture, with a row
           at every capture in both histories) gains the 8 captures from 66 to 74, not the 9 from the capture before the start. */
        var firstCapture = StartCapture + 1;
        var newestCapture = StartCapture + 9;
        var start = At(StartCapture).AddMinutes(2.5);
        var end = At(newestCapture);
        var gain = 7 * (newestCapture - firstCapture);
        foreach (var id in new[] { DenseId, SparseId })
        {
            Assert.Contains($"Lock:relation:1={gain}|", await ReadWaitSamplingAsync(store.Postgres, id, start, end, ct));
            Assert.Equal($"Lock:relation:1={gain}|", await ReadStatementWaitsAsync(store.Postgres, id, start, end, [1], ct));
        }

        /* Every other series is read from its value at capture 66 too. */
        await AssertWaitSamplingAsync(store, DenseId, SparseId, start, end, ct);
        await AssertStatementWaitsAsync(store, DenseId, SparseId, start, end, MainQueryIds, ct);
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
            Assert.Contains("Lock:relation:1=", await AssertWaitSamplingAsync(store, MissedDenseId, MissedSparseId, start, end, ct));
            await AssertStatementWaitsAsync(store, MissedDenseId, MissedSparseId, start, end, [1, 2, 4, 6, 7, 8, 9], ct);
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

        foreach (var start in MainStarts)
        {
            var end = start.AddMinutes(360);

            /* Capture 137 holds 2 + step x ((137 - 100) / pace) against a base of 5000 or more: the whole newest value, flagged, for every series. */
            var waits = await AssertWaitSamplingAsync(store, RestartDenseId, RestartSparseId, start, end, ct);
            Assert.Equal(RestartSeries.Length, waits.Count(c => c == '!'));
            await AssertStatementWaitsAsync(store, RestartDenseId, RestartSparseId, start, end, [11, 12, 13, 14, 15], ct);
        }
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

        /* Every other series gains what the dense rows give it; series 2001 gains what it gained after its first row (7 captures x 3). */
        var answer = (await DenseAnswerAsync(store.Connection, CapDenseId, start, end, ct)).Where(r => r.QueryId != 2001).ToList();
        answer.Add(new Reading("IO", "DataFileRead", 2001, 7 * 3, false));
        Assert.Equal(FormatWaits(answer), dense);
        Assert.Equal(
            await ReadStatementWaitsAsync(store.Postgres, CapDenseId, start, end, [2001, 2002, 1001, 1002, 1003], ct),
            await ReadStatementWaitsAsync(store.Postgres, CapSparseId, start, end, [2001, 2002, 1001, 1002, 1003], ct));
    }

    private sealed record WaitRow(DateTime At, string? EventType, string? Event, long? QueryId, long Count);

    /// <summary>One wait trend point: the capture, the samples gained, the rate, and whether a counter went backwards.</summary>
    private sealed record TrendPoint(DateTime At, long Samples, double? Rate, bool Reset);

    private static async Task<List<WaitRow>> LoadRowsAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT collection_time, event_type, event, query_id, sample_count FROM collect.pg_wait_sampling WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(serverId);
        var rows = new List<WaitRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new WaitRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.GetInt64(4)));
        }

        return rows;
    }

    /// <summary>
    /// The trend of one event over a dense history, computed from the rows alone: each series gains its value less its previous row's (its whole
    /// value at its first row, and when it went backwards), a capture's gain is the sum over the event's series, the event's left edge is the
    /// window's first capture when the event has a row at or before it (else its first row), and the points are the window's captures after the
    /// edge, at 1,000 ms a sample over the 30 s the sampler watched.
    /// </summary>
    private static List<TrendPoint> ExpectedTrend(List<WaitRow> rows, string waitEvent, DateTime start, DateTime end)
    {
        var firstCapture = rows.Where(r => r.At >= start && r.At <= end).Min(r => r.At);
        var ofEvent = rows.Where(r => r.Event == waitEvent && r.At <= end).ToList();
        if (ofEvent.Count == 0)
        {
            return [];
        }

        var edge = ofEvent.Any(r => r.At <= firstCapture) ? firstCapture : ofEvent.Min(r => r.At);
        var gains = new Dictionary<DateTime, (long Samples, bool Reset)>();
        foreach (var series in ofEvent.GroupBy(r => (r.EventType, r.QueryId)))
        {
            long? previous = null;
            foreach (var row in series.OrderBy(r => r.At))
            {
                var reset = previous is { } before && row.Count < before;
                var gain = previous is { } p && row.Count >= p ? row.Count - p : row.Count;
                previous = row.Count;
                gains.TryGetValue(row.At, out var current);
                gains[row.At] = (current.Samples + gain, current.Reset || reset);
            }
        }

        return rows.Select(r => r.At).Where(at => at > edge && at <= end).Distinct().OrderBy(at => at)
            .Select(at =>
            {
                gains.TryGetValue(at, out var g);
                return new TrendPoint(at, g.Samples, g.Samples * 1000.0 / 30.0, g.Reset);
            })
            .ToList();
    }

    private static string? ExpectedDominant(List<WaitRow> rows, DateTime start, DateTime end) =>
        rows.Select(r => r.Event).Where(e => e is not null).Distinct()
            .Select(e => (Event: e!, Total: ExpectedTrend(rows, e!, start, end).Sum(p => p.Samples)))
            .Where(x => x.Total > 0)
            .OrderByDescending(x => x.Total).ThenBy(x => x.Event, StringComparer.Ordinal)
            .Select(x => x.Event)
            .FirstOrDefault();

    private static string FormatTrend(IEnumerable<TrendPoint> points) =>
        string.Join("|", points.Select(p => FormattableString.Invariant(
            $"{p.At:yyyyMMddHHmm}={p.Samples}/{p.Rate?.ToString("F3", CultureInfo.InvariantCulture) ?? "-"}{(p.Reset ? "!" : string.Empty)}"))) + "|";

    private static async Task<List<TrendPoint>> ReadTrendAsync(
        NpgsqlDataSource postgres, int serverId, string waitEvent, DateTime start, DateTime end, CancellationToken ct) =>
        (await DarlingPgTrendReader.GetWaitTrendAsync(postgres, serverId, waitEvent, start, end, ct))
            .Select(p => new TrendPoint(p.CollectionTimeUtc, p.SampleCount, p.EstimatedWaitMsPerSecond, p.CounterReset))
            .ToList();

    /// <summary>The event's trend over the window on both histories, each against the answer computed from the dense rows. Returns that answer.</summary>
    private static async Task<List<TrendPoint>> AssertTrendAsync(
        Store store, int denseId, int sparseId, string waitEvent, DateTime start, DateTime end, CancellationToken ct)
    {
        var expected = ExpectedTrend(await LoadRowsAsync(store.Connection, denseId, ct), waitEvent, start, end);
        Assert.NotEmpty(expected);
        var text = FormatTrend(expected);
        Assert.Equal(text, FormatTrend(await ReadTrendAsync(store.Postgres, denseId, waitEvent, start, end, ct)));
        Assert.Equal(text, FormatTrend(await ReadTrendAsync(store.Postgres, sparseId, waitEvent, start, end, ct)));
        return expected;
    }

    private static string FormatBuckets(IEnumerable<DarlingPgTrendReader.PgWaitTrendPoint> points) =>
        string.Join("|", points.Select(p => FormattableString.Invariant(
            $"{p.CollectionTimeUtc:yyyyMMddHHmm}={p.SampleCount}/{p.EstimatedWaitMsPerSecond?.ToString("F3", CultureInfo.InvariantCulture) ?? "-"}/{p.PeakEstimatedWaitMsPerSecond?.ToString("F3", CultureInfo.InvariantCulture) ?? "-"}/{p.Intervals}/{p.CounterResets}"))) + "|";

    private static string FormatCell(object value) => value switch
    {
        DBNull => "-",
        double d => d.ToString("F4", CultureInfo.InvariantCulture),
        decimal m => m.ToString("F4", CultureInfo.InvariantCulture),
        float f => f.ToString("F4", CultureInfo.InvariantCulture),
        DateTime t => t.ToString("yyyyMMddHHmmss", CultureInfo.InvariantCulture),
        _ => Convert.ToString(value, CultureInfo.InvariantCulture) ?? "-",
    };

    /// <summary>Every row of the statement's answer as text, the cells comma-joined; the rows sorted when the statement's own order may tie.</summary>
    private static async Task<string> ReadRowsAsync(NpgsqlCommand command, bool sort, CancellationToken ct)
    {
        var rows = new List<string>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add(string.Join(",", Enumerable.Range(0, reader.FieldCount).Select(i => FormatCell(reader.GetValue(i)))));
            }
        }

        if (sort)
        {
            rows.Sort(StringComparer.Ordinal);
        }

        return string.Join("|", rows) + "|";
    }

    private static NpgsqlCommand WindowCommand(NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, bool withClock)
    {
        var command = postgres.CreateCommand(sql);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        if (withClock)
        {
            /* $4 the offset transition (none inside the window), $5 and $6 the offsets before and after it: the target's clock is UTC. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(new DateTime(2000, 1, 1), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(0);
            command.Parameters.AddWithValue(0);
        }

        return command;
    }

    /// <summary>The analysis facts' sampled read: the window's per-event gains (events that gained), and the header columns the rows share.</summary>
    private static async Task<string> ReadFactsAsync(NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = WindowCommand(postgres, PgTargetFactCollector.PgWaitSamplingSql, serverId, start, end, withClock: false);
        var header = "-";
        var events = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            header = string.Join(",", Enumerable.Range(7, 5).Select(i => FormatCell(reader.GetValue(i))));
            if (!reader.IsDBNull(0) && Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture) > 0)
            {
                events.Add(string.Join(",", Enumerable.Range(0, 7).Select(i => FormatCell(reader.GetValue(i)))));
            }
        }

        events.Sort(StringComparer.Ordinal);
        return header + "#" + string.Join("|", events);
    }

    [Fact]
    public async Task WaitTrend_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* Series 1, 7, 8 and 9 make up Lock:relation, and series 1 moves at every capture, so the event has a point at every capture on both histories. */
        foreach (var start in MainStarts)
        {
            foreach (var minutes in new[] { 60, 360 })
            {
                var expected = await AssertTrendAsync(store, DenseId, SparseId, "relation", start, start.AddMinutes(minutes), ct);
                Assert.All(expected, p => Assert.True(p.Samples >= 7));
            }
        }

        /* Series 4 moves every third capture and series 2 at three captures in the day: the points between are captures where the event gained nothing,
           present on the sparse history although it holds no row of the event there. */
        foreach (var waitEvent in new[] { "ClientRead", "DataFileRead" })
        {
            var expected = await AssertTrendAsync(store, DenseId, SparseId, waitEvent, At(StartCapture), At(StartCapture + 60), ct);
            Assert.Contains(expected, p => p.Samples == 0);
            Assert.Contains(expected, p => p.Samples > 0);
        }
    }

    [Fact]
    public async Task WaitTrend_ASeriesBornAndAnotherRestarting_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* WALWrite is series 3 (born at capture 100 with 20) and series 5, which falls from 840 to 4 at capture 110. The window holds both: the birth
           is credited from zero, the fall is one series' reset and costs its new value, and the capture's gain is the two series' gains added. */
        var expected = await AssertTrendAsync(store, DenseId, SparseId, "WALWrite", At(85), At(135), ct);
        Assert.Equal(7, expected.Single(p => p.At == At(110)).Samples);
        Assert.Equal(30, expected.Single(p => p.At == At(100)).Samples);
        Assert.Equal(new[] { At(110) }, expected.Where(p => p.Reset).Select(p => p.At).ToArray());
    }

    [Fact]
    public async Task ACaptureWhereAHeavySeriesSatOut_IsNotReadAsAReset()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        /* Series 5 holds about 850 and moves at the even captures; series 3 holds about 30 and moves at every one. The sparse history has no row of
           series 5 at an odd capture, so the capture's rows total about 30 against about 880 at the capture before it. That is no reset: the event
           gained 3 at an odd capture and 13 at an even one. */
        var start = At(101);
        var end = At(109);
        var sparse = await ReadTrendAsync(store.Postgres, SparseId, "WALWrite", start, end, ct);
        Assert.Equal(8, sparse.Count);
        Assert.DoesNotContain(sparse, p => p.Reset);
        Assert.Equal(
            Enumerable.Range(102, 8).Select(capture => capture % 2 == 0 ? 13L : 3L).ToArray(),
            sparse.Select(p => p.Samples).ToArray());
        Assert.Equal(FormatTrend(sparse), FormatTrend(await ReadTrendAsync(store.Postgres, DenseId, "WALWrite", start, end, ct)));
    }

    [Fact]
    public async Task WaitTrendBucketed_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);
        var rows = await LoadRowsAsync(store.Connection, DenseId, ct);

        foreach (var start in MainStarts)
        {
            var end = start.AddMinutes(360);
            foreach (var waitEvent in new[] { "relation", "ClientRead", "DataFileRead", "WALWrite" })
            {
                var points = ExpectedTrend(rows, waitEvent, start, end);
                foreach (var width in new[] { 15, 60 })
                {
                    var dense = await DarlingPgTrendReader.GetWaitTrendBucketsAsync(
                        store.Postgres, DenseId, waitEvent, start, end, width, DarlingPgTrendReader.PgWaitTrendArm.Sampled, ct);
                    var sparse = await DarlingPgTrendReader.GetWaitTrendBucketsAsync(
                        store.Postgres, SparseId, waitEvent, start, end, width, DarlingPgTrendReader.PgWaitTrendArm.Sampled, ct);
                    Assert.Equal(FormatBuckets(dense), FormatBuckets(sparse));

                    /* Every capture after the edge is an interval of a bucket, whether or not the event moved in it, and no sample is lost or added. */
                    Assert.Equal(points.Count, sparse.Sum(b => b.Intervals));
                    Assert.Equal(points.Sum(p => p.Samples), sparse.Sum(b => b.SampleCount));
                    Assert.Equal(points.Count(p => p.Reset), sparse.Sum(b => b.CounterResets));
                }
            }
        }
    }

    [Fact]
    public async Task DominantWaitEvent_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);
        var rows = await LoadRowsAsync(store.Connection, DenseId, ct);

        var windows = MainStarts
            .SelectMany(start => new[] { 15, 60, 360 }.Select(minutes => (Start: start, End: start.AddMinutes(minutes))))
            .Append((At(102), At(105)))
            .ToList();
        foreach (var (start, end) in windows)
        {
            var expected = ExpectedDominant(rows, start, end);
            Assert.Equal(expected, await DarlingPgTrendReader.GetDominantWaitEventAsync(store.Postgres, DenseId, start, end, ct));
            Assert.Equal(expected, await DarlingPgTrendReader.GetDominantWaitEventAsync(store.Postgres, SparseId, start, end, ct));
        }

        /* Over captures 103 to 105 Lock:relation gains 24 and WALWrite 19; series 5 sitting out the odd capture is not a gain of its tally. */
        Assert.Equal("relation", ExpectedDominant(rows, At(102), At(105)));
    }

    [Fact]
    public async Task SampledFacts_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        foreach (var start in MainStarts)
        {
            foreach (var minutes in new[] { 15, 60, 360 })
            {
                var end = start.AddMinutes(minutes);
                var dense = await ReadFactsAsync(store.Postgres, DenseId, start, end, ct);
                Assert.Equal(dense, await ReadFactsAsync(store.Postgres, SparseId, start, end, ct));
                Assert.Contains("lock,relation,", dense, StringComparison.Ordinal);
            }
        }

        /* Captures 66 to 68 at 7 a capture on series 1, in the other series nothing moves: 21 samples at 1,000 ms. */
        var facts = await ReadFactsAsync(store.Postgres, SparseId, At(StartCapture), At(StartCapture).AddMinutes(15), ct);
        Assert.Contains("lock,relation,21,21000,1000,1,0", facts, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SampledAnomalyReads_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        foreach (var start in MainStarts)
        {
            foreach (var minutes in new[] { 15, 60, 360 })
            {
                var end = start.AddMinutes(minutes);
                foreach (var (sql, withClock, sort) in new[]
                {
                    (PgTargetAnomalyDetector.SampledWaitRateWindowSql, false, false),
                    (PgTargetAnomalyDetector.SampledWaitRateTileWindowSql, true, false),
                    (PgTargetAnomalyDetector.SampledWaitContribWindowSql, false, true),
                })
                {
                    await using var denseCommand = WindowCommand(store.Postgres, sql, DenseId, start, end, withClock);
                    await using var sparseCommand = WindowCommand(store.Postgres, sql, SparseId, start, end, withClock);
                    var dense = await ReadRowsAsync(denseCommand, sort, ct);
                    Assert.NotEqual("|", dense);
                    Assert.Equal(dense, await ReadRowsAsync(sparseCommand, sort, ct));
                }
            }
        }
    }

    [Fact]
    public async Task SampledBaselineRead_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedMainPairAsync(store, ct);

        var sql = PgTargetBaselineProvider.GetPgTargetBaselineQuery(MetricNames.PgSampledWaitMsPerSec);
        Assert.NotNull(sql);
        foreach (var start in MainStarts)
        {
            var end = start.AddMinutes(600);
            await using var denseCommand = WindowCommand(store.Postgres, sql!, DenseId, start, end, withClock: true);
            await using var sparseCommand = WindowCommand(store.Postgres, sql!, SparseId, start, end, withClock: true);
            Assert.Equal(await ReadRowsAsync(denseCommand, sort: true, ct), await ReadRowsAsync(sparseCommand, sort: true, ct));
        }
    }

    [Fact]
    public async Task AWindowStartingAfterAMissedCapture_TrendAndFacts_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedDenseAsync(store.Connection, MissedDenseId, "sparse-missed-dense", MainSeries, ct, skipFrom: 72, skipTo: 72);
        await SeedSparseFromAsync(store.Connection, MissedDenseId, MissedSparseId, "sparse-missed-sparse", ct);

        var start = At(72).AddMinutes(1);
        foreach (var minutes in new[] { 60, 360 })
        {
            var end = start.AddMinutes(minutes);
            await AssertTrendAsync(store, MissedDenseId, MissedSparseId, "relation", start, end, ct);
            await AssertTrendAsync(store, MissedDenseId, MissedSparseId, "ClientRead", start, end, ct);
            Assert.Equal(
                await ReadFactsAsync(store.Postgres, MissedDenseId, start, end, ct),
                await ReadFactsAsync(store.Postgres, MissedSparseId, start, end, ct));
        }
    }

    [Fact]
    public async Task EverySeriesRestartingAtOneCapture_TrendAndFacts_SparseEqualsDense()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);
        await SeedDenseAsync(store.Connection, RestartDenseId, "sparse-restart-dense", RestartSeries, ct, restartAt: 100);
        await SeedSparseFromAsync(store.Connection, RestartDenseId, RestartSparseId, "sparse-restart-sparse", ct);

        foreach (var start in MainStarts)
        {
            var end = start.AddMinutes(360);

            /* Series 11 (Lock:relation) moves at every capture and series 13 (WALWrite) every third: each falls from 5000 or more to 2 at capture 100. */
            var relation = await AssertTrendAsync(store, RestartDenseId, RestartSparseId, "relation", start, end, ct);
            Assert.Equal(new[] { At(100) }, relation.Where(p => p.Reset).Select(p => p.At).ToArray());
            var walWrite = await AssertTrendAsync(store, RestartDenseId, RestartSparseId, "WALWrite", start, end, ct);
            Assert.Equal(new[] { At(100) }, walWrite.Where(p => p.Reset).Select(p => p.At).ToArray());
            Assert.Equal(
                await ReadFactsAsync(store.Postgres, RestartDenseId, start, end, ct),
                await ReadFactsAsync(store.Postgres, RestartSparseId, start, end, ct));
            Assert.Equal(
                await DarlingPgTrendReader.GetDominantWaitEventAsync(store.Postgres, RestartDenseId, start, end, ct),
                await DarlingPgTrendReader.GetDominantWaitEventAsync(store.Postgres, RestartSparseId, start, end, ct));
        }
    }

    /// <summary>One stored row: the capture's minute past 10:00 (see <see cref="Morning"/>), the series and its cumulative tally.</summary>
    private sealed record StoredRow(int Minute, string EventType, string Event, long QueryId, long Count);

    private static readonly DateTime TenOClock = new(2026, 3, 5, 10, 0, 0, DateTimeKind.Unspecified);

    private static DateTime Morning(int minute) => TenOClock.AddMinutes(minute);

    private static async Task SeedRowsAsync(
        NpgsqlConnection connection, int serverId, string serverName, IEnumerable<StoredRow> rows, int? sampledMs, int periodMs, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
        var collectionId = NextIdBase();
        foreach (var row in rows)
        {
            await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, $10)", connection);
            insert.Parameters.AddWithValue(collectionId++);
            insert.Parameters.AddWithValue(Morning(row.Minute));
            insert.Parameters.AddWithValue(serverId);
            insert.Parameters.AddWithValue(serverName);
            insert.Parameters.AddWithValue(row.EventType);
            insert.Parameters.AddWithValue(row.Event);
            insert.Parameters.AddWithValue(row.QueryId);
            insert.Parameters.AddWithValue(row.Count);
            insert.Parameters.AddWithValue(periodMs);
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)sampledMs ?? DBNull.Value });
            await insert.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// The data starts at a sampler capture that is not a full one (the hours before it are gone), so it holds only the series that moved. A series
    /// that sat flat is first written at the next full capture, at a tally built up before the data starts, and that is not a count made inside the
    /// window: every read leaves it out. Statement 1's Lock:relation moves 10 a capture from 10:05 and is flat at the full capture at 10:40, where
    /// statement 2's Lock:relation (3,000) and statement 7's IO:DataFileRead (86,400) are written for the first time.
    /// </summary>
    [Fact]
    public async Task AWindowStartingAtTheOldestSamplerCapture_ReadsAFlatSeriesFirstWrittenInAFullCapture_AsNoGain_OnEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        var moving = new[] { 120L, 130, 140, 150, 160, 170, 180, 180, 190, 200, 210 };
        var rows = moving.Select((count, i) => new StoredRow(5 + 5 * i, "Lock", "relation", 1, count)).ToList();
        rows.Add(new StoredRow(40, "Lock", "relation", 2, 3_000));
        rows.Add(new StoredRow(40, "IO", "DataFileRead", 7, 86_400));
        await SeedRowsAsync(store.Connection, OldestSamplerId, "sparse-oldest-sampler", rows, sampledMs: 30_000, periodMs: 1000, ct);

        var start = Morning(0);
        var end = Morning(60);

        /* The window and statement reads: statement 1 gained 90 (120 to 210) and the two flat series nothing. */
        Assert.Equal("Lock:relation:1=90|", await ReadWaitSamplingAsync(store.Postgres, OldestSamplerId, start, end, ct));
        Assert.Equal("Lock:relation:1=90|", await ReadStatementWaitsAsync(store.Postgres, OldestSamplerId, start, end, [1, 2, 7], ct));
        Assert.Equal("1=90|", await ReadPoisonAsync(store.Postgres, OldestSamplerId, start, ct));

        /* The trend of the event the flat series shares with statement 1: 10 a capture, and the full capture at 10:40 gained nothing. */
        var gains = new[] { 10L, 10, 10, 10, 10, 10, 0, 10, 10, 10 };
        var expectedTrend = gains.Select((gain, i) => new TrendPoint(Morning(10 + 5 * i), gain, gain * 1000.0 / 30.0, false));
        Assert.Equal(FormatTrend(expectedTrend), FormatTrend(await ReadTrendAsync(store.Postgres, OldestSamplerId, "relation", start, end, ct)));

        /* The analysis reads: no capture's rate exceeds 10 samples x 1,000 ms over 30 s, and the window holds 90 samples. */
        await using (var rate = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitRateWindowSql, OldestSamplerId, start, end, withClock: false))
        await using (var reader = await rate.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(1000.0 / 3.0, Convert.ToDouble(reader.GetValue(0)), precision: 3);
            Assert.Equal(90_000.0, Convert.ToDouble(reader.GetValue(2)), precision: 3);
        }

        var tileTotal = 0.0;
        await using (var tile = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitRateTileWindowSql, OldestSamplerId, start, end, withClock: true))
        await using (var reader = await tile.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                tileTotal += reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
            }
        }

        Assert.Equal(90_000.0, tileTotal, precision: 3);

        var contributors = new Dictionary<string, double>();
        await using (var contribution = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitContribWindowSql, OldestSamplerId, start, end, withClock: false))
        await using (var reader = await contribution.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                contributors[reader.GetString(0) + ":" + reader.GetString(1)] = Convert.ToDouble(reader.GetValue(2));
            }
        }

        Assert.Equal(90_000.0, contributors["Lock:relation"], precision: 3);
        Assert.Equal(0.0, contributors.GetValueOrDefault("IO:DataFileRead"), precision: 3);

        /* The analysis facts list only the event that gained. */
        var facts = await ReadFactsAsync(store.Postgres, OldestSamplerId, start, end, ct);
        Assert.Contains("lock,relation,90,90000,1000,1,0", facts, StringComparison.Ordinal);
        Assert.DoesNotContain("datafileread", facts, StringComparison.Ordinal);
    }

    /// <summary>
    /// The extension arm writes every series at every capture (sampled_ms NULL), so a series absent from the window's first capture did not exist yet:
    /// its first reading is a count made inside the window and is credited from 0.
    /// </summary>
    [Fact]
    public async Task AnExtensionArmHistoryStartingAtTheWindow_CountsASeriesFirstSeenLater_FromZero()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        var rows = new List<StoredRow>
        {
            new(5, "Lock", "relation", 1, 100), new(10, "Lock", "relation", 1, 110), new(15, "Lock", "relation", 1, 120),
            new(10, "IO", "DataFileRead", 7, 40), new(15, "IO", "DataFileRead", 7, 55),
        };
        await SeedRowsAsync(store.Connection, OldestExtensionId, "sparse-oldest-extension", rows, sampledMs: null, periodMs: 10, ct);

        var start = Morning(0);
        var end = Morning(60);

        Assert.Equal("IO:DataFileRead:7=55|Lock:relation:1=20|", await ReadWaitSamplingAsync(store.Postgres, OldestExtensionId, start, end, ct));
        Assert.Equal("IO:DataFileRead:7=55|", await ReadStatementWaitsAsync(store.Postgres, OldestExtensionId, start, end, [7], ct));
        Assert.Contains("io,datafileread,55,550,10,", await ReadFactsAsync(store.Postgres, OldestExtensionId, start, end, ct), StringComparison.Ordinal);
    }

    /// <summary>
    /// A history for the stale-base tests. Series X (Lock:relation, statement 1) reads 1,000 at 10:00, has no row from 10:05 to 11:10 and returns at
    /// 11:15 with 1,400, then 1,420, 1,440 and 1,450 at 11:30. Captures are five minutes apart from 10:00 to 11:30 and each holds 500 keys: statements 2 to
    /// 500 sit flat at every capture and statement 501 stands in for X from 10:05 to 11:10. With <paramref name="standInPresent"/> false statement 501 is
    /// not written, so the captures without X hold 499 keys. The window's first capture is 11:00.
    /// </summary>
    private static async Task SeedStaleBaseAsync(
        Store store, int serverId, string serverName, bool standInPresent, int? sampledMs, int periodMs, CancellationToken ct)
    {
        var rows = new List<StoredRow>
        {
            new(0, "Lock", "relation", 1, 1_000), new(75, "Lock", "relation", 1, 1_400), new(80, "Lock", "relation", 1, 1_420),
            new(85, "Lock", "relation", 1, 1_440), new(90, "Lock", "relation", 1, 1_450),
        };
        if (standInPresent)
        {
            rows.AddRange(Enumerable.Range(1, 14).Select(i => new StoredRow(5 * i, "Lock", "relation", 501, 777)));
        }

        await SeedRowsAsync(store.Connection, serverId, serverName, rows, sampledMs, periodMs, ct);

        await using var flat = new NpgsqlCommand(@"
INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
SELECT $1 + row_number() OVER (), $2::timestamp + make_interval(mins => c.minute), $3, $4, 'Lock', 'relation', q.id, 100 + q.id, $5, 1, $6
FROM generate_series(0, 90, 5) AS c(minute)
CROSS JOIN generate_series(2, 500) AS q(id)", store.Connection);
        flat.Parameters.AddWithValue(NextIdBase());
        flat.Parameters.AddWithValue(TenOClock);
        flat.Parameters.AddWithValue(serverId);
        flat.Parameters.AddWithValue(serverName);
        flat.Parameters.AddWithValue(periodMs);
        flat.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)sampledMs ?? DBNull.Value });
        await flat.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Every read that shares the starting-reading and previous-reading definitions, over the window 11:00 to 11:30 of a <see cref="SeedStaleBaseAsync"/>
    /// history: the page, statement waits, poison, the trend, the rate, total, tile and contributor reads and the facts. <paramref name="gain"/> is what
    /// series X gained in the window, <paramref name="biggestCapture"/> its largest gain at one capture, <paramref name="peakRate"/> the largest rate of
    /// a capture in ms per second.
    /// </summary>
    private static async Task AssertStaleBaseReadsAsync(
        Store store, int serverId, long gain, long biggestCapture, double peakRate, int periodMs, CancellationToken ct)
    {
        var start = Morning(60);
        var end = Morning(90);
        var expected = $"Lock:relation:1={gain}|";

        Assert.Equal(expected, await ReadWaitSamplingAsync(store.Postgres, serverId, start, end, ct));
        Assert.Equal(expected, await ReadStatementWaitsAsync(store.Postgres, serverId, start, end, [1], ct));
        Assert.Equal($"1={gain}|", await ReadPoisonAsync(store.Postgres, serverId, start, ct));

        var points = await ReadTrendAsync(store.Postgres, serverId, "relation", start, end, ct);
        Assert.Equal(gain, points.Sum(p => p.Samples));
        Assert.Equal(biggestCapture, points.Max(p => p.Samples));

        var totalMs = gain * periodMs;
        await using (var rate = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitRateWindowSql, serverId, start, end, withClock: false))
        await using (var reader = await rate.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(peakRate, Convert.ToDouble(reader.GetValue(0)), precision: 3);
            Assert.Equal((double)totalMs, Convert.ToDouble(reader.GetValue(2)), precision: 3);
        }

        var tileTotal = 0.0;
        await using (var tile = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitRateTileWindowSql, serverId, start, end, withClock: true))
        await using (var reader = await tile.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                tileTotal += reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
            }
        }

        Assert.Equal((double)totalMs, tileTotal, precision: 3);

        var contributors = new Dictionary<string, double>();
        await using (var contribution = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitContribWindowSql, serverId, start, end, withClock: false))
        await using (var reader = await contribution.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                contributors[reader.GetString(0) + ":" + reader.GetString(1)] = Convert.ToDouble(reader.GetValue(2));
            }
        }

        Assert.Equal((double)totalMs, contributors["Lock:relation"], precision: 3);
        Assert.Contains($"lock,relation,{gain},{totalMs},{periodMs},", await ReadFactsAsync(store.Postgres, serverId, start, end, ct), StringComparison.Ordinal);
    }

    /// <summary>
    /// The extension arm writes every key it has at every capture, up to 500, so a series with no row at the window's first capture was not in the profile
    /// then and a row from before that capture is stale. At 500 keys the capture may have cut the series, so it is differenced from its first row after
    /// the capture (1,450 less 1,400). Below 500 keys it was new and is counted from 0 (1,450).
    /// </summary>
    [Fact]
    public async Task AnExtensionArmFirstCapture_TakesItsBaseAtThatCaptureOnly_OnEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        await SeedStaleBaseAsync(store, StaleCapId, "stale-base-at-the-cap", standInPresent: true, sampledMs: null, periodMs: 10, ct);
        await SeedStaleBaseAsync(store, StaleUnderCapId, "stale-base-under-the-cap", standInPresent: false, sampledMs: null, periodMs: 10, ct);

        await AssertStaleBaseReadsAsync(store, StaleCapId, gain: 50, biggestCapture: 20, peakRate: 20 * 10 / 300.0, periodMs: 10, ct);
        await AssertStaleBaseReadsAsync(store, StaleUnderCapId, gain: 1_450, biggestCapture: 1_400, peakRate: 1_400 * 10 / 300.0, periodMs: 10, ct);
    }

    /// <summary>
    /// The same history written by the sampler arm: it writes a series only when it moved, so the capture that holds 500 keys says nothing about X and
    /// X's newest row in the lookback (1,000 at 10:00) is its base.
    /// </summary>
    [Fact]
    public async Task ASamplerFirstCapture_StillTakesItsBaseFromTheLookbackRow_OnEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        await SeedStaleBaseAsync(store, StaleSamplerId, "stale-base-sampler", standInPresent: true, sampledMs: 30_000, periodMs: 1000, ct);

        await AssertStaleBaseReadsAsync(store, StaleSamplerId, gain: 450, biggestCapture: 400, peakRate: 400 * 1000 / 30.0, periodMs: 1000, ct);
    }

    /// <summary>
    /// A history for the born-late tests: captures five minutes apart from 10:05 (the data's first capture K1) to 13:55. Series 1 (Lock:relation) moves 10
    /// at every capture, from 100 to 560. Series 2 first has a row at 10:35 (K1 plus 30 minutes) with 300, reads 320 from 11:40 and 340 at 13:55. Series 3
    /// first has a row at 12:10 (K1 plus 125 minutes) with 300, reads 320 from 13:20 and 340 at 13:55. <paramref name="dense"/> writes every series at
    /// every capture it exists in; otherwise a series is written when it moved, at its first appearance and in the hourly full captures at 11:05, 12:05
    /// and 13:05 (K1 holds series 1 only).
    /// </summary>
    private static List<StoredRow> BornLateRows(bool dense)
    {
        var rows = new List<StoredRow>();
        for (var minute = 5; minute <= 235; minute += 5)
        {
            rows.Add(new StoredRow(minute, "Lock", "relation", 1, 100 + (10L * ((minute - 5) / 5))));
            if (minute >= 35 && (dense || minute is 35 or 65 or 100 or 125 or 185 or 235))
            {
                rows.Add(new StoredRow(minute, "Lock", "relation", 2, minute < 100 ? 300 : minute < 235 ? 320 : 340));
            }

            if (minute >= 130 && (dense || minute is 130 or 185 or 200 or 235))
            {
                rows.Add(new StoredRow(minute, "Lock", "relation", 3, minute < 200 ? 300 : minute < 235 ? 320 : 340));
            }
        }

        return rows;
    }

    /// <summary>
    /// Every read that shares the starting-reading and previous-reading definitions, over the window 10:00 to 14:00 of a <see cref="BornLateRows"/>
    /// history: the page, statement waits, poison, the trend, the rate, total, tile and contributor reads and the facts. Series 1 gains 460 and
    /// series 2 gains 40, and <paramref name="seriesThreeGain"/> is what series 3 gained. <paramref name="biggestCapture"/> is the most samples one
    /// capture gained, when the history makes that known.
    /// </summary>
    private static async Task AssertBornLateReadsAsync(
        Store store, int serverId, long seriesThreeGain, long? biggestCapture, CancellationToken ct)
    {
        var start = Morning(0);
        var end = Morning(240);
        var total = 460 + 40 + seriesThreeGain;
        var totalMs = total * 1000;
        var expected = $"Lock:relation:1=460|Lock:relation:2=40|Lock:relation:3={seriesThreeGain}|";

        Assert.Equal(expected, await ReadWaitSamplingAsync(store.Postgres, serverId, start, end, ct));
        Assert.Equal(expected, await ReadStatementWaitsAsync(store.Postgres, serverId, start, end, [1, 2, 3], ct));

        (int Id, long Samples)[] statements = [(1, 460), (2, 40), (3, seriesThreeGain)];
        var poison = string.Join("|", statements.OrderByDescending(s => s.Samples).ThenBy(s => s.Id).Select(s => $"{s.Id}={s.Samples}")) + "|";
        Assert.Equal(poison, await ReadPoisonAsync(store.Postgres, serverId, start, ct));

        var points = await ReadTrendAsync(store.Postgres, serverId, "relation", start, end, ct);
        Assert.Equal(total, points.Sum(p => p.Samples));
        if (biggestCapture is { } biggest)
        {
            Assert.Equal(biggest, points.Max(p => p.Samples));
        }

        await using (var rate = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitRateWindowSql, serverId, start, end, withClock: false))
        await using (var reader = await rate.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            if (biggestCapture is { } peak)
            {
                Assert.Equal(peak * 1000 / 30.0, Convert.ToDouble(reader.GetValue(0)), precision: 3);
            }

            Assert.Equal((double)totalMs, Convert.ToDouble(reader.GetValue(2)), precision: 3);
        }

        var tileTotal = 0.0;
        await using (var tile = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitRateTileWindowSql, serverId, start, end, withClock: true))
        await using (var reader = await tile.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                tileTotal += reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
            }
        }

        Assert.Equal((double)totalMs, tileTotal, precision: 3);

        var contributors = new Dictionary<string, double>();
        await using (var contribution = WindowCommand(store.Postgres, PgTargetAnomalyDetector.SampledWaitContribWindowSql, serverId, start, end, withClock: false))
        await using (var reader = await contribution.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                contributors[reader.GetString(0) + ":" + reader.GetString(1)] = Convert.ToDouble(reader.GetValue(2));
            }
        }

        Assert.Equal((double)totalMs, contributors["Lock:relation"], precision: 3);
        Assert.Contains($"lock,relation,{total},{totalMs},1000,", await ReadFactsAsync(store.Postgres, serverId, start, end, ct), StringComparison.Ordinal);
    }

    /// <summary>
    /// The data starts at a sampler capture that is not a full one, and the two hours after it are covered by captures five minutes apart and hold few
    /// keys, so a full capture lies in them. A series first written 30 minutes after the first capture may have been in the tally there and not moved,
    /// so its first row is its base (340 less 300). A series first written 125 minutes after it was in no full capture, so it is new and reads from 0
    /// (340), the same as a history that wrote it at 0 in the first capture. Every read that shares the definitions agrees, and so does the baseline read.
    /// </summary>
    [Fact]
    public async Task ASeriesFirstWrittenAfterTheFirstTwoHoursOfSamplerHistory_ReadsFromZero_OnEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        await SeedRowsAsync(store.Connection, BornLateId, "born-late-sampler", BornLateRows(dense: false), sampledMs: 30_000, periodMs: 1000, ct);
        var writtenAtZero = BornLateRows(dense: false);
        writtenAtZero.Add(new StoredRow(5, "Lock", "relation", 3, 0));
        await SeedRowsAsync(store.Connection, BornLateZeroId, "born-late-written-at-zero", writtenAtZero, sampledMs: 30_000, periodMs: 1000, ct);

        /* The capture at 12:10 gains 300 for series 3 and 10 for series 1. */
        await AssertBornLateReadsAsync(store, BornLateId, seriesThreeGain: 340, biggestCapture: 310, ct);
        await AssertBornLateReadsAsync(store, BornLateZeroId, seriesThreeGain: 340, biggestCapture: 310, ct);

        var baseline = PgTargetBaselineProvider.GetPgTargetBaselineQuery(MetricNames.PgSampledWaitMsPerSec);
        Assert.NotNull(baseline);
        await using var late = WindowCommand(store.Postgres, baseline!, BornLateId, Morning(0), Morning(240), withClock: true);
        await using var zero = WindowCommand(store.Postgres, baseline!, BornLateZeroId, Morning(0), Morning(240), withClock: true);
        var lateRows = await ReadRowsAsync(late, sort: true, ct);
        Assert.NotEqual("|", lateRows);
        Assert.Equal(lateRows, await ReadRowsAsync(zero, sort: true, ct));
    }

    /// <summary>The same history with no capture from 10:45 to 11:35, a gap of 60 minutes between two captures in the first two hours: they are not
    /// covered, a full capture may not lie in them, and a series first written after them keeps its first row as its base (340 less 300).</summary>
    [Fact]
    public async Task AGapInTheFirstTwoHoursOfSamplerHistory_ReadsALaterSeriesFromItsFirstRow_OnEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        var rows = BornLateRows(dense: false).Where(r => r.Minute is < 45 or > 95).ToList();
        await SeedRowsAsync(store.Connection, BornLateGapId, "born-late-with-a-gap", rows, sampledMs: 30_000, periodMs: 1000, ct);

        await AssertBornLateReadsAsync(store, BornLateGapId, seriesThreeGain: 40, biggestCapture: null, ct);
    }

    /// <summary>The same history with one capture of 500 keys at 10:50: it may have cut series, so no full capture is known to hold every series and a
    /// series first written after the first two hours keeps its first row as its base (340 less 300).</summary>
    [Fact]
    public async Task ACaptureAtTheKeyCapInTheFirstTwoHoursOfSamplerHistory_ReadsALaterSeriesFromItsFirstRow_OnEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        var rows = BornLateRows(dense: false);
        rows.AddRange(Enumerable.Range(0, 499).Select(i => new StoredRow(50, "Lock", "tuple", 1_000 + i, 5)));
        await SeedRowsAsync(store.Connection, BornLateCapId, "born-late-with-a-full-key-capture", rows, sampledMs: 30_000, periodMs: 1000, ct);

        await AssertBornLateReadsAsync(store, BornLateCapId, seriesThreeGain: 40, biggestCapture: null, ct);
    }

    /// <summary>
    /// The extension arm writes every series at every capture it exists in, so a series absent from the first capture and written 125 minutes after it
    /// was new and reads from 0 (340): the same answer the sampler history gives it.
    /// </summary>
    [Fact]
    public async Task ASeriesFirstWrittenAfterTheFirstTwoHoursOfDenseHistory_ReadsFromZero_AsItDoesInSamplerHistory()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenStoreAsync(ct);

        await SeedRowsAsync(store.Connection, BornLateDenseId, "born-late-dense", BornLateRows(dense: true), sampledMs: null, periodMs: 1000, ct);

        var start = Morning(0);
        var end = Morning(240);
        Assert.Contains("Lock:relation:3=340|", await ReadWaitSamplingAsync(store.Postgres, BornLateDenseId, start, end, ct), StringComparison.Ordinal);
        Assert.Equal("Lock:relation:3=340|", await ReadStatementWaitsAsync(store.Postgres, BornLateDenseId, start, end, [3], ct));
        Assert.Contains("3=340|", await ReadPoisonAsync(store.Postgres, BornLateDenseId, start, ct), StringComparison.Ordinal);
    }
}
