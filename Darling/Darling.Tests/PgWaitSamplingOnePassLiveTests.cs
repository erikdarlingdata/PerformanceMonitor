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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11776: <c>get_pg_wait_sampling</c> reads the newest and the oldest sample per (event type, event, query id) in one grouped pass.
/// The first test holds what the read must keep (a NULL query id, a counter reset, a series that did not move, a series with no sample
/// after the start edge, the generic Extension wait ranked last, the cap). The second bounds the work: a join of two per-key results
/// removes about the square of the key count by join filter, one pass removes none. The third forces the read past its deadline with a
/// held lock and checks the tool answers with a status and the window it tried.
/// </summary>
/* #1776 own-store: every test here boots its own database through ScratchPostgres and works entirely inside it, so it is
   left out of [Collection("live-postgres")] deliberately. */
public sealed class PgWaitSamplingOnePassLiveTests
{
    private const int ServerId = 11776;
    private const string ServerName = "pm11776-wait-sampling";
    private static readonly DateTime Start = new(2026, 3, 5, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private long _nextCollectionId = 1;

    private async Task AddSampleAsync(
        NpgsqlConnection connection, CancellationToken ct, string? eventType, string? eventName, long? queryId,
        DateTime time, long count, int periodMs, int backends, int? sampledMs = null)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)", connection);
        command.Parameters.AddWithValue(_nextCollectionId++);
        command.Parameters.AddWithValue(time);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue((object?)eventType ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)eventName ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)queryId ?? DBNull.Value);
        command.Parameters.AddWithValue(count);
        command.Parameters.AddWithValue(periodMs);
        command.Parameters.AddWithValue(backends);
        command.Parameters.AddWithValue((object?)sampledMs ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private const int SamplerWindowMs = 30_000;

    private Task AddSamplerRowAsync(
        NpgsqlConnection connection, CancellationToken ct, string eventType, string eventName, long queryId, DateTime time, long count, int backends) =>
        AddSampleAsync(connection, ct, eventType, eventName, queryId, time, count, 1_000, backends, SamplerWindowMs);

    /// <summary>One series per case the read must keep, each sample at its own instant so no tie between two samples of one series can
    /// decide which is newest or oldest. The window is (Start, End] for the newest sample and [Start, End] for the oldest.</summary>
    private async Task SeedEdgeCasesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        /* Moves 100 to 160 across the window: delta 60 and the newest sample's period (20) and backends (3). The samples one
           interval before Start and after End are outside the window and decide nothing. */
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(-5), 5, 10, 9);
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, Start, 100, 10, 1);
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(10), 130, 10, 2);
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(20), 160, 20, 3);
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, End.AddMinutes(5), 99_999, 10, 9);

        /* A NULL query id is a series of its own: delta 80. Its first reading is in the window's first collection (#12055: a series first seen LATER starts
           from nothing and counts in full, which PgStatementWaitsDrilldownLiveTests covers). */
        await AddSampleAsync(connection, ct, "Lock", "relation", null, Start, 10, 10, 1);
        await AddSampleAsync(connection, ct, "Lock", "relation", null, Start.AddMinutes(30), 90, 30, 4);

        /* The counter went backwards: the newest value (40) is used whole and the row says it was reset. */
        await AddSampleAsync(connection, ct, "IO", "WALWrite", 2, Start.AddMinutes(5), 1_000, 10, 2);
        await AddSampleAsync(connection, ct, "IO", "WALWrite", 2, Start.AddMinutes(15), 1_500, 10, 3);
        await AddSampleAsync(connection, ct, "IO", "WALWrite", 2, Start.AddMinutes(25), 40, 10, 5);

        /* Did not move: not a wait that happened in the window. */
        await AddSampleAsync(connection, ct, "LWLock", "BufferMapping", 3, Start, 50, 10, 1);
        await AddSampleAsync(connection, ct, "LWLock", "BufferMapping", 3, Start.AddMinutes(40), 50, 10, 1);

        /* Its only sample sits exactly on the start edge: an oldest reading with no sample after the edge to difference it against. */
        await AddSampleAsync(connection, ct, "Client", "ClientRead", 4, Start, 500, 10, 1);

        await AddSampleAsync(connection, ct, "CPU", "Running", 5, Start, 20, 10, 1);
        await AddSampleAsync(connection, ct, "CPU", "Running", 5, Start.AddMinutes(45), 45, 10, 6);

        /* The largest delta in the window, ranked last because it is the generic Extension wait. */
        await AddSampleAsync(connection, ct, "Extension", "Extension", 0, Start.AddMinutes(3), 0, 10, 1);
        await AddSampleAsync(connection, ct, "Extension", "Extension", 0, Start.AddMinutes(50), 10_000, 10, 7);
    }

    [Fact]
    public async Task TheRead_KeepsNullKeysResetsDroppedSeriesTheExtensionRankAndTheCap()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11776 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await SeedEdgeCasesAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var whole = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, ServerId, Start, End, 10, ct);

        /* The window's total is every moved series but the idle Extension wait: 80 + 60 + 40 + 25. */
        Assert.Equal(205, whole.WindowTotalSamples);
        Assert.Equal(5, whole.Rows.Count);

        AssertRow(whole.Rows[0], "Lock", "relation", null, samples: 80, estimatedMs: 2_400, backends: 4, reset: false, Start.AddMinutes(30));
        AssertRow(whole.Rows[1], "IO", "DataFileRead", 1, samples: 60, estimatedMs: 1_200, backends: 3, reset: false, Start.AddMinutes(20));
        AssertRow(whole.Rows[2], "IO", "WALWrite", 2, samples: 40, estimatedMs: 400, backends: 5, reset: true, Start.AddMinutes(25));
        AssertRow(whole.Rows[3], "CPU", "Running", 5, samples: 25, estimatedMs: 250, backends: 6, reset: false, Start.AddMinutes(45));
        AssertRow(whole.Rows[4], "Extension", "Extension", 0, samples: 10_000, estimatedMs: 100_000, backends: 7, reset: false, Start.AddMinutes(50));

        /* The cap cuts the list, ranked by delta with the Extension series after the others, and the window total stays whole. */
        var capped = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, ServerId, Start, End, 3, ct);
        Assert.Equal(205, capped.WindowTotalSamples);
        Assert.Equal(new long?[] { null, 1, 2 }, capped.Rows.Select(r => r.QueryId).ToArray());

        var beforeExtension = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, ServerId, Start, End, 4, ct);
        Assert.DoesNotContain(beforeExtension.Rows, r => r.EventType == "Extension");
    }

    /// <summary>
    /// The table has no unique key, so rows can share a key and a collection time. The newest edge reads ONE of them: its sample
    /// delta, its period and its backend count come from the same row, the one with the largest sample count. The winner sits between
    /// two others in storage order, so a read that resolves the tie by the order the rows arrive in (first or last) picks a loser.
    /// </summary>
    [Fact]
    public async Task RowsOfOneKeyAtOneTime_AnswerFromTheOneRowTheTotalOrderPicks()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11776 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 7, Start, 100, 10, 1);
        /* Three rows at the newest instant: the largest sample count is stored between the other two. */
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 7, Start.AddMinutes(20), 150, 10, 9);
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 7, Start.AddMinutes(20), 160, 20, 3);
        await AddSampleAsync(connection, ct, "IO", "DataFileRead", 7, Start.AddMinutes(20), 155, 15, 5);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, ServerId, Start, End, 10, ct);

        var row = Assert.Single(page.Rows);
        Assert.Equal(60, row.SampleCount);
        Assert.Equal(3, row.BackendCount);
        Assert.Equal(1_200, row.EstimatedWaitMs);
        Assert.Equal(Start.AddMinutes(20), row.CaptureTime);
        Assert.Equal(60, page.WindowTotalSamples);
    }

    private async Task<DarlingPgWaitSamplingReader.PgWaitSamplingPage> ReadSeededWindowAsync(Func<NpgsqlConnection, CancellationToken, Task> seed)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #12245 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await seed(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        return await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, ServerId, Start, End, 10, ct);
    }

    /// <summary>
    /// #12245: a sampler row holds the backends of its own capture, and a series has a row only where it moved or in a full capture, so the
    /// newest row can carry 0 for a series seen by 3 backends earlier in the window. The row reads the peak, and its samples, reset flag and capture
    /// time are the newest row's as before.
    /// </summary>
    [Fact]
    public async Task ASamplerSeriesSeenEarlierAndAbsentFromItsNewestRow_ReadsThePeak()
    {
        var page = await ReadSeededWindowAsync(async (connection, ct) =>
        {
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start, 10, backends: 0);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(10), 20, backends: 3);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(20), 20, backends: 0);
        });

        var row = Assert.Single(page.Rows);
        AssertRow(row, "IO", "DataFileRead", 1, samples: 10, estimatedMs: 10_000, backends: 3, reset: false, Start.AddMinutes(20));
        Assert.Equal(10, page.WindowTotalSamples);
    }

    [Fact]
    public async Task ASamplerSeriesWithRowsOfTwoFiveAndOne_ReadsFive()
    {
        var page = await ReadSeededWindowAsync(async (connection, ct) =>
        {
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start, 100, backends: 0);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(10), 110, backends: 2);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(20), 130, backends: 5);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(30), 140, backends: 1);
        });

        var row = Assert.Single(page.Rows);
        AssertRow(row, "IO", "DataFileRead", 1, samples: 40, estimatedMs: 40_000, backends: 5, reset: false, Start.AddMinutes(30));
    }

    /// <summary>The samples are counted from the window's first capture, so the backends of that capture are not part of the peak.</summary>
    [Fact]
    public async Task ASamplerSeriesWithMoreBackendsInTheFirstCapture_ReadsThePeakOfTheCapturesAfterIt()
    {
        var page = await ReadSeededWindowAsync(async (connection, ct) =>
        {
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(5), 100, backends: 6);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(10), 101, backends: 1);
        });

        var row = Assert.Single(page.Rows);
        AssertRow(row, "IO", "DataFileRead", 1, samples: 1, estimatedMs: 1_000, backends: 1, reset: false, Start.AddMinutes(10));
    }

    /// <summary>
    /// #12269: a series with no row at the window's first capture and no base row is differenced from its first row after it, so that row's samples are not counted
    /// and its 6 backends are not in the peak. Another series holds the first capture, which is a sampler capture.
    /// </summary>
    [Fact]
    public async Task ASamplerSeriesDifferencedFromItsFirstRow_ReadsThePeakOfTheRowsAfterIt()
    {
        var page = await ReadSeededWindowAsync(async (connection, ct) =>
        {
            await AddSamplerRowAsync(connection, ct, "Lock", "relation", 9, Start.AddMinutes(5), 10, backends: 1);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(10), 100, backends: 6);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(15), 101, backends: 2);
        });

        var row = Assert.Single(page.Rows);
        AssertRow(row, "IO", "DataFileRead", 1, samples: 1, estimatedMs: 1_000, backends: 2, reset: false, Start.AddMinutes(15));
    }

    /// <summary>#12269: after a counter reset the samples are the newest reading, everything since the reset, so the 7 backends of a capture before it are not in the peak.</summary>
    [Fact]
    public async Task ASamplerSeriesAfterACounterReset_ReadsThePeakOfTheCapturesSinceIt()
    {
        var page = await ReadSeededWindowAsync(async (connection, ct) =>
        {
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start, 100, backends: 0);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(10), 150, backends: 7);
            await AddSamplerRowAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(20), 20, backends: 3);
        });

        var row = Assert.Single(page.Rows);
        AssertRow(row, "IO", "DataFileRead", 1, samples: 20, estimatedMs: 20_000, backends: 3, reset: true, Start.AddMinutes(20));
    }

    /// <summary>The extension's figure is a running total of the profile, so the newest row is the reading and an older, higher row is not a peak.</summary>
    [Fact]
    public async Task AnExtensionSeries_ReadsItsNewestRowsFigureNotTheHighest()
    {
        var page = await ReadSeededWindowAsync(async (connection, ct) =>
        {
            await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, Start, 100, 10, 1);
            await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(10), 130, 10, 9);
            await AddSampleAsync(connection, ct, "IO", "DataFileRead", 1, Start.AddMinutes(20), 160, 10, 3);
        });

        var row = Assert.Single(page.Rows);
        AssertRow(row, "IO", "DataFileRead", 1, samples: 60, estimatedMs: 600, backends: 3, reset: false, Start.AddMinutes(20));
    }

    /// <summary>
    /// #13412, #13454: the sampler's counts and the extension's are two counters. A range over the switch counts from the newer instrument's first
    /// capture and names the time, for the page, the statement drill-down and the trend. A range before the switch names the instrument that wrote it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARangeOverASwitchOfInstrument_CountsFromTheSwitch_AndNamesTheWriterOfItsRows(bool toExtension)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #13412 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        Task AddAsync(bool extension, string eventName, long queryId, int minute, long count) => extension
            ? AddSampleAsync(connection, ct, "IO", eventName, queryId, Start.AddMinutes(minute), count, 10, 1)
            : AddSamplerRowAsync(connection, ct, "IO", eventName, queryId, Start.AddMinutes(minute), count, 1);

        await AddAsync(!toExtension, "DataFileRead", 1, 0, 1_000);
        await AddAsync(!toExtension, "DataFileRead", 1, 10, 1_300);
        await AddAsync(!toExtension, "WALWrite", 2, 0, 10);
        await AddAsync(!toExtension, "WALWrite", 2, 10, 90);
        /* The switch: a higher count of the same series that is not a gain of 3,700. */
        await AddAsync(toExtension, "DataFileRead", 1, 20, 5_000);
        await AddAsync(toExtension, "DataFileRead", 1, 30, 5_040);
        await AddAsync(toExtension, "DataFileExtend", 3, 30, 7);

        /* What the collector records is the newest arm, which wrote nothing in the range before the switch. */
        await using (var state = new NpgsqlCommand(@"
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, 'pg_wait_sampling', 'instrument', $2, $3)", connection))
        {
            state.Parameters.AddWithValue(ServerId);
            state.Parameters.AddWithValue(toExtension ? PgWaitInstrument.ExtensionSampled : PgWaitInstrument.ServiceSampled);
            state.Parameters.AddWithValue(End);
            await state.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var newer = toExtension ? PgWaitInstrument.ExtensionSampled : PgWaitInstrument.ServiceSampled;
        var older = toExtension ? PgWaitInstrument.ServiceSampled : PgWaitInstrument.ExtensionSampled;

        var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(postgres, ServerId, Start, End, 10, ct);
        Assert.Equal(new[] { ("DataFileRead", 40L), ("DataFileExtend", 7L) }, page.Rows.Select(r => (r.Event!, r.SampleCount)).ToArray());
        Assert.Equal(47, page.WindowTotalSamples);

        var over = await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, ServerId, Start, End, ct);
        Assert.Equal(newer, over!.Instrument);
        Assert.Equal(Start.AddMinutes(20), over.ChangedAtUtc);

        var before = await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, ServerId, Start, Start.AddMinutes(15), ct);
        Assert.Equal(older, before!.Instrument);
        Assert.Null(before.ChangedAtUtc);

        var statements = await DarlingPgWaitSamplingReader.GetStatementWaitsAsync(postgres, ServerId, Start, End, [1, 2, 3], ct);
        Assert.Equal(40, Assert.Single(statements[1]).SampleCount);
        Assert.False(statements.ContainsKey(2));
        Assert.Equal(7, Assert.Single(statements[3]).SampleCount);

        var trend = await DarlingPgTrendReader.GetWaitTrendBucketsAsync(
            postgres, ServerId, "DataFileRead", Start, End, 1, DarlingPgTrendReader.PgWaitTrendArm.Sampled, ct);
        Assert.Equal(40, trend.Sum(p => p.SampleCount));

        /* The Viewer's charts draw without the instrument: its failed read answers null, it does not throw. */
        await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(scratch.ConnectionString);
        Assert.Equal(Start.AddMinutes(20), (await viewer.GetPgWaitInstrumentAsync(ServerId, Start, End, ct))!.ChangedAtUtc);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.collector_state RENAME TO collector_state_away");
        Assert.Null(await viewer.GetPgWaitInstrumentAsync(ServerId, Start, End, ct));
    }

    private static void AssertRow(
        DarlingPgWaitSamplingReader.PgWaitSamplingRow row, string eventType, string eventName, long? queryId,
        long samples, long estimatedMs, int backends, bool reset, DateTime capturedAt)
    {
        Assert.Equal(eventType, row.EventType);
        Assert.Equal(eventName, row.Event);
        Assert.Equal(queryId, row.QueryId);
        Assert.Equal(samples, row.SampleCount);
        Assert.Equal(estimatedMs, row.EstimatedWaitMs);
        Assert.Equal(backends, row.BackendCount);
        Assert.Equal(reset, row.CounterReset);
        Assert.Equal(capturedAt, row.CaptureTime);
    }

    private const int WorkBoundKeys = 300;

    /// <summary>
    /// The work the statement does is bounded by the window's keys, not by the square of them. The plan is read from the JSON nodes of
    /// <c>EXPLAIN (ANALYZE, FORMAT JSON)</c>: the rows every node removed by its join filter, over the loops it ran.
    /// </summary>
    [Fact]
    public async Task TheStatement_RemovesNoMoreRowsByJoinFilterThanTheWindowHasKeys()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11776 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        /* Two samples per key, one early and one late, so every key moves and every key is on the page's ranking. */
        await using (var seed = new NpgsqlCommand(@"
INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count)
SELECT k * 2 + s, $1::timestamp + ((1 + s * 30 + k % 20) * interval '1 minute'), $2, $3, 'IO', 'Event' || k, k, k * 10 + s * 7, 10, 1
FROM generate_series(1, $4) AS k
CROSS JOIN generate_series(0, 1) AS s", connection))
        {
            seed.Parameters.AddWithValue(Start);
            seed.Parameters.AddWithValue(ServerId);
            seed.Parameters.AddWithValue(ServerName);
            seed.Parameters.AddWithValue(WorkBoundKeys);
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var keysCommand = new NpgsqlCommand(
            "SELECT count(DISTINCT (event_type, event, query_id)) FROM collect.pg_wait_sampling WHERE server_id = $1", connection);
        keysCommand.Parameters.AddWithValue(ServerId);
        Assert.Equal(WorkBoundKeys, Convert.ToInt32(await keysCommand.ExecuteScalarAsync(ct)));

        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingPgWaitSamplingReader.PgWaitSamplingSql, connection);
        explain.Parameters.AddWithValue(ServerId);
        explain.Parameters.AddWithValue(Start);
        explain.Parameters.AddWithValue(End);
        explain.Parameters.AddWithValue(21);
        var planJson = (string)(await explain.ExecuteScalarAsync(ct))!;

        using var plan = JsonDocument.Parse(planJson);
        var root = plan.RootElement[0].GetProperty("Plan");
        var removed = RowsRemovedByJoinFilter(root);

        Assert.True(removed <= WorkBoundKeys,
            $"the statement removed {removed} rows by join filter over a window of {WorkBoundKeys} keys: its work grows with the square of the keys");
    }

    private static long RowsRemovedByJoinFilter(JsonElement node)
    {
        long total = 0;
        if (node.TryGetProperty("Rows Removed by Join Filter", out var removed))
        {
            var loops = node.TryGetProperty("Actual Loops", out var actualLoops) ? actualLoops.GetInt64() : 1;
            total += removed.GetInt64() * loops;
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                total += RowsRemovedByJoinFilter(child);
            }
        }

        return total;
    }

    /// <summary>
    /// A read that cannot finish inside its deadline answers <c>timed_out</c> and names the window it tried, not an error that says only
    /// that the command timed out. The read is held by a lock another session keeps on the table and ends at the store's own
    /// <c>statement_timeout</c> (400 ms), which only a read blocked for good reaches, so nothing races a clock.
    /// </summary>
    [Fact]
    public async Task AWindowTheReadCannotFinishInTime_AnswersTimedOut_AndNamesTheWindowItTried()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11776 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using (var setup = new NpgsqlConnection(scratch.ConnectionString))
        {
            await setup.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(setup, ServerId, ServerName, ct);
        }

        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var transaction = await holder.BeginTransactionAsync(ct);
        await using (var hold = new NpgsqlCommand("LOCK TABLE collect.pg_wait_sampling IN ACCESS EXCLUSIVE MODE", holder, transaction))
        {
            await hold.ExecuteNonQueryAsync(ct);
        }

        var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString);
        builder.Options = (builder.Options + " -c statement_timeout=400").Trim();
        await using var postgres = NpgsqlDataSource.Create(builder.ConnectionString);

        /* #11776: End is naive UTC (Kind Unspecified, as the store's timestamps are). FormatWindowEnd calls ToUniversalTime, which reads an
           Unspecified value as local time, so the as_of is formatted from End marked as UTC and names the same instant on any host time zone. */
        string reply;
        try
        {
            reply = await DarlingMcpPgWaitSamplingTools.GetPgWaitSampling(
                postgres, ServerName, hours_back: 6, limit: 20, as_of: WebDataStartNote.FormatWindowEnd(DateTime.SpecifyKind(End, DateTimeKind.Utc)), cancellationToken: ct);
        }
        finally
        {
            await transaction.RollbackAsync(ct);
        }

        using var json = JsonDocument.Parse(reply);
        var answer = json.RootElement;
        Assert.Equal("timed_out", answer.GetProperty("status").GetString());
        var hints = answer.GetProperty("hints");
        Assert.Equal(6, hints.GetProperty("hours_back").GetInt32());
        Assert.Equal(StorageCommandDeadlines.McpReadSeconds, hints.GetProperty("timeout_seconds").GetInt32());

        const DateTimeStyles utc = DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal;
        var windowEnd = DateTime.Parse(hints.GetProperty("window_end").GetString()!, CultureInfo.InvariantCulture, utc);
        var windowStart = DateTime.Parse(hints.GetProperty("window_start").GetString()!, CultureInfo.InvariantCulture, utc);
        Assert.Equal(End, windowEnd);
        Assert.Equal(End.AddHours(-6), windowStart);

        var message = answer.GetProperty("message").GetString()!;
        Assert.Contains(hints.GetProperty("window_start").GetString()!, message, StringComparison.Ordinal);
        Assert.Contains(hints.GetProperty("window_end").GetString()!, message, StringComparison.Ordinal);
        Assert.DoesNotContain("Exception while reading from stream", message, StringComparison.Ordinal);
    }
}
