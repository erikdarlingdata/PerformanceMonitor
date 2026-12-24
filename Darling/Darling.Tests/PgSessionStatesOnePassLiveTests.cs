/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11776: <c>get_pg_session_states</c> reads the window in one pass with no join. The first test holds the rows a small seed must
/// produce: several rows per capture time (each with its own collection id), a backend seen in several captures, a pid reused by a second backend, rows with no backend id
/// and a limit that cuts the list. The second bounds the work: a join on <c>IS NOT DISTINCT FROM</c> is a nested loop that removes about
/// the square of the group count by join filter, one pass removes none.
/// </summary>
/* #1776 own-store: every test here boots its own database through ScratchPostgres and works entirely inside it, so it is
   left out of [Collection("live-postgres")] deliberately. */
public sealed class PgSessionStatesOnePassLiveTests
{
    private const int ServerId = 11777;
    private const string ServerName = "pm11776-session-states";
    private static readonly DateTime Start = new(2026, 3, 5, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task AddAsync(
        NpgsqlConnection connection, CancellationToken ct, long captureId, DateTime time, long? backendId, int pid, string state,
        long? xactMs, long? stateMs, bool idleInTransaction, bool horizonHolder, long? horizonAge, bool redacted, int reportable)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.pg_session_states
    (collection_id, collection_time, server_id, server_name, backend_id, pid, database_name, username, state,
     xact_duration_ms, state_duration_ms, horizon_age, is_idle_in_transaction, is_horizon_holder, state_is_redacted,
     total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
VALUES ($1, $2, $3, $4, $5, $6, 'Sales', 'app', $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(time);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue((object?)backendId ?? DBNull.Value);
        command.Parameters.AddWithValue(pid);
        command.Parameters.AddWithValue(state);
        command.Parameters.AddWithValue((object?)xactMs ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)stateMs ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)horizonAge ?? DBNull.Value);
        command.Parameters.AddWithValue(idleInTransaction);
        command.Parameters.AddWithValue(horizonHolder);
        command.Parameters.AddWithValue(redacted);
        command.Parameters.AddWithValue((int)captureId * 10);
        command.Parameters.AddWithValue((int)captureId);
        command.Parameters.AddWithValue((int)captureId * 2);
        command.Parameters.AddWithValue(reportable);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Three captures of three or four rows each. Capture 1 stored four rows of ten the collector counted (truncated), captures
    /// 2 and 3 stored every row. Backend 4 reuses backend 1's pid. Two rows of capture 1 have no backend id. One row sits on the start
    /// edge and one after the end: neither is in the window (Start, End].</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await AddAsync(connection, ct, 1, Start.AddMinutes(1), 1, 100, "active", 500, 10, false, false, null, false, 10);
        await AddAsync(connection, ct, 1, Start.AddMinutes(1), 2, 200, "idle in transaction", 800, 3_000, true, false, 40, false, 10);
        await AddAsync(connection, ct, 1, Start.AddMinutes(1), null, 300, "active", 50, 5, false, false, null, false, 10);
        await AddAsync(connection, ct, 1, Start.AddMinutes(1), null, 301, "idle", 40, 6, false, false, null, false, 10);

        await AddAsync(connection, ct, 2, Start.AddMinutes(2), 1, 100, "idle in transaction", 900, 20, true, false, null, false, 3);
        await AddAsync(connection, ct, 2, Start.AddMinutes(2), 2, 200, "active", 100, 4_000, false, false, null, true, 3);
        await AddAsync(connection, ct, 2, Start.AddMinutes(2), 3, 400, "idle in transaction", 300, 7_000, true, true, 99, false, 3);

        await AddAsync(connection, ct, 3, Start.AddMinutes(3), 1, 100, "active", 700, 30, false, false, null, false, 3);
        await AddAsync(connection, ct, 3, Start.AddMinutes(3), null, 302, "active", 70, 7, false, false, null, false, 3);
        await AddAsync(connection, ct, 3, Start.AddMinutes(3), 4, 100, "idle", 600, 8, false, false, null, false, 3);

        await AddAsync(connection, ct, 4, Start, 1, 100, "active", 99_999, 99_999, true, true, 99_999, true, 1);
        await AddAsync(connection, ct, 5, End.AddMinutes(5), 1, 100, "active", 99_999, 99_999, true, true, 99_999, true, 1);
    }

    [Fact]
    public async Task TheRead_RollsUpEachBackendOnceAndKeepsTheNullBackendGroupTheOrderAndTheCap()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11776 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await SeedAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var whole = await DarlingPgSessionStatesReader.GetPgSessionStatesAsync(postgres, ServerId, Start, End, 26, ct);

        /* Horizon holders first, then the longest transaction. The rows with no backend id are one group, read as backend 0, and rank
           last. Backend 4 shares backend 1's pid and is a row of its own. */
        Assert.Equal(new long[] { 3, 1, 2, 4, 0 }, whole.Select(r => r.BackendId).ToArray());

        var byBackend = whole.ToDictionary(r => r.BackendId);
        var t = (Func<int, DateTime>)(minutes => Start.AddMinutes(minutes));

        AssertRow(byBackend[3], pid: 400, state: "idle in transaction", samples: 1, idleSamples: 1, holderSamples: 1,
            peakState: 7_000, peakXact: 300, peakHorizon: 99, redacted: false, truncated: false, total: 20, first: t(2), last: t(2));
        AssertRow(byBackend[1], pid: 100, state: "active", samples: 3, idleSamples: 1, holderSamples: 0,
            peakState: 30, peakXact: 900, peakHorizon: -1, redacted: false, truncated: true, total: 30, first: t(1), last: t(3));
        AssertRow(byBackend[2], pid: 200, state: "active", samples: 2, idleSamples: 1, holderSamples: 0,
            peakState: 4_000, peakXact: 800, peakHorizon: 40, redacted: true, truncated: true, total: 20, first: t(1), last: t(2));
        AssertRow(byBackend[4], pid: 100, state: "idle", samples: 1, idleSamples: 0, holderSamples: 0,
            peakState: 8, peakXact: 600, peakHorizon: -1, redacted: false, truncated: false, total: 30, first: t(3), last: t(3));
        AssertRow(byBackend[0], pid: 302, state: "active", samples: 3, idleSamples: 0, holderSamples: 0,
            peakState: 7, peakXact: 70, peakHorizon: -1, redacted: false, truncated: true, total: 30, first: t(1), last: t(3));

        /* The cap cuts the ranked list. */
        var capped = await DarlingPgSessionStatesReader.GetPgSessionStatesAsync(postgres, ServerId, Start, End, 3, ct);
        Assert.Equal(new long[] { 3, 1, 2 }, capped.Select(r => r.BackendId).ToArray());
        Assert.Equal(whole.Take(3), capped);
    }

    private static void AssertRow(
        DarlingPgSessionStatesReader.PgSessionStateRow row, int pid, string state, int samples, int idleSamples, int holderSamples,
        long peakState, long peakXact, long peakHorizon, bool redacted, bool truncated, int total, DateTime first, DateTime last)
    {
        Assert.Equal(pid, row.Pid);
        Assert.Equal(state, row.LastState);
        Assert.Equal(samples, row.SampleCount);
        Assert.Equal(idleSamples, row.IdleInTransactionSamples);
        Assert.Equal(holderSamples, row.HorizonHolderSamples);
        Assert.Equal(peakState, row.PeakStateDurationMs);
        Assert.Equal(peakXact, row.PeakXactDurationMs);
        Assert.Equal(peakHorizon, row.PeakHorizonAge);
        Assert.Equal(redacted, row.StateWasRedacted);
        Assert.Equal(truncated, row.CaptureWasTruncated);
        Assert.Equal(total, row.TotalSessions);
        Assert.Equal(first, row.FirstSeenAt);
        Assert.Equal(last, row.LastSeenAt);
    }

    private const int WorkBoundRows = 300;

    /// <summary>
    /// The work the statement does is bounded by the window's rows, not by the square of its groups. The plan is read from the JSON nodes
    /// of <c>EXPLAIN (ANALYZE, FORMAT JSON)</c>: the rows every node removed by its join filter, over the loops it ran. Every row is its
    /// own capture and its own backend, the shape a join on <c>IS NOT DISTINCT FROM</c> pays for most.
    /// </summary>
    [Fact]
    public async Task TheStatement_RemovesNoMoreRowsByJoinFilterThanTheWindowHasRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11776 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        await using (var seed = new NpgsqlCommand(@"
INSERT INTO collect.pg_session_states
    (collection_id, collection_time, server_id, server_name, backend_id, pid, state, xact_duration_ms, state_duration_ms,
     is_idle_in_transaction, is_horizon_holder, state_is_redacted, total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
SELECT k, $1::timestamp + ((1 + k % 50) * interval '1 minute'), $2, $3, k, 1000 + k, 'active', k, k, false, false, false, 1, 1, 0, 1
FROM generate_series(1, $4) AS k", connection))
        {
            seed.Parameters.AddWithValue(Start);
            seed.Parameters.AddWithValue(ServerId);
            seed.Parameters.AddWithValue(ServerName);
            seed.Parameters.AddWithValue(WorkBoundRows);
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var rowsCommand = new NpgsqlCommand(
            "SELECT count(*) FROM collect.pg_session_states WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3", connection);
        rowsCommand.Parameters.AddWithValue(ServerId);
        rowsCommand.Parameters.AddWithValue(Start);
        rowsCommand.Parameters.AddWithValue(End);
        Assert.Equal(WorkBoundRows, Convert.ToInt32(await rowsCommand.ExecuteScalarAsync(ct)));

        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingPgSessionStatesReader.PgSessionStatesSql, connection);
        explain.Parameters.AddWithValue(ServerId);
        explain.Parameters.AddWithValue(Start);
        explain.Parameters.AddWithValue(End);
        explain.Parameters.AddWithValue(26);
        var planJson = (string)(await explain.ExecuteScalarAsync(ct))!;

        using var plan = JsonDocument.Parse(planJson);
        var removed = RowsRemovedByJoinFilter(plan.RootElement[0].GetProperty("Plan"));

        Assert.True(removed <= WorkBoundRows,
            $"the statement removed {removed} rows by join filter over a window of {WorkBoundRows} rows: its work grows with the square of the groups");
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
}
