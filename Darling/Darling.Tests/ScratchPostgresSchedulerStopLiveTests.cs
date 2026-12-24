using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's
   rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>#12984: <see cref="ScratchPostgres.StopSchedulerAsync"/> cannot hang on a stop the TimescaleDB launcher never reads.</summary>
public sealed class ScratchPostgresSchedulerStopLiveTests
{
    private const long HeldAnswer = 12984;

    private static async Task<ScratchPostgres> StoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live scheduler-stop tests (they mint their own scratch databases).");
        return await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    /// <summary>Takes the lock <see cref="SendWithNoAnswerAsync"/> waits for, until <paramref name="holder"/> closes.</summary>
    private static async Task HoldAnswersAsync(NpgsqlConnection holder, CancellationToken ct)
    {
        await using var take = new NpgsqlCommand($"SELECT pg_advisory_lock({HeldAnswer})", holder);
        await take.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A send whose answer the test holds: it ends only at its command timeout, as an unread stop does.</summary>
    private static async Task<bool> SendWithNoAnswerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var wait = new NpgsqlCommand($"SELECT pg_advisory_lock({HeldAnswer})", connection) { CommandTimeout = 1 };
        await wait.ExecuteNonQueryAsync(ct);
        return true;
    }

    [Fact]
    public async Task AStopWithNoAnswer_IsSentAgainOnANewConnection_AndNoSchedulerIsLeft()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await StoreAsync(ct);
        Assert.SkipWhen(!scratch.TimescaleEnabled, "The scheduler stop needs TimescaleDB.");
        await using var holder = await OpenAsync(scratch, ct);
        await HoldAnswersAsync(holder, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var connections = new List<NpgsqlConnection>();
        var stopped = await ScratchPostgres.StopSchedulerAsync(connection, ct, send: async (fresh, token) =>
        {
            connections.Add(fresh);
            return connections.Count == 1
                ? await SendWithNoAnswerAsync(fresh, token)
                : await ScratchPostgres.SendSchedulerStopAsync(fresh, token);
        });

        Assert.True(stopped);
        Assert.True(connections.Count >= 2, "The stop was not sent again.");
        Assert.NotSame(connections[0], connections[1]);
        await using var left = new NpgsqlCommand(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", connection);
        Assert.Equal(0L, await left.ExecuteScalarAsync(ct));
    }

    [Fact]
    public async Task AStopThatNeverGetsAnAnswer_EndsAtTheLimit_AndNamesTheDatabase()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await StoreAsync(ct);
        await using var holder = await OpenAsync(scratch, ct);
        await HoldAnswersAsync(holder, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var thrown = await Assert.ThrowsAsync<TimeoutException>(() =>
            ScratchPostgres.StopSchedulerAsync(connection, ct, limit: TimeSpan.Zero, send: SendWithNoAnswerAsync));

        Assert.Contains(scratch.DatabaseName, thrown.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFalseAnswer_AndAnErrorThatIsNotATimeout_AreNotSentAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await StoreAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);

        var sends = 0;
        Assert.False(await ScratchPostgres.StopSchedulerAsync(connection, ct, send: (_, _) =>
        {
            sends++;
            return Task.FromResult(false);
        }));
        Assert.Equal(1, sends);

        await Assert.ThrowsAsync<PostgresException>(() => ScratchPostgres.StopSchedulerAsync(connection, ct, send: async (fresh, token) =>
        {
            sends++;
            await using var fails = new NpgsqlCommand("SELECT 1 / 0", fresh);
            await fails.ExecuteNonQueryAsync(token);
            return true;
        }));
        Assert.Equal(2, sends);
    }
}
