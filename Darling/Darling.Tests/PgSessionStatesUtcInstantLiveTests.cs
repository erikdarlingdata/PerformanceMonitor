/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11469: <c>get_pg_session_states</c> prints a session row's <c>first_seen_at</c> and <c>last_seen_at</c> (store collection
/// times, naive UTC) as UTC with the trailing Z, like the capture times in the same reply.
/// </summary>
/* #1776 own-store: this test mints its own scratch store database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class PgSessionStatesUtcInstantLiveTests
{
    private const int ServerId = -1146900;
    private const string ServerName = "pg-session-utc-instant";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task GetPgSessionStates_PrintsFirstAndLastSeenAsUtcInstants()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live session states test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            var at = DateTime.UtcNow.AddMinutes(-10);
            var collectionId = CollectionIdGenerator.Next();
            const string insert =
                "INSERT INTO pg_session_states (collection_id, collection_time, server_id, server_name, backend_id, pid, state, xact_duration_ms, state_duration_ms, query_duration_ms, backend_duration_ms, horizon_age, is_idle_in_transaction, is_horizon_holder, state_is_redacted, total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions) "
                + "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 5, TRUE, TRUE, FALSE, 10, 2, 4, 4)";

            /* Backend 1: a measured session. Backend 2: an autovacuum worker in 'starting', every duration NULL. */
            await DarlingMcpTestData.ExecAsync(connection, ct, insert, collectionId, DarlingMcpTestData.Naive(at), ServerId, ServerName,
                1L, 101, "idle in transaction", 60000L, 60000L, 1000L, 120000L);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var sessions = JsonDocument.Parse(await DarlingMcpPgSessionStatesTools.GetPgSessionStates(postgres, ServerName, 24, 25, null, false, cancellationToken: ct))
                .RootElement.GetProperty("sessions");
            var row = Assert.Single(sessions.EnumerateArray());

            foreach (var field in new[] { "first_seen_at", "last_seen_at" })
            {
                var text = row.GetProperty(field).GetString()!;
                Assert.EndsWith("Z", text, StringComparison.Ordinal);
                Assert.Equal(at, DateTime.Parse(text, null, System.Globalization.DateTimeStyles.RoundtripKind).ToUniversalTime(), TimeSpan.FromSeconds(1));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
