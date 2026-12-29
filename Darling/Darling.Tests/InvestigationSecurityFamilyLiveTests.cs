/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V420 (#14048): a store below the rung refuses a <c>security</c> investigation request and accepts it after the upgrade, which
/// keeps the requests already stored. #1776 own-store: the test rewinds the ladder.
/// </summary>
public sealed class InvestigationSecurityFamilyLiveTests
{
    private const int BelowRung = InvestigationSecurityFamily.Version - 1;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ASecurityRequest_IsRefusedBelowTheRung_AndStoredAfterIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V420 rung's live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await RewindAsync(connection, ct);
            await InsertAsync(connection, InvestigationFamily.Availability, ct);
            var refused = await Assert.ThrowsAsync<PostgresException>(() => InsertAsync(connection, InvestigationFamily.Security, ct));
            Assert.Equal(PostgresErrorCodes.CheckViolation, refused.SqlState);

            await PgMigrations.MigrateAsync(connection, ct);

            /* Every family the product maps to is one the upgraded store takes. */
            foreach (var family in InvestigationFamily.All)
            {
                await InsertAsync(connection, family, ct);
            }

            Assert.Equal(1L, await CountAsync(connection, InvestigationFamily.Security, ct));
            Assert.Equal(2L, await CountAsync(connection, InvestigationFamily.Availability, ct));
            var unknown = await Assert.ThrowsAsync<PostgresException>(() => InsertAsync(connection, "not_a_family", ct));
            Assert.Equal(PostgresErrorCodes.CheckViolation, unknown.SqlState);

            /* A store that holds a security request can still be rewound: the row moves to availability. */
            await RewindAsync(connection, ct);
            Assert.Equal(3L, await CountAsync(connection, InvestigationFamily.Availability, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task RewindAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await RungRewindArtifacts.DropSentinelsAboveAsync(connection, BelowRung, ct);
        await using var command = new NpgsqlCommand("DELETE FROM darling_schema_version WHERE version > $1", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = BelowRung });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertAsync(NpgsqlConnection connection, string family, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO config.investigation_requests
    (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, expires_at)
VALUES (gen_random_uuid(), 1, 1, 'srv-1', $1, 'm', now(), now(), now(), now())", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = family });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string family, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM config.investigation_requests WHERE family = $1", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = family });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }
}
