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
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The store connection sample taken by a login without <c>pg_read_all_stats</c>, which sees a NULL <c>backend_type</c> for
/// other roles' sessions (#12636). #1776 own-store: a scratch store database.
/// </summary>
[Collection("live-postgres")]
public sealed class StoreConnectionVisibilityLiveTests
{
    [Fact]
    public async Task ALoginThatCannotSeeOtherRoles_StillCountsTheirConnections()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the store connection visibility test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var admin = new NpgsqlConnection(scratch.ConnectionString);
        await admin.OpenAsync(ct);
        await PgMigrations.MigrateAsync(admin, ct);

        var role = "pm_connsample_" + Guid.NewGuid().ToString("N")[..12];
        await DarlingMcpTestData.ExecAsync(admin, ct, $@"
CREATE ROLE {role} LOGIN PASSWORD '{role}';
GRANT USAGE ON SCHEMA collect TO {role};
GRANT SELECT, INSERT, DELETE ON collect.store_connection_samples, collect.store_connection_slots TO {role};");
        try
        {
            /* A session of another role, held open while the limited login samples. */
            var otherName = "other-" + role;
            await using var other = new NpgsqlConnection(
                new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { ApplicationName = otherName, Pooling = false }.ConnectionString);
            await other.OpenAsync(ct);

            await using (var limited = new NpgsqlConnection(
                new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = role, Password = role, Pooling = false }.ConnectionString))
            {
                await limited.OpenAsync(ct);
                await StoreConnectionSamples.CaptureAsync(limited, DateTime.UtcNow, null, ct);
            }

            await using var read = new NpgsqlCommand(@"
SELECT coalesce(sum(backends), 0)::integer,
       (SELECT backends_total FROM collect.store_connection_slots),
       coalesce(sum(backends) FILTER (WHERE application_name = $1), 0)::integer
FROM collect.store_connection_samples", admin);
            read.Parameters.AddWithValue(otherName);
            await using var reader = await read.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(1, reader.GetInt32(2));
            Assert.Equal(reader.GetInt32(0), reader.GetInt32(1));
        }
        finally
        {
            await DarlingMcpTestData.ExecAsync(admin, CancellationToken.None, $"DROP OWNED BY {role}; DROP ROLE {role};");
        }
    }
}
