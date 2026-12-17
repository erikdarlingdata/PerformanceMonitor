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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches the shared store. */

/// <summary>
/// #12010: a store the service does not own (a compose store) kept its TimescaleDB extension at the version it was
/// created with after an image bump, because only the managed Windows runtime updated it. The service now updates it
/// on start when the installed version is below the runtime's <c>default_version</c>, and a failure is one Warning.
/// <para>The rig's runtime carries only the newest install script of TimescaleDB, so an older extension cannot be
/// created on it. Each fact lowers <c>pg_extension.extversion</c> on a session that already loaded the library, which
/// is what the unloaded read in the code under test sees as "installed below the runtime". The update call is replaced
/// by a stand-in that restores the row, because <c>ALTER EXTENSION UPDATE</c> itself is proven by the existing
/// <c>UpdateTimescaleAsFirstStatementAsync</c> live test. A new session in a database whose extension row names a
/// version the runtime lacks fails with 58P01, so every fact puts the row back before it ends.</para>
/// </summary>
public sealed class ExternalStoreTimescaleUpdateLiveTests
{
    private const string LoweredVersion = "2.0.0";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<string?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct) as string;
    }

    private static async Task SetVersionAsync(NpgsqlConnection connection, string version, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("UPDATE pg_extension SET extversion = @v WHERE extname = 'timescaledb'", connection);
        command.Parameters.AddWithValue("v", version);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task AnExtensionBelowTheRuntime_IsUpdated_AndOneInformationLineNamesBothVersions()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live external-store update test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        Assert.SkipUnless(scratch.TimescaleEnabled, "This cluster has no TimescaleDB.");

        await using var session = new NpgsqlConnection(scratch.ConnectionString);
        await session.OpenAsync(ct);
        var runtime = await ScalarAsync(session, "SELECT default_version FROM pg_available_extensions WHERE name = 'timescaledb'", ct);
        Assert.Equal(runtime, await ScalarAsync(session, "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'", ct));

        var logger = new CapturingTestLogger();
        var updateCalls = 0;
        try
        {
            await SetVersionAsync(session, LoweredVersion, ct);
            await DarlingStoreUpgrade.UpdateExternalStoreTimescaleAsync(
                scratch.ConnectionString, logger, ct,
                async (_, _, token) =>
                {
                    updateCalls++;
                    await SetVersionAsync(session, runtime!, token);
                });
        }
        finally
        {
            await SetVersionAsync(session, runtime!, CancellationToken.None);
        }

        Assert.Equal(1, updateCalls);
        Assert.Equal(runtime, await ScalarAsync(session, "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'", ct));
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Information));
        Assert.Equal(0, logger.CountAtLevel(LogLevel.Warning));
        Assert.Contains(LoweredVersion, logger.Joined);
        Assert.Contains(runtime!, logger.Joined);
    }

    [Fact]
    public async Task AnUpdateThatFails_IsOneWarningNamingBothVersions_AndTheStartGoesOn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live external-store update test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        Assert.SkipUnless(scratch.TimescaleEnabled, "This cluster has no TimescaleDB.");

        await using var session = new NpgsqlConnection(scratch.ConnectionString);
        await session.OpenAsync(ct);
        var runtime = await ScalarAsync(session, "SELECT default_version FROM pg_available_extensions WHERE name = 'timescaledb'", ct);

        var logger = new CapturingTestLogger();
        try
        {
            await SetVersionAsync(session, LoweredVersion, ct);
            await DarlingStoreUpgrade.UpdateExternalStoreTimescaleAsync(
                scratch.ConnectionString, logger, ct,
                (_, _, _) => throw new PostgresException("must be owner of extension timescaledb", "ERROR", "ERROR", "42501"));
        }
        finally
        {
            await SetVersionAsync(session, runtime!, CancellationToken.None);
        }

        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Equal(0, logger.CountAtLevel(LogLevel.Information));
        Assert.Contains(LoweredVersion, logger.Joined);
        Assert.Contains(runtime!, logger.Joined);
        Assert.Contains("ALTER EXTENSION timescaledb UPDATE", logger.Joined);
    }

    [Fact]
    public async Task NoExtension_OrAnExtensionAtTheRuntimesVersion_RunsNothingAndSaysNothing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live external-store update test.");
        var ct = TestContext.Current.CancellationToken;
        var updateCalls = 0;
        Task CountUpdate(string owner, string database, CancellationToken token)
        {
            updateCalls++;
            return Task.CompletedTask;
        }

        var absentLogger = new CapturingTestLogger();
        await using (var plain = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, plainPostgres: true))
        {
            await DarlingStoreUpgrade.UpdateExternalStoreTimescaleAsync(plain.ConnectionString, absentLogger, ct, CountUpdate);
        }

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        Assert.SkipUnless(scratch.TimescaleEnabled, "This cluster has no TimescaleDB.");
        var currentLogger = new CapturingTestLogger();
        await DarlingStoreUpgrade.UpdateExternalStoreTimescaleAsync(scratch.ConnectionString, currentLogger, ct, CountUpdate);

        Assert.Equal(0, updateCalls);
        Assert.Empty(absentLogger.Lines);
        Assert.Empty(currentLogger.Lines);
    }
}
