/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>#4251: the probe compiles under standard_conforming_strings = off, which a target can set for the server, a role or a
/// database, and answers as it does under the default.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so the class is left
   out of [Collection("live-postgres")] deliberately. */
public sealed class PgFileSettingsProbeLiveTests
{
    [Fact]
    public async Task TheProbe_AnswersTheSame_UnderEitherStringSetting()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live file settings probe.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        foreach (var setting in new[] { "on", "off" })
        {
            await using (var set = new NpgsqlCommand("SET standard_conforming_strings = " + setting, connection))
            {
                await set.ExecuteNonQueryAsync(ct);
            }

            await using var probe = new NpgsqlCommand(PgFileSettingsCapability.ProbeSql, connection);
            Assert.Matches("^(true|false):" + (OperatingSystem.IsWindows() ? "true" : "false") + "$", (string?)await probe.ExecuteScalarAsync(ct));
        }
    }
}
