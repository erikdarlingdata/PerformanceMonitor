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
using PerformanceMonitor.Darling.Service.Investigations;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class mints its own scratch database and never touches another test's rows, so it is deliberately NOT
   [Collection("live-postgres")]. */

/// <summary>
/// The regression targets read (#10260) runs inside a transaction that raises work_mem to 64MB first, so its hash groups and sorts
/// over a day of Query Store interval rows stay in memory. The raise never lowers a session already above 64MB, and the setting ends
/// with the transaction.
/// </summary>
public sealed class InvestigationEvidenceWorkMemLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<string> ShowWorkMemAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var show = new NpgsqlCommand("SHOW work_mem", connection);
        return (string)(await show.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public async Task TheRegressionTargetsRead_RunsInATransactionThatRaisesWorkMemTo64MB_NeverLowersIt_AndTheSettingEndsWithIt()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the investigation evidence work_mem live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* A session value that is not the collector's, so a read that leaves the setting alone and a read that leaks it are told apart.
           SET LOCAL outside a transaction block does nothing, so the collector's value showing inside the read means the read ran in one. */
        await using (var session = new NpgsqlCommand("SET work_mem = '8MB'", connection))
        {
            await session.ExecuteNonQueryAsync(ct);
        }

        var rows = await InvestigationEvidenceCapture.ReadRowsWithCollectorWorkMemAsync(
            connection,
            "SELECT current_setting('work_mem') AS work_mem, $1::integer AS echo",
            command => command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 7 }),
            ct);

        var row = Assert.Single(rows);
        Assert.Equal("64MB", row["work_mem"]!.GetValue<string>());
        Assert.Equal(7, row["echo"]!.GetValue<long>());
        Assert.Equal("8MB", await ShowWorkMemAsync(connection, ct));

        /* A read that fails ends its transaction, leaves the connection usable and the setting where the session had it. */
        await Assert.ThrowsAsync<PostgresException>(() => InvestigationEvidenceCapture.ReadRowsWithCollectorWorkMemAsync(
            connection, "SELECT 1 / 0", _ => { }, ct));
        Assert.Equal("8MB", await ShowWorkMemAsync(connection, ct));
        Assert.Single(await InvestigationEvidenceCapture.ReadRowsWithCollectorWorkMemAsync(connection, "SELECT 1 AS one", _ => { }, ct));

        /* A session tuned above 64MB keeps its own value inside the read: the setting only raises. */
        await using (var tuned = new NpgsqlCommand("SET work_mem = '128MB'", connection))
        {
            await tuned.ExecuteNonQueryAsync(ct);
        }

        var tunedRow = Assert.Single(await InvestigationEvidenceCapture.ReadRowsWithCollectorWorkMemAsync(
            connection, "SELECT current_setting('work_mem') AS work_mem", _ => { }, ct));
        Assert.Equal("128MB", tunedRow["work_mem"]!.GetValue<string>());
        Assert.Equal("128MB", await ShowWorkMemAsync(connection, ct));
    }
}
