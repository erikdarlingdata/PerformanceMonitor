/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12514: the vacuum advice reports a source whose read threw apart from one the store has no table for, and the service logs the failed read as a
/// warning. Each test breaks one collector table of its own scratch store, so the read fails the same way every run.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPgVacuumReadFailureLiveTests
{
    private const int ServerId = -853941;

    /// <summary>A column the wraparound read selects is gone, so the read fails with an undefined column (42703) on every call.</summary>
    private const string BrokenWraparoundSql = "ALTER TABLE collect.pg_wraparound_stats DROP COLUMN allows_connections CASCADE";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AWraparoundReadThatThrowsForAnotherReason_IsReportedAsAFailedRead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum read failure test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(dataSource, BrokenWraparoundSql, ct);

        var skips = await ReadSkipsAsync(dataSource, ct);

        Assert.True(Assert.Single(skips));
    }

    [Fact]
    public async Task AStoreWithoutTheWraparoundTablesTable_IsAnExpectedSkip_NotAFailedRead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum read failure test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(dataSource, "DROP TABLE collect.pg_wraparound_tables CASCADE", ct);

        var skips = await ReadSkipsAsync(dataSource, ct);

        Assert.False(Assert.Single(skips));
    }

    [Fact]
    public async Task AStoreWithoutTheWorkerTable_IsAnExpectedSkip_NotAFailedRead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum read failure test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(dataSource, "DROP TABLE collect.pg_autovacuum_workers CASCADE", ct);

        var skips = await ReadSkipsAsync(dataSource, ct);

        Assert.False(Assert.Single(skips));
    }

    [Fact]
    public async Task AFailedRead_ReachesTheServiceLogAsOneWarning_HoweverManyCallsFail()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum read failure test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(dataSource, BrokenWraparoundSql, ct);
        var logger = new CapturingTestLogger();
        var gate = new VacuumReadFailureLogGate();
        var end = DateTime.UtcNow;

        await DarlingMcpPgAutovacuumTools.BuildRecommendationsAsync(dataSource, ServerId, end.AddHours(-4), end, logger, ct, gate);
        await DarlingMcpPgAutovacuumTools.BuildRecommendationsAsync(dataSource, ServerId, end.AddHours(-4), end, logger, ct, gate);

        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
    }

    private static async Task ExecAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Whether each skipped source was a failed read, in the order the advice reported them.</summary>
    private static async Task<List<bool>> ReadSkipsAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        var skips = new List<bool>();
        var end = DateTime.UtcNow;
        await DarlingPgVacuumAdvice.ReadAsync(
            dataSource, ServerId, end.AddHours(-4), end, c => DarlingPgVacuumAdvice.ReadEngineAsync(dataSource, ServerId, c),
            (what, ex, readFailed) => skips.Add(readFailed), ct);
        return skips;
    }
}
