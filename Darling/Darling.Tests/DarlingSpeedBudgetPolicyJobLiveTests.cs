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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: CollectionHealthAggregateTests.OpenStoreAsync creates and drops its own database. */
public sealed class DarlingSpeedBudgetPolicyJobLiveTests
{
    /// <summary>#14034: another session holds the summary when the seed runs its refresh job, so the first try answers 55P03. The seed waits
    /// for that session and then runs the job, whose rows are in the summary.</summary>
    [Fact]
    public async Task ARefreshJob_WhoseSummaryAnotherSessionHolds_RunsOnceItIsFree()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CollectionHealthAggregateTests.OpenStoreAsync(ct);
        Assert.SkipWhen(store is null, "Set DARLING_TEST_PG to a PostgreSQL with TimescaleDB to run this.");
        await using var scratch = store.Value.Scratch;
        await using var connection = store.Value.Connection;
        await CollectionHealthAggregateTests.PlantAsync(connection, TimeSpan.FromHours(12), TimeSpan.FromHours(4), 10, 1, ct);

        string summary;
        await using (var name = new NpgsqlCommand(
            "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_name = $1", connection))
        {
            name.Parameters.AddWithValue(TimescaleSupport.CollectionHealthHourlyView);
            summary = (string)(await name.ExecuteScalarAsync(ct))!;
        }

        await using (var giveUp = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
        {
            await giveUp.ExecuteNonQueryAsync(ct);
        }

        await using var other = new NpgsqlConnection(scratch.ConnectionString);
        await other.OpenAsync(ct);
        await using (var hold = await other.BeginTransactionAsync(ct))
        {
            await using var take = new NpgsqlCommand($"LOCK TABLE {summary} IN ACCESS EXCLUSIVE MODE", other, hold);
            await take.ExecuteNonQueryAsync(ct);

            var run = DarlingSpeedBudgetState.RunPolicyJobAsync(connection, store.Value.JobId, ct);
            await Task.Delay(TimeSpan.FromSeconds(1), ct);
            await hold.RollbackAsync(ct);
            await run;
        }

        await using var count = new NpgsqlCommand($"SELECT count(*) FROM {summary}", connection);
        Assert.NotEqual(0L, await count.ExecuteScalarAsync(ct));
    }
}
