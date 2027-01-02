/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>The Azure SQL Database prune of per-database state (#2191): what it deletes, what it keeps and what it names in the log.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class QueryStoreForeignStatePruneRowsLiveTests
{
    [Fact]
    public async Task ThePrune_KeepsTheRegistrationsOwnKeys_AndEveryKeyOutsideItsServerOwnerAndPrefix()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string watermark = QueryStoreOpenIntervalState.WatermarkKeyPrefix;
        const string watermarkOwner = QueryStoreOpenIntervalState.StateCollectorName;
        const string done = QueryStoreBackfillState.DoneKeyPrefix;
        const string backfillOwner = QueryStoreBackfillState.StateCollectorName;

        await SeedAsync(1, watermarkOwner, watermark + "Own");
        await SeedAsync(1, watermarkOwner, watermark + "OwnArchive");
        await SeedAsync(1, watermarkOwner, watermark + "Sibling");
        await SeedAsync(1, backfillOwner, done + "Own");
        await SeedAsync(1, backfillOwner, done + "Sibling");
        await SeedAsync(1, backfillOwner, "unrelated");
        await SeedAsync(1, "another_collector", watermark + "Sibling");
        await SeedAsync(2, watermarkOwner, watermark + "Sibling");

        /* No database_states row exists, as on every Azure server, and each key is newer than any snapshot could be. */
        var logger = new CapturingTestLogger();
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), logger);
        await runner.PruneForeignQueryStoreDatabaseStateAsync(1, "Own", ct);

        var kept = new HashSet<string>();
        await using (var command = new NpgsqlCommand("SELECT server_id || '|' || collector_name || '|' || state_key FROM collect.collector_state", connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                kept.Add(reader.GetString(0));
            }
        }

        Assert.Equal(new HashSet<string>
        {
            $"1|{watermarkOwner}|{watermark}Own",
            $"1|{backfillOwner}|{done}Own",
            $"1|{backfillOwner}|unrelated",
            $"1|another_collector|{watermark}Sibling",
            $"2|{watermarkOwner}|{watermark}Sibling",
        }, kept);

        Assert.Contains(watermark + "OwnArchive", logger.Joined, StringComparison.Ordinal);
        Assert.Contains(watermark + "Sibling", logger.Joined, StringComparison.Ordinal);
        Assert.Contains(done + "Sibling", logger.Joined, StringComparison.Ordinal);

        Task SeedAsync(int serverId, string owner, string key) => DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, 'x', $4)",
            serverId, owner, key, LiveClock.NowNotAfterReal());
    }
}
