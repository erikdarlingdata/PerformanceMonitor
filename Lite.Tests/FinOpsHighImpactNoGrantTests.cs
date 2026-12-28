/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10095: the high-impact read's peak memory is the grant of the hash's newest row. A newest row that carries no grant
/// reads null, which is not a grant of zero: a measured grant of zero reads 0. The scorer ranks null as 0.
/// </summary>
public sealed class FinOpsHighImpactNoGrantTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public FinOpsHighImpactNoGrantTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private const int ServerId = -10095;
    private const string ServerName = "lite-finops-high-impact-no-grant";

    private async Task SeedAsync()
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        var at = DateTime.UtcNow.AddHours(-2);
        var id = -10_095_000L;

        /* The newest row carries no grant and the older row carries one: the reading is the newest row's, so none. */
        await Plant(connection, id--, at, "0xNOGRANT", 5, 900_000L, 4_096L);
        await Plant(connection, id--, at.AddMinutes(30), "0xNOGRANT", 5, 900_000L, null);
        /* No row of the hash carries a grant. */
        await Plant(connection, id--, at, "0xNEVER", 4, 700_000L, null);
        /* A measured grant of zero. */
        await Plant(connection, id--, at, "0xZERO", 3, 500_000L, 0L);
        /* A measured grant of 2 MB. */
        await Plant(connection, id--, at, "0xGRANT", 2, 300_000L, 2_048L);
        /* #13865: statements without a hash of their own are in no row and no total. */
        await Plant(connection, id--, at, "0x0000000000000000", 900, 90_000_000L, 900_000L);
    }

    private static async Task Plant(DuckDBConnection connection, long id, DateTime at, string hash, long exec, long cpuUs, long? grantKb)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text, creation_time,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, max_grant_kb)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)";
        foreach (var value in new object[] { id, at, ServerId, ServerName, "Db1", hash, "SELECT " + hash + ";", at.AddDays(-1), exec, cpuUs, cpuUs, 100L, 10L, (object?)grantKb ?? DBNull.Value })
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }
        await command.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task GetHighImpactQueriesAsync_ANewestRowWithNoGrant_ReadsNull_AndAMeasuredZeroReadsZero()
    {
        await SeedAsync();

        var rows = await new LocalDataService(_duckDb).GetHighImpactQueriesAsync(ServerId, 24);
        decimal? Peak(string hash) => rows.Single(r => r.QueryHash == hash).PeakMemoryMb;

        Assert.Equal(4, rows.Count);
        Assert.True(Peak("0xNOGRANT") is null, $"0xNOGRANT's newest row carries no grant and its peak memory reads {Peak("0xNOGRANT")}, not null");
        Assert.True(Peak("0xNEVER") is null, $"0xNEVER carries no grant on any row and its peak memory reads {Peak("0xNEVER")}, not null");
        Assert.Equal(0m, Peak("0xZERO"));
        Assert.Equal(2m, Peak("0xGRANT"));
    }

    [Fact]
    public async Task GetHighImpactQueriesAsync_ANullGrantHasNoShare_AndAMeasuredZeroShareIsZero()
    {
        await SeedAsync();

        var rows = await new LocalDataService(_duckDb).GetHighImpactQueriesAsync(ServerId, 24);
        var none = rows.Single(r => r.QueryHash == "0xNEVER");
        var zero = rows.Single(r => r.QueryHash == "0xZERO");
        var grant = rows.Single(r => r.QueryHash == "0xGRANT");

        /* The one measured grant above zero holds the whole memory total. #13749: a grant that was not read has no share, and a measured zero holds none of it. */
        Assert.Null(none.MemoryShare);
        Assert.Equal(0m, zero.MemoryShare);
        Assert.Equal(100m, grant.MemoryShare);
    }
}
