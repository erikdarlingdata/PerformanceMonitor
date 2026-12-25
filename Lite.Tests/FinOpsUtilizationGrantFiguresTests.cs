/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #7906: the FinOps utilization read's four memory grant figures (peak waiters, timeouts, forced grants, peak granted-over-target)
/// are null when the window holds no <c>memory_grant_stats</c> row, so a server whose grant collector is off, gated by the engine
/// edition or not yet run does not read as the 0 waiters and 0% utilization a healthy idle server reads. A server with a sample keeps
/// its figures. The Darling.Tests twin pins the same contract on the other store and on the get_finops wire.
/// </summary>
public sealed class FinOpsUtilizationGrantFiguresTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = -790_601;
    private const string ServerName = "GrantFiguresSrv";

    private readonly SharedDuckDbFixture _fixture;
    private DuckDBConnection? _seedConn;

    public FinOpsUtilizationGrantFiguresTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _fixture = fixture;
    }

    public void Dispose() => _seedConn?.Dispose();

    [Fact]
    public async Task UtilizationRead_WithNoGrantSample_LeavesTheFourGrantFiguresNull()
    {
        await SeedAsync(withGrantSample: false);

        var row = await new LocalDataService(_fixture.DuckDb).GetUtilizationEfficiencyAsync(ServerId);

        Assert.NotNull(row);
        /* Boxed: a nullable figure with no value reads as null here, and a number of any kind does not. */
        object? waiters = row!.MaxGrantWaiters, timeouts = row.GrantTimeouts, forced = row.ForcedGrants, utilization = row.GrantUtilizationPct;
        Assert.Null(waiters);
        Assert.Null(timeouts);
        Assert.Null(forced);
        Assert.Null(utilization);
    }

    [Fact]
    public async Task UtilizationRead_WithAGrantSample_KeepsTheFourGrantFigures()
    {
        await SeedAsync(withGrantSample: true);

        var row = await new LocalDataService(_fixture.DuckDb).GetUtilizationEfficiencyAsync(ServerId);

        Assert.NotNull(row);
        Assert.Equal(3L, Convert.ToInt64(row!.MaxGrantWaiters));
        Assert.Equal(1L, Convert.ToInt64(row.GrantTimeouts));
        Assert.Equal(2L, Convert.ToInt64(row.ForcedGrants));
        /* 250 MB granted of a 1,000 MB target. */
        Assert.Equal(25m, Convert.ToDecimal(row.GrantUtilizationPct));
    }

    /// <summary>#2246: a waiting grant is memory pressure, so a quiet server with one is under-provisioned in the Utilization read
    /// and in the Server Inventory read alike.</summary>
    [Fact]
    public async Task BothVerdictReads_WithAGrantWaiter_SayUnderProvisioned()
    {
        await SeedAsync(withGrantSample: true);

        using (var readLock = _fixture.DuckDb.AcquireReadLock())
        {
            using (var properties = _seedConn!.CreateCommand())
            {
                properties.CommandText = @"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level,
                               engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb)
VALUES (-790603, $1, $2, $3, 'Test Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384)";
                properties.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddHours(-1) });
                properties.Parameters.Add(new DuckDBParameter { Value = ServerId });
                properties.Parameters.Add(new DuckDBParameter { Value = ServerName });
                await properties.ExecuteNonQueryAsync();
            }

            for (var i = 0; i < 24; i++)
            {
                using var sample = _seedConn.CreateCommand();
                sample.CommandText = @"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, $4, $2, 5, 1)";
                sample.Parameters.Add(new DuckDBParameter { Value = -790_700L - i });
                sample.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddMinutes(-5 * (i + 1)) });
                sample.Parameters.Add(new DuckDBParameter { Value = ServerId });
                sample.Parameters.Add(new DuckDBParameter { Value = ServerName });
                await sample.ExecuteNonQueryAsync();
            }
        }

        var service = new LocalDataService(_fixture.DuckDb);

        Assert.Equal(ProvisioningVerdict.UnderProvisioned, (await service.GetUtilizationEfficiencyAsync(ServerId))!.ProvisioningStatus);
        Assert.Equal(ProvisioningVerdict.UnderProvisioned, (await service.GetServerMetricsAsync())[ServerId].ProvisioningStatus);
    }

    /// <summary>#13260: the stored target reaches the verdict in the 24-hour read, the trend and the inventory read. 80% of the memory held is
    /// outside the buffer pool: pressure near the target or with none stored, and not far below it.</summary>
    [Theory]
    [InlineData(4_000L, ProvisioningVerdict.OverProvisioned)]
    [InlineData(500L, ProvisioningVerdict.UnderProvisioned)]
    [InlineData(null, ProvisioningVerdict.UnderProvisioned)]
    public async Task TheStoredTargetMemory_DecidesWhetherStolenMemoryIsPressure(long? targetMb, string expected)
    {
        var nowUtc = DateTime.UtcNow;
        var yesterday = nowUtc.Date.AddDays(-1);

        using (var readLock = _fixture.DuckDb.AcquireReadLock())
        {
            _seedConn = _fixture.DuckDb.CreateConnection();
            await _seedConn.OpenAsync();

            async Task Exec(string sql, params object?[] values)
            {
                using var cmd = _seedConn!.CreateCommand();
                cmd.CommandText = sql;
                foreach (var v in values) cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
                await cmd.ExecuteNonQueryAsync();
            }

            await Exec(@"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level,
                               engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb)
VALUES (-1326001, $1, $2, $3, 'Test Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384)", nowUtc.AddHours(-1), ServerId, ServerName);

            var id = -1_326_100L;
            foreach (var start in new[] { nowUtc.AddMinutes(-13), yesterday })
            {
                for (var i = 1; i <= 12; i++)
                {
                    await Exec(@"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, $4, $2, 5, 1)", id--, start.AddMinutes(i), ServerId, ServerName);
                }

                await Exec(@"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb,
     target_server_memory_mb, total_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count)
VALUES ($1, $2, $3, $4, 8192, 4000, $5, 500, 100, 512, 50)", id--, start.AddMinutes(12), ServerId, ServerName, targetMb);
            }
        }

        var service = new LocalDataService(_fixture.DuckDb);

        Assert.Equal(expected, (await service.GetUtilizationEfficiencyAsync(ServerId))!.ProvisioningStatus);
        Assert.Equal(expected, (await service.GetServerMetricsAsync())[ServerId].ProvisioningStatus);
        Assert.Equal(expected, (await service.GetProvisioningTrendAsync(ServerId)).Single(r => r.Day.Date == yesterday).Status);
    }

    // ── seeding ──

    /// <summary>One memory snapshot an hour ago, so the read has a row to answer, and with <paramref name="withGrantSample"/> one
    /// regular-semaphore grant snapshot beside it: 3 waiters, 1 timeout, 2 forced grants, 250 of 1,000 MB granted.</summary>
    private async Task SeedAsync(bool withGrantSample)
    {
        using var readLock = _fixture.DuckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _fixture.DuckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        var at = DateTime.UtcNow.AddHours(-1);
        using (var cmd = _seedConn.CreateCommand())
        {
            cmd.CommandText = @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb,
     target_server_memory_mb, total_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
            void P(object? v) => cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
            P(-790_601L); P(at); P(ServerId); P(ServerName); P(8_192L); P(4_000L); P(4_000L); P(3_000L); P(2_000L); P(512); P(50);
            await cmd.ExecuteNonQueryAsync();
        }

        if (!withGrantSample) return;

        using (var cmd = _seedConn.CreateCommand())
        {
            cmd.CommandText = @"
INSERT INTO memory_grant_stats
    (collection_id, collection_time, server_id, server_name, target_memory_mb, granted_memory_mb, used_memory_mb,
     grantee_count, waiter_count, timeout_error_count_delta, forced_grant_count_delta)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
            void P(object? v) => cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
            P(-790_602L); P(at); P(ServerId); P(ServerName); P(1_000L); P(250L); P(100L); P(2); P(3); P(1L); P(2L);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
