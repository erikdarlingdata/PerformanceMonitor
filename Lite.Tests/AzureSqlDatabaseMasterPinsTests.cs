/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// A logical server's <c>master</c> has no service objective to resize: Server Inventory and the 7-day trend say N/A, and
/// the constant that finds it is the collector's stored edition.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class AzureSqlDatabaseMasterPinsTests
{
    internal static IDataReader FleetRow(int engineEdition, string edition, long cpuSamples = 288, int? totalMemoryMb = null, int? bufferPoolMb = null, string? agReplicaRole = null, int? targetMemoryMb = null)
    {
        var table = new DataTable();
        table.Columns.Add("server_id", typeof(int));
        table.Columns.Add("avg_cpu_pct", typeof(decimal));
        table.Columns.Add("total_storage_gb", typeof(decimal));
        table.Columns.Add("idle_db_count", typeof(int));
        table.Columns.Add("max_cpu_pct", typeof(decimal));
        table.Columns.Add("p95_cpu_pct", typeof(decimal));
        table.Columns.Add("max_workers_count", typeof(int));
        table.Columns.Add("current_workers_count", typeof(int));
        table.Columns.Add("max_grant_waiters", typeof(long));
        table.Columns.Add("grant_timeouts", typeof(long));
        table.Columns.Add("forced_grants", typeof(long));
        table.Columns.Add("grant_utilization_pct", typeof(decimal));
        table.Columns.Add("engine_edition", typeof(int));
        table.Columns.Add("edition", typeof(string));
        table.Columns.Add("total_physical_memory_mb", typeof(int));
        table.Columns.Add("buffer_pool_mb", typeof(int));
        table.Columns.Add("mem_time", typeof(DateTime));
        table.Columns.Add("alloc_mb", typeof(decimal));
        table.Columns.Add("free_mb", typeof(decimal));
        table.Columns.Add("cpu_samples", typeof(long));
        table.Columns.Add("total_server_memory_mb", typeof(int));
        table.Columns.Add("ag_replica_role", typeof(string));
        table.Columns.Add("target_server_memory_mb", typeof(int));
        table.Rows.Add(1, 6m, 20m, 1, 8m, 7m, DBNull.Value, DBNull.Value, 0L, 0L, 0L, 0m, engineEdition, edition,
            (object?)totalMemoryMb ?? DBNull.Value, (object?)bufferPoolMb ?? DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, cpuSamples, (object?)totalMemoryMb ?? DBNull.Value, (object?)agReplicaRole ?? DBNull.Value, (object?)targetMemoryMb ?? DBNull.Value);
        var reader = table.CreateDataReader();
        Assert.True(reader.Read());
        return reader;
    }

    [Fact]
    public void FleetProvisioningStatusFor_LogicalServerMaster_GetsNotApplicable()
    {
        using var master = (System.Data.Common.DbDataReader)FleetRow(5, "Azure SQL Database (System)");
        using var userDatabase = (System.Data.Common.DbDataReader)FleetRow(5, "Azure SQL Database (General Purpose)");

        Assert.Equal(ProvisioningVerdict.NotApplicable, LocalDataService.FleetProvisioningStatusFor(master));
        Assert.Equal(ProvisioningVerdict.OverProvisioned, LocalDataService.FleetProvisioningStatusFor(userDatabase));
    }

    [Fact]
    public void ProvisioningTrendRow_ShowsNotApplicableAsTheCardDoes()
    {
        Assert.Equal(ProvisioningVerdict.NotApplicableLabel, new ProvisioningTrendRow { Status = ProvisioningVerdict.NotApplicable }.StatusDisplay);
        Assert.Equal("Over provisioned", new ProvisioningTrendRow { Status = ProvisioningVerdict.OverProvisioned }.StatusDisplay);
    }
}
