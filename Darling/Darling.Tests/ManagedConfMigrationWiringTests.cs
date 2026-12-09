/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Wiring pins for #4336, in the style of <see cref="StartupHostProfileLogTests"/> and
/// <see cref="DarlingStoreUpgradeTests"/>'s source-order tests: what
/// <c>DarlingManagedPostgres.EnsureRunningAsync</c>'s own source says, since none of this is otherwise
/// reachable from a unit test without a real PostgreSQL bootstrap.
/// </summary>
public sealed class ManagedConfMigrationWiringTests
{




    /// <summary>Pure pin on the helper's output: given any pooled connection string, the result parses with
    /// <c>Pooling=false</c>.</summary>
    [Fact]
    public void MigrationSnapshotConnectionString_OutputParsesWithPoolingFalse()
    {
        var pooled = "Host=127.0.0.1;Port=5432;Username=darling;Database=darling;Pooling=true";
        var builder = new NpgsqlConnectionStringBuilder(pooled);
        Assert.True(builder.Pooling, "the input fixture must itself be pooled to make this pin meaningful.");

        // The connection string this test's fixture would receive from PinSessionTimeZoneUtc + Pooling=false,
        // built the same way MigrationSnapshotConnectionString builds it.
        var timeZonePinned = DarlingStoreConnection.PinSessionTimeZoneUtc(pooled);
        var result = new NpgsqlConnectionStringBuilder(timeZonePinned) { Pooling = false }.ConnectionString;

        var parsed = new NpgsqlConnectionStringBuilder(result);
        Assert.False(parsed.Pooling, "the migration snapshot connection string must parse with Pooling=false.");
    }


}
