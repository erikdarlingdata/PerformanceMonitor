/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#11061, V350: the slicer's per-hour rollup table and the built table's stamp column. The rows it holds and how the read and the
/// tick use them are <see cref="QueryStoreSlicerHourRollupLiveTests"/>'s.</summary>
public sealed class QueryStoreSlicerHourRollupRungTests
{
    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == QueryStoreSlicerHourRollup.Version);
        Assert.Equal(350, rung.Version);
        Assert.Equal("query-store-slicer-hour-rollup", rung.Name);
        Assert.Equal(QueryStoreSlicerHourRollup.MigrationSql, rung.Sql);
    }
}
