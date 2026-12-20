/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7731: the Viewer's Top Query Shapes grid names the database. The name when the row has one, else <c>database &lt;id&gt;</c> with the id
/// printed plainly (no thousands separator: an oid is an identifier, not a count). The per-database counters grid names its rows here too (#12246).
/// </summary>
public class ViewerPostgresDatabaseNameTests
{
    private static DarlingPgStatementReader.PgStatementRow Row(long databaseId, string? databaseName) => new(
        QueryId: 1, DatabaseId: databaseId, Calls: 3, TotalExecTimeMs: 4, RowsReturned: 5, MaxExecTimeMs: 6.0,
        SharedBlocksHit: 1, SharedBlocksRead: 1, StorageBlocksRead: null, OrcacheBlocksHit: null,
        TempBlocksRead: 0, TempBlocksWritten: 0, WalBytes: null, MaxPeakMemBytes: null,
        DatabaseName: databaseName);

    [Fact]
    public void ARowWithAName_ShowsTheName()
    {
        Assert.Equal("appdb", PgDisplay.Statement(Row(16384, "appdb")).DatabaseId);
    }

    [Fact]
    public void ARowWithoutAName_ShowsDatabaseAndThePlainId()
    {
        Assert.Equal("database 16384", PgDisplay.Statement(Row(16384, null)).DatabaseId);
    }

    private static DarlingPgDatabaseReader.PgDatabaseRow CounterRow(string? databaseName) => new(
        DatabaseName: databaseName, XactCommit: 10, XactRollback: 1, BlksRead: 5, BlksHit: 50,
        TempFiles: 2, TempBytes: 4096, Deadlocks: 0, StatsResetCount: 0, CounterRewindCount: 0,
        StatsReset: null, SampleCount: 12, FirstSampleAt: null, LastSampleAt: null, PeakNumbackends: 3);

    /// <summary>#12246: the per-database counters grid shows PostgreSQL's NULL-name shared relations row under the MCP reads' label.</summary>
    [Fact]
    public void TheCountersRowWithoutAName_ShowsTheSharedRelationsLabel()
    {
        Assert.Equal(DarlingPgDatabaseReader.SharedRelationsLabel, PgDisplay.Database(CounterRow(null)).DatabaseName);
    }

    [Fact]
    public void TheCountersRowWithAName_ShowsTheName()
    {
        Assert.Equal("appdb", PgDisplay.Database(CounterRow("appdb")).DatabaseName);
    }

    /// <summary>A database may legally be named like the label, so only the NULL-name row is the shared relations row.</summary>
    [Fact]
    public void OnlyTheNullNamedCountersRow_IsTheSharedRelationsRow()
    {
        Assert.True(PgDisplay.Database(CounterRow(null)).IsSharedRelations);
        Assert.False(PgDisplay.Database(CounterRow("appdb")).IsSharedRelations);

        var lookalike = PgDisplay.Database(CounterRow(DarlingPgDatabaseReader.SharedRelationsLabel));
        Assert.Equal(DarlingPgDatabaseReader.SharedRelationsLabel, lookalike.DatabaseName);
        Assert.False(lookalike.IsSharedRelations);
    }
}
