/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows.Controls;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: a grid whose only message is its empty text says why it is empty, not that nothing happened.</summary>
[Collection("application-theme")]
public sealed class LiteGridNoteTests : IClassFixture<SharedDuckDbFixture>
{
    private const string Own = "No active queries in this window.";
    private const int ServerId = 4931;

    private readonly SharedDuckDbFixture _fixture;

    public LiteGridNoteTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _fixture = fixture;
    }

    private async Task LogAsync(long id, string collector, TimeSpan ago)
    {
        using var readLock = _fixture.DuckDb.AcquireReadLock();
        using var connection = _fixture.DuckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
VALUES ($1, $2, 'server', $3, $4, 'SUCCESS')";
        cmd.Parameters.Add(new DuckDBParameter { Value = id });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow - ago, DateTimeKind.Unspecified) });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<string?> TextAsync()
    {
        var note = await ServerTab.ReadGridNoteAsync(
            new LocalDataService(_fixture.DuckDb), ServerId, "server", false, "query_snapshots",
            default, 0, CollectorEngineCapability.UnknownEngineEdition);

        return StaTestThread.Run(() =>
        {
            var grid = new DataGrid();
            var cell = new Grid();
            cell.Children.Add(grid);

            /* The note is already read, so the task is done when it returns. */
            ServerTab.ShowGridNoteAsync(grid, 0, Own, () => Task.FromResult(note)).GetAwaiter().GetResult();
            return EmptyState.GetText(grid);
        });
    }

    [Fact]
    public async Task ACollectorThatNeverRanSaysSo()
    {
        await LogAsync(1, "wait_stats", TimeSpan.FromDays(30));
        await LogAsync(2, "wait_stats", TimeSpan.FromMinutes(1));

        Assert.Contains("query_snapshots collector has never run", await TextAsync(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACollectorThatRanKeepsTheGridsOwnText()
    {
        await LogAsync(1, "query_snapshots", TimeSpan.FromMinutes(1));

        Assert.Equal(Own, await TextAsync());
    }
}
