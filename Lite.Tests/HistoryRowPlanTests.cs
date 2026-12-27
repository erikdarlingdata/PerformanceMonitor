/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13520: a history row opens its own stored plan, and another one only when its own is not found.</summary>
[Collection("CollectionResetGate")]
public sealed class HistoryRowPlanTests : IDisposable
{
    private const int ServerId = -135_200;
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;

    public HistoryRowPlanTests()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); } catch { /* Best-effort cleanup */ }
    }

    [Fact]
    public async Task ARow_OpensItsOwnStoredPlan_AndAMissingOneIsFlagged()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var newest = new DateTime(2026, 6, 15, 12, 0, 0, DateTimeKind.Unspecified);
        await RowAsync(1, newest.AddHours(-2), "0xOLDER", "<older />");
        await RowAsync(2, newest.AddHours(-1), "0xNEVERSTORED", null);
        await RowAsync(3, newest, "0xNEWER", "<newer />");
        await RowAsync(4, newest.AddHours(1), "0xNEWER", "<elsewhere />", "OtherDb");

        var data = new LocalDataService(_duckDb);
        Task<HistoryRowPlan> ReadAsync(string? planHash) =>
            HistoryRowPlan.FetchAsync(planHash, id => data.GetCachedQueryPlanAsync(ServerId, "0xQ", id, id is null ? null : "Db"));

        Assert.Equal(new HistoryRowPlan("<older />", false), await ReadAsync("0xOLDER"));
        Assert.Equal(new HistoryRowPlan("<newer />", false), await ReadAsync("0xNEWER"));
        Assert.Equal(new HistoryRowPlan("<elsewhere />", true), await ReadAsync("0xNEVERSTORED"));
        Assert.Equal(new HistoryRowPlan("<elsewhere />", false), await ReadAsync(""));
        Assert.Equal(new HistoryRowPlan(null, false), await HistoryRowPlan.FetchAsync("0xOLDER", _ => Task.FromResult<string?>(null)));
    }

    [Fact]
    public async Task AFailedReadOfTheRowsPlan_IsThrown_AndNoOtherPlanIsAskedFor()
    {
        var askedForAnother = false;
        await Assert.ThrowsAsync<InvalidOperationException>(() => HistoryRowPlan.FetchAsync("0xOWN", id =>
        {
            askedForAnother |= id is null;
            return id is null ? Task.FromResult<string?>("<other />") : throw new InvalidOperationException("read failed");
        }));
        Assert.False(askedForAnother);
    }

    [Fact]
    public async Task AFailedStoreRead_AsksTheServer_AndIsThrownWhenTheServerHasNoSuchPlan()
    {
        static Task<string?> Failed() => throw new InvalidOperationException("read failed");
        Assert.Equal("<live />", await HistoryRowPlan.StoredThenLiveAsync("0xOWN", Failed, () => Task.FromResult<string?>("<live />")));
        await Assert.ThrowsAsync<InvalidOperationException>(() => HistoryRowPlan.StoredThenLiveAsync("0xOWN", Failed, () => Task.FromResult<string?>(null)));
        Assert.Null(await HistoryRowPlan.StoredThenLiveAsync(null, Failed, () => Task.FromResult<string?>(null)));
    }

    private async Task RowAsync(long id, DateTime at, string planHash, string? planXml, string database = "Db")
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, query_plan_xml)
VALUES ($1, $2, $3, 'history-row-plan', $6, '0xQ', $4, $5)";
        foreach (var v in new object[] { -id, at, ServerId, planHash, (object?)planXml ?? DBNull.Value, database })
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = v });
        }

        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
