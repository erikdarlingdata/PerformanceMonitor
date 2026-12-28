/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13879: index usage keeps its rows when the readable-secondary role cannot be read, and says that it is not known. A class of
/// its own, because it drops a view of its database.</summary>
public sealed class IndexUsageUnreadRoleTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "IndexUsageUnreadRoleSrv";
    private readonly SharedDuckDbFixture _fixture;
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), "pmlite-indexrole-" + Guid.NewGuid().ToString("N"));

    public IndexUsageUnreadRoleTests(SharedDuckDbFixture fixture)
    {
        _fixture = fixture;
        fixture.ResetData();
        Directory.CreateDirectory(_configDir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task ARoleThatCannotBeRead_KeepsTheIndexRows_AndIsNotKnown()
    {
        var servers = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        servers.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        var service = new LocalDataService(_fixture.DuckDb);
        await ExecAsync(@"INSERT INTO index_object_stats
            (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name, database_id, schema_name, object_id,
             table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows, user_seeks, user_scans, user_lookups, user_updates)
            VALUES (-1,$1,$2,'s',$1,'Db',7,'dbo',100,'T',2,'IX_Unread','NONCLUSTERED',1,1,1000,0,0,0,0)", DateTime.UtcNow.AddHours(-1), serverId);

        async Task<(int Usage, string? UsageNote, int Detail, string? DetailNote)> ReadAsync()
        {
            using var usage = JsonDocument.Parse(await McpObjectStatsTools.GetIndexUsage(service, servers, ServerName));
            var root = usage.RootElement;
            var detail = await service.GetObjectIndexDetailWithNoteAsync(serverId, "Db", "dbo", "T");
            return (root.TryGetProperty("indexes", out var rows) ? rows.GetArrayLength() : 0,
                root.TryGetProperty(ReadableSecondaryIndexUsage.NoteKey, out var note) ? note.GetString() : null,
                detail.Rows.Count, detail.SecondaryNote);
        }

        Assert.Equal((1, (string?)null, 1, (string?)null), await ReadAsync());

        await ExecAsync("DROP VIEW v_dag_link_states");
        var unread = await ReadAsync();
        Assert.Equal((1, 1), (unread.Usage, unread.Detail));
        Assert.NotNull(unread.UsageNote);
        Assert.Equal(unread.UsageNote, unread.DetailNote);
        Assert.DoesNotContain(unread.UsageNote, new[] { ReadableSecondaryIndexUsage.Note, ReadableSecondaryIndexUsage.RecentNote });
    }

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _fixture.DuckDb.AcquireReadLock();
        using var connection = _fixture.DuckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync();
    }
}
