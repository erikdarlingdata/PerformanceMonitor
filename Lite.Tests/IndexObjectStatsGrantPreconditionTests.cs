/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Lite.Tests;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10202: on Azure SQL Database an index_object_stats read in a database whose user lacks VIEW DEFINITION came back empty with no
/// error, so the run was SUCCESS with 0 rows and get_table_index_sizes and get_index_usage answered <c>empty</c>. The read of that
/// database is now a failure naming the grant, and the reads answer <c>precondition</c> from the run that recorded it.
/// </summary>
public sealed class IndexObjectStatsGrantPreconditionTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "GrantPreconditionSrv";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;

    public IndexObjectStatsGrantPreconditionTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-grant-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    /// <summary>The batch's two result sets as the Azure per-database read sees them: the (empty) index rows, then the grant probe.</summary>
    private static DataTableReader AzureBatch(int? hasViewDefinition)
    {
        var set = new DataSet();
        var rows = set.Tables.Add("rows");
        rows.Columns.Add("sqlserver_start_time", typeof(DateTime));
        var probe = set.Tables.Add("probe");
        probe.Columns.Add("has_view_definition", typeof(int));
        probe.Columns.Add("database_user", typeof(string));
        probe.Columns.Add("database_name", typeof(string));
        probe.Columns.Add("login_name", typeof(string));
        probe.Rows.Add(hasViewDefinition is null ? DBNull.Value : hasViewDefinition.Value, "monitor_user", "Sales]DB", "monitor_login");
        return set.CreateDataReader();
    }

    [Fact]
    public async Task AzureDatabaseWithoutViewDefinition_IsAFailedDatabaseNamingTheGrant_NotAnEmptyOne()
    {
        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator(), isAzureSqlDb: true);

        using var reader = AzureBatch(hasViewDefinition: 0);
        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            async () => await IndexObjectStatsCollector.Instance.ReadAsync(reader, context, CancellationToken.None));

        Assert.Equal("Sales]DB", ex.DatabaseName);
        Assert.Contains("GRANT VIEW DEFINITION TO [monitor_user];", ex.Message, StringComparison.Ordinal);
        Assert.Contains("database [Sales]]DB]", ex.Message, StringComparison.Ordinal);

        /* The other fix: one membership per logical server, in master, naming the login (Microsoft's ##MS_DefinitionReader## gives
           VIEW DEFINITION in every database where the login has a user). */
        Assert.Contains("##MS_DefinitionReader##", ex.Message, StringComparison.Ordinal);
        Assert.Contains("[monitor_login]", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AContainedUserWithNoLogin_IsOfferedOnlyTheGrant()
    {
        var message = new AzureDatabaseGrantMissingException("Sales", "contained_user", "").Message;

        Assert.Contains("GRANT VIEW DEFINITION TO [contained_user];", message, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SERVER ROLE", message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(null)]
    public async Task AzureDatabaseWithTheGrant_ThatHasNoTables_IsStillATrueEmpty(int? hasViewDefinition)
    {
        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator(), isAzureSqlDb: true);

        using var reader = AzureBatch(hasViewDefinition);
        var rows = await IndexObjectStatsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Empty(rows);
    }

    [Fact]
    public async Task TheReads_AnswerPrecondition_WithTheGrant_WhenTheNewestRunRecordedIt()
    {
        var service = new LocalDataService(_duckDb);
        var grant = new AzureDatabaseGrantMissingException("Sales", "monitor_user").Message;
        await SeedCollectionLogAsync("PERMISSIONS", grant);

        foreach (var answer in new[]
        {
            await McpObjectStatsTools.GetTableIndexSizes(service, _serverManager, ServerName),
            await McpObjectStatsTools.GetIndexUsage(service, _serverManager, ServerName),
        })
        {
            var root = JsonDocument.Parse(answer).RootElement;
            Assert.Equal("precondition", root.GetProperty("status").GetString());
            Assert.Contains("GRANT VIEW DEFINITION TO [monitor_user];", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task GetObjectUsage_AnswersPrecondition_WithTheGrant_WhenTheNewestRunRecordedItAndNothingElseIsStored()
    {
        var service = new LocalDataService(_duckDb);
        var grant = new AzureDatabaseGrantMissingException("Sales", "monitor_user").Message;
        await SeedCollectionLogAsync("PERMISSIONS", grant);

        var answer = await McpObjectUsageTools.GetObjectUsage(service, _serverManager, ServerName, "Sales", 90, 100, 0, DateTime.UtcNow);

        var root = JsonDocument.Parse(answer).RootElement;
        Assert.Equal("precondition", root.GetProperty("status").GetString());
        Assert.Contains("GRANT VIEW DEFINITION TO [monitor_user];", root.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    private async Task SeedCollectionLogAsync(string status, string errorMessage)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, error_message, rows_collected)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
        cmd.Parameters.Add(new DuckDBParameter { Value = 910202L });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = "index_object_stats" });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        cmd.Parameters.Add(new DuckDBParameter { Value = errorMessage });
        cmd.Parameters.Add(new DuckDBParameter { Value = 0 });
        await cmd.ExecuteNonQueryAsync();
    }
}
