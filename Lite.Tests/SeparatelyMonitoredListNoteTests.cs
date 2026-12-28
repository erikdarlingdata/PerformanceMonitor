using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// A master target's own Blocking and Deadlocks lists keep its server-wide rows while the card counts skip the
/// separately monitored databases' events, so those lists carry one explanatory note, only when the same list the
/// counts use is non-empty.
/// </summary>
[Collection(SeparatelyMonitoredProviderCollection.Name)]
public class SeparatelyMonitoredListNoteTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly SharedDuckDbFixture _fixture;

    private const int MasterWithSiblings = -4925_01;
    private const int MasterAlone = -4925_02;
    private const int SqlServerTarget = -4925_03;

    public SeparatelyMonitoredListNoteTests(SharedDuckDbFixture fixture)
    {
        _fixture = fixture;
        AnalysisService.SeparatelyMonitoredDatabasesProvider = id =>
            id == MasterWithSiblings ? new[] { "GP", "HS" } : null;
    }

    public void Dispose() => AnalysisService.SeparatelyMonitoredDatabasesProvider = null;

    [Fact]
    public void Note_Shown_For_A_Master_With_Siblings()
    {
        Assert.Equal(AzureMasterScope.SeparatelyMonitoredListNote, SeparatelyMonitoredScope.ListNote(MasterWithSiblings));
    }

    [Theory]
    [InlineData(MasterAlone)]
    [InlineData(SqlServerTarget)]
    public void Note_Absent_For_A_Master_Without_Siblings_And_For_SqlServer(int serverId)
    {
        Assert.Null(SeparatelyMonitoredScope.ListNote(serverId));
    }

    [Fact]
    public void Note_Absent_When_The_Provider_Throws()
    {
        AnalysisService.SeparatelyMonitoredDatabasesProvider = _ => throw new InvalidOperationException("lookup failed");
        Assert.Null(SeparatelyMonitoredScope.ListNote(MasterWithSiblings));
    }

    [Fact]
    public void Mcp_Reply_Field_Carries_The_Note_Only_When_Listed()
    {
        var with = JsonSerializer.Serialize(new { separately_monitored_note = SeparatelyMonitoredScope.ListNote(MasterWithSiblings) });
        var without = JsonSerializer.Serialize(new { separately_monitored_note = SeparatelyMonitoredScope.ListNote(MasterAlone) });
        Assert.Contains(AzureMasterScope.SeparatelyMonitoredListNote, with);
        Assert.Contains("\"separately_monitored_note\":null", without);
    }

    [Fact]
    public async Task TrendsAndStats_CarryTheNote_OnlyWithSiblings()
    {
        const string serverName = "ListNoteTrendSrv";
        _fixture.ResetData();
        var configDir = Path.Combine(Path.GetTempPath(), "pmlite-listnote-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(configDir);
        try
        {
            var serverManager = new ServerManager(configDir);
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = serverName, IsEnabled = true };
            serverManager.AddServer(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
            var service = new LocalDataService(_fixture.DuckDb);

            Seed(serverId, serverName);

            static string? Note(string json) => JsonDocument.Parse(json).RootElement.GetProperty("separately_monitored_note").GetString();
            foreach (var siblings in new[] { new[] { "GP" }, null })
            {
                AnalysisService.SeparatelyMonitoredDatabasesProvider = id => id == serverId ? siblings : null;
                var expected = siblings is null ? null : AzureMasterScope.SeparatelyMonitoredListNote;
                Assert.Equal(expected, Note(await McpBlockingTools.GetBlockingTrend(service, serverManager, serverName)));
                Assert.Equal(expected, Note(await McpBlockingTools.GetDeadlockTrend(service, serverManager, serverName)));
                Assert.Equal(expected, Note(await McpHealthTools.GetBlockingStats(service, serverManager, serverName)));
                /* The trend's filter leaves the separate database out for "master". The stats' deadlocks are never filtered. */
                Assert.Equal(expected, Note(await McpBlockingTools.GetBlockingTrend(service, serverManager, serverName, database_name: "GP")));
                Assert.Null(Note(await McpBlockingTools.GetBlockingTrend(service, serverManager, serverName, database_name: "master")));
                Assert.Equal(expected, Note(await McpHealthTools.GetBlockingStats(service, serverManager, serverName, database_name: "master")));
            }

            /* The snapshots skip the separate database, so a trend that they alone answer has no such note. The deadlocks still have it. */
            AnalysisService.SeparatelyMonitoredDatabasesProvider = id => id == serverId ? new[] { "GP" } : null;
            SwapReportsForASnapshot(serverId, serverName);
            var snapshots = await McpBlockingTools.GetBlockingTrend(service, serverManager, serverName);
            Assert.Equal(BlockingWaits.SnapshotSource, JsonDocument.Parse(snapshots).RootElement.GetProperty("source").GetString());
            Assert.Null(Note(snapshots));
            Assert.NotNull(Note(await McpBlockingTools.GetDeadlockTrend(service, serverManager, serverName)));
        }
        finally
        {
            try { Directory.Delete(configDir, recursive: true); } catch (IOException) { /* temp dir */ }
        }
    }

    /// <summary>Two blocked process reports, one from the separately monitored GP and one from master, and one deadlock in GP.</summary>
    private void Seed(int serverId, string serverName)
    {
        var at = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-20), DateTimeKind.Unspecified);
        using var readLock = _fixture.DuckDb.AcquireReadLock();
        using var connection = _fixture.DuckDb.CreateConnection();
        connection.Open();
        foreach (var (id, database) in new[] { (1L, "GP"), (2L, "master") })
        {
            Exec(connection, @"
INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms)
VALUES ($1, $2, $3, $4, $5, $6, 70, 90, 8000)", id, at, serverId, serverName, at, database);
        }

        Exec(connection, @"
INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, deadlock_graph_xml)
VALUES ($1, $2, $3, $4, $5, 'p0', $6)", 3L, at, serverId, serverName, at,
            "<deadlock><victim-list><victimProcess id=\"p0\"/></victim-list><process-list><process id=\"p0\" currentdbname=\"GP\"/></process-list></deadlock>");
    }

    private void SwapReportsForASnapshot(int serverId, string serverName)
    {
        var at = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-20), DateTimeKind.Unspecified);
        using var readLock = _fixture.DuckDb.AcquireReadLock();
        using var connection = _fixture.DuckDb.CreateConnection();
        connection.Open();
        Exec(connection, "DELETE FROM blocked_process_reports WHERE server_id = $1", serverId);
        Exec(connection, @"
INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, monitor_loop, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, blocking_status)
VALUES ($1, $2, $3, $4, 1, $5, 'HS', 70, 60, 12000, 'suspended')", 4L, at, serverId, serverName, at);
    }

    private static void Exec(DuckDBConnection connection, string sql, params object[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        command.ExecuteNonQuery();
    }
}

/// <summary>Every test class that sets the process-wide separately-monitored provider shares one serial collection.</summary>
[CollectionDefinition(SeparatelyMonitoredProviderCollection.Name, DisableParallelization = true)]
public sealed class SeparatelyMonitoredProviderCollection
{
    public const string Name = "SeparatelyMonitoredProvider";
}
