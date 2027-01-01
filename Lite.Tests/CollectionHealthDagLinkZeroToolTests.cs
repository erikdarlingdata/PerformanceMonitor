/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12396: the availability group collectors and their distributed link collectors store nothing on a server without the
/// feature, and get_collection_health counted them among the collectors that need a look beside a HEALTHY band. They read as
/// an explained zero, named in the default call, a collector that stored rows and then stored none still reads as
/// stopped, and the default call cuts output_finding at a word boundary.
/// </summary>
public sealed class CollectionHealthDagLinkZeroToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "DagLinkZeroSrv";

    private static readonly string[] FeatureCollectors =
    {
        "ag_replica_states", "ag_database_replica_states", "dag_link_states", "dag_link_db_states",
    };

    private readonly int _serverId;
    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public CollectionHealthDagLinkZeroToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-daglinkzero-" + Guid.NewGuid().ToString("N"));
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

    [Fact]
    public async Task CollectorsOfAFeatureTheServerLacks_ReadAsAnExplainedZero_AndAreOnlyNamedInTheDefaultCall()
    {
        await SeedRunsAsync("wait_stats", 40);
        await SeedRunsAsync("running_jobs", 0);
        foreach (var name in FeatureCollectors)
        {
            await SeedRunsAsync(name, 0);
        }

        var cutRoot = await ReadAsync(fullDetail: false);
        var whole = Rows(await ReadAsync(fullDetail: true));
        var jobsFinding = whole["running_jobs"].GetProperty("output_finding").GetString();
        Assert.False(string.IsNullOrWhiteSpace(jobsFinding));

        var jobsRuns = whole["running_jobs"].GetProperty("total_runs").GetInt64();
        var findings = new HashSet<string?>();
        foreach (var name in FeatureCollectors)
        {
            var row = whole[name];
            var finding = row.GetProperty("output_finding").GetString();
            var runs = row.GetProperty("total_runs").GetInt64();
            Assert.Equal("HEALTHY", row.GetProperty("status").GetString());

            /* The row carries the shared formatter's answer for its own collector name and counts. */
            Assert.Equal(
                CollectorHealthClassifier.FormatOutputFindingForCollector(
                    name, row.GetProperty("rows_stored").GetInt64(), runs, row.GetProperty("denied_since_last_success").GetBoolean(),
                    row.GetProperty("note_count").GetInt64(), faultedRuns: 0),
                finding);

            /* Same run count as a zero-normal collector, and not that collector's sentence or the generic snapshot one. */
            Assert.Equal(jobsRuns, runs);
            Assert.NotEqual(jobsFinding, finding);
            Assert.NotEqual(
                CollectorHealthClassifier.FormatOutputFinding(0, runs, deniedSinceLastSuccess: false, noteCount: 0, faultedRuns: 0, isEventCollector: false),
                finding);
            findings.Add(finding);
        }

        Assert.Single(findings);

        /* None needs a look, so the default call names them and gives no row. */
        Assert.Empty(cutRoot.GetProperty("collectors").EnumerateArray());
        Assert.Equal(
            FeatureCollectors.Append("running_jobs").Order(StringComparer.Ordinal),
            cutRoot.GetProperty("healthy_zero_rows_collectors").EnumerateArray().Select(n => n.GetString()!).Order(StringComparer.Ordinal));
    }

    [Fact]
    public void TheFeatureCollectorList_NamesOnlyRealCollectors_ThatAreStillJudgedForStopping()
    {
        var catalog = new HashSet<string>(CollectorCatalog.All.Select(c => c.Name), StringComparer.OrdinalIgnoreCase);

        Assert.NotEmpty(CollectorHealthClassifier.EmptyWithoutFeatureCollectorNamesForPinning);
        foreach (var name in CollectorHealthClassifier.EmptyWithoutFeatureCollectorNamesForPinning)
        {
            Assert.Contains(name, catalog);
            Assert.True(CollectorHealthClassifier.IsEmptyWithoutFeatureCollector(name), name);
            Assert.True(CollectorHealthClassifier.IsZeroAnswerNormal(name), name);
            Assert.False(CollectorHealthClassifier.IsZeroNormalCollector(name), name);
            Assert.False(CollectorHealthClassifier.IsEventCollector(name), name);
            Assert.True(CollectorHealthClassifier.CanProduceThenStop(name), name);
        }
    }

    [Theory]
    [InlineData("ag_replica_states")]
    [InlineData("ag_database_replica_states")]
    [InlineData("dag_link_states")]
    [InlineData("dag_link_db_states")]
    public async Task CollectorThatStoredRowsAndNowStoresNone_StillReadsAsStopped(string collector)
    {
        await SeedRunsAsync("wait_stats", 40);
        for (var i = 0; i < 4; i++)
        {
            await SeedLogAsync(collector, DateTime.UtcNow.AddMinutes(-310 - i * 30), 5);
        }

        await SeedRunsAsync(collector, 0);

        var row = Rows(await ReadAsync(fullDetail: false))[collector];

        Assert.NotEqual("HEALTHY", row.GetProperty("status").GetString());
        Assert.True(row.GetProperty("regressed_from_productive").GetBoolean());
    }

    [Fact]
    public async Task OutputFinding_CutByTheDefaultCall_EndsAtAWholeWord()
    {
        await SeedRunsAsync("wait_stats", 40);
        await SeedRunsAsync("database_scoped_config", 0);

        var cut = Rows(await ReadAsync(fullDetail: false))["database_scoped_config"];
        var shown = cut.GetProperty("output_finding").GetString()!;
        var full = Rows(await ReadAsync(fullDetail: true))["database_scoped_config"].GetProperty("output_finding").GetString()!;

        Assert.True(cut.GetProperty("output_finding_truncated").GetBoolean());
        var kept = 0;
        while (kept < shown.Length && kept < full.Length && shown[kept] == full[kept])
        {
            kept++;
        }

        Assert.InRange(kept, 1, full.Length - 1);
        Assert.True(char.IsWhiteSpace(full[kept]), "the cut text stops mid-word");
    }

    private static Dictionary<string, JsonElement> Rows(JsonElement root) =>
        root.GetProperty("collectors").EnumerateArray().ToDictionary(c => c.GetProperty("collector").GetString()!);

    private async Task<JsonElement> ReadAsync(bool fullDetail)
    {
        var json = await McpHealthTools.GetCollectionHealth(new LocalDataService(_duckDb), _serverManager, ServerName, fullDetail);
        return JsonDocument.Parse(json).RootElement;
    }

    private async Task SeedRunsAsync(string collector, int rowsCollected)
    {
        var now = DateTime.UtcNow;
        for (var i = 0; i < 6; i++)
        {
            await SeedLogAsync(collector, now.AddMinutes(-i * 30 - 2), rowsCollected);
        }
    }

    private async Task SeedLogAsync(string collector, DateTime collectionTimeUtc, int rowsCollected)
    {
        using var readLock = _duckDb.AcquireReadLock();
        _seedConn ??= await OpenAsync();
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 50, 'SUCCESS', NULL, $6, 40, 10)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = rowsCollected });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<DuckDBConnection> OpenAsync()
    {
        var connection = new DuckDBConnection(_duckDb.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }
}
