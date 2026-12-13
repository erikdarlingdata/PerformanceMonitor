/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: the store reads one drill-down pass runs stay bounded whatever the number of bad actor results is. Each bad actor's plan
/// analysis read the server's edition and MAXDOP again, and looked its plan handle up over every archived file of the query statistics.
/// The store here is the shape of the field case: the older rows archived to Parquet by a reset, the window's rows hot after it.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class DrillDownPassReadsTests : IDisposable
{
    private const int ServerId = -112_461;
    private const string ServerName = "drill-pass-reads";
    private const string Database = "DrillDb";

    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly ArchiveService _archiver;
    private long _nextId = 1;

    public DrillDownPassReadsTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        var archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _archiver = new ArchiveService(_duckDb, archiveDir);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = WindowEnd.AddHours(-4),
        TimeRangeEnd = WindowEnd,
    };

    private static AnalysisFinding BadActor(string hash) => new()
    {
        RootFactKey = "BAD_ACTOR_" + hash,
        StoryPath = "BAD_ACTOR_" + hash,
        PathKeys = ["BAD_ACTOR_" + hash],
        Severity = 1.0,
        DatabaseName = Database,
    };

    [Fact]
    public async Task FiveBadActors_ReadTheServerMetadataOnce_AndEachFetchesItsOwnNewestHandle()
    {
        await _duckDb.InitializeFromTemplateAsync();

        /* Older than the window, then archived: A has an older handle than its window row, B has only this one. */
        await SeedQueryStatsAsync("0xA", "A0", 100, 200, WindowEnd.AddDays(-10));
        await SeedQueryStatsAsync("0xB", "B0", 300, 400, WindowEnd.AddDays(-10));
        Assert.True(await _archiver.ArchiveAllAndResetAsync(), "the reset did not run");

        /* The window's rows are hot after the reset. A also has a row after the window end, the newest of all, as an anchored pass sees it. */
        await SeedQueryStatsAsync("0xA", "A1", 10, 20, WindowEnd.AddMinutes(-30));
        await SeedQueryStatsAsync("0xA", "A2", 11, 21, WindowEnd.AddMinutes(30));
        await SeedQueryStatsAsync("0xC", "C1", 30, 40, WindowEnd.AddMinutes(-20));
        await SeedQueryStatsAsync("0xD", "D1", 50, 60, WindowEnd.AddMinutes(-10));
        await SeedQueryStatsAsync("0xE", "E1", 70, 80, WindowEnd.AddMinutes(-5));
        await SeedServerPropertiesAsync();

        var fetcher = new RecordingFetcher();
        var statements = new List<(string Key, string Sql)>();
        var collector = new DrillDownCollector(_duckDb, fetcher) { StatementObserver = (key, sql) => statements.Add((key, sql)) };
        var findings = new[] { "0xA", "0xB", "0xC", "0xD", "0xE" }.Select(BadActor).ToList();

        await collector.EnrichFindingsAsync(findings, Context());

        /* Each hash's newest row decides its handle, wherever the row is: the one after the window, the in-window ones, and the one only the archive holds. */
        Assert.Equal(
            ["statement A2 11 21", "statement B0 300 400", "statement C1 30 40", "statement D1 50 60", "statement E1 70 80"],
            fetcher.Calls);

        /* The pass read the metadata once, not once per bad actor. */
        Assert.Equal(1, statements.Count(s => s.Key == "server_metadata"));

        /* One read of the window's rows, on the hot table, answers every bad actor's detail and handle. B, which has no row in the window, is widened
           to the history in one more read, the only one over the archive view. */
        var detail = statements.Where(s => s.Key == "bad_actor_query").ToList();
        Assert.Single(detail);
        Assert.DoesNotContain("v_query_stats", detail[0].Sql, StringComparison.Ordinal);
        var lookups = statements.Where(s => s.Key == "plan_handle_lookup").ToList();
        Assert.Single(lookups);
        Assert.Contains("v_query_stats", lookups[0].Sql, StringComparison.Ordinal);
    }

    private async Task SeedQueryStatsAsync(string hash, string planHandle, int statementStart, int statementEnd, DateTime collectionTime)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     statement_start_offset, statement_end_offset, creation_time, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 10, 500000, 1000000, 1000, 0, 'SELECT 1')";
        cmd.Parameters.Add(new DuckDBParameter { Value = -_nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = Database });
        cmd.Parameters.Add(new DuckDBParameter { Value = hash });
        cmd.Parameters.Add(new DuckDBParameter { Value = planHandle + "P" });
        cmd.Parameters.Add(new DuckDBParameter { Value = planHandle });
        cmd.Parameters.Add(new DuckDBParameter { Value = statementStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = statementEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime.AddDays(-1) });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task SeedServerPropertiesAsync()
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, cpu_count, physical_memory_mb, engine_edition)
VALUES (-1, $1, $2, $3, 'Enterprise Edition', '16.0.4215.2', 'RTM', 16, 65536, 3)";
        cmd.Parameters.Add(new DuckDBParameter { Value = WindowEnd.AddHours(-1) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private const string EmptyPlan =
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\"><BatchSequence><Batch><Statements/></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>Records each fetch as <c>statement &lt;handle&gt; &lt;start&gt; &lt;end&gt;</c> and answers a plan the parser accepts.</summary>
    private sealed class RecordingFetcher : IPlanFetcher
    {
        public List<string> Calls { get; } = [];

        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken)
        {
            Calls.Add($"batch {planHandle}");
            return Task.FromResult<string?>(EmptyPlan);
        }

        public Task<string?> FetchStatementPlanXmlAsync(
            int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken)
        {
            Calls.Add($"statement {planHandle} {statementStartOffset} {statementEndOffset}");
            return Task.FromResult<string?>(EmptyPlan);
        }
    }
}
