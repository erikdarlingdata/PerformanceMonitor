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
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11388: after an upgrade moves the derived Query Store files to a new format, the maintenance loop's startup step builds the
/// current files once, instead of the plan-regression cost read using raw rows until the hourly archive pass is first due. It runs
/// only when a source has no file in the current format.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class QueryStoreDerivedStartupTests : IDisposable
{
    private const string StepName = "query_store_derived_startup";

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public QueryStoreDerivedStartupTests()
    {
        Directory.CreateDirectory(_tempDir);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private string WriteQueryStoreSource()
    {
        var path = Path.Combine(_archiveDir, "202610_query_store_stats.parquet").Replace("\\", "/");
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText =
            "CREATE TABLE s (server_id INTEGER, database_name VARCHAR, query_id BIGINT, plan_id BIGINT, replica_role VARCHAR, " +
            "runtime_stats_interval_id BIGINT, first_execution_time TIMESTAMP, execution_type_desc VARCHAR, collection_time TIMESTAMP, " +
            "execution_count BIGINT, collection_id BIGINT, query_plan_hash VARCHAR, avg_cpu_time_us BIGINT, avg_duration_us BIGINT, " +
            "avg_rowcount BIGINT, last_execution_time TIMESTAMP, is_forced_plan BOOLEAN, force_failure_count BIGINT); " +
            "INSERT INTO s VALUES (1, 'db1', 1, 1, NULL, 10, TIMESTAMP '2026-10-01 00:00:00', 'Regular', TIMESTAMP '2026-10-01 10:00:00', " +
            "5, 1, 'h1', 100, 5, 6, TIMESTAMP '2026-10-01 09:50:00', false, 0); " +
            $"COPY s TO '{path}' (FORMAT PARQUET)";
        cmd.ExecuteNonQuery();
        return path;
    }

    /// <summary>A file the previous format left: the current name with its format part changed, so it matches no source.</summary>
    private string WriteOlderFormatFile(string source)
    {
        var current = QueryStoreDerivedFiles.DerivedNameFor(source)!;
        var older = current.Replace("." + QueryStoreDerivedFiles.FormatVersion + ".", ".v3.", StringComparison.Ordinal);
        Assert.NotEqual(current, older);
        var folder = QueryStoreDerivedFiles.FolderFor(_archiveDir);
        Directory.CreateDirectory(folder);
        var path = Path.Combine(folder, older);
        File.WriteAllText(path, "an older format's file");
        return path;
    }

    private (CollectionBackgroundService.HousekeepingStep Step, CapturedLog Log) NewStep()
    {
        var log = new CapturedLog();
        var archive = new ArchiveService(_duckDb, _archiveDir, log);
        var service = new CollectionBackgroundService(null!, _duckDb, archiveService: archive);
        var step = service.BuildHousekeepingLoops().Single(l => l.Name == "maintenance").Steps.Single(s => s.Name == StepName);
        return (step, log);
    }

    /// <summary>#11484: an upgrade leaves every derived file current and no day file, and the startup step builds the day file instead of leaving it to the hourly pass.</summary>
    [Fact]
    public async Task AStoreWithCurrentDerivedFilesAndNoDayFile_GetsTheDayFile_FromTheStartupStep()
    {
        await _duckDb.InitializeFromTemplateAsync();
        WriteQueryStoreSource();
        var (first, _) = NewStep();
        await first.Run(TestContext.Current.CancellationToken);
        var dayFolder = QueryStoreDayFiles.FolderFor(_archiveDir);
        Assert.NotEmpty(Directory.GetFiles(dayFolder, "*.parquet"));

        /* The upgrade's state: the derived file is current, the day file is not there. */
        Directory.Delete(dayFolder, recursive: true);
        Assert.Equal(0, QueryStoreDerivedFiles.SourcesWithoutCurrentFile(_archiveDir));
        var (second, _) = NewStep();
        await second.Run(TestContext.Current.CancellationToken);

        Assert.NotEmpty(Directory.GetFiles(dayFolder, "*.parquet"));
    }

    [Fact]
    public async Task AStoreWithOnlyOlderFormatFiles_GetsCurrentFiles_FromTheStartupStep_WithOneInformationLine()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var source = WriteQueryStoreSource();
        var older = WriteOlderFormatFile(source);
        var (step, log) = NewStep();

        await step.Run(TestContext.Current.CancellationToken);

        var current = Path.Combine(QueryStoreDerivedFiles.FolderFor(_archiveDir), QueryStoreDerivedFiles.DerivedNameFor(source)!);
        Assert.True(File.Exists(current), "the startup step builds the current format's file");
        Assert.False(File.Exists(older), "the older format's file is swept by the same pass");
        /* #11484: the day-sum pass that follows the derived files logs its own one line, so the pass is two lines and one of each. */
        var lines = log.Messages(LogLevel.Information).ToList();
        Assert.Equal(2, lines.Count);
        Assert.Single(lines, m => m.StartsWith("Query Store day files", StringComparison.Ordinal));
        var line = Assert.Single(lines, m => m.StartsWith("Query Store derived files", StringComparison.Ordinal));
        Assert.Contains("built 1", line, StringComparison.Ordinal);
        Assert.Contains(" ms", line, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AStoreWithCurrentFiles_RunsNoStartupPass_AndLogsNothingAboveDebug()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var source = WriteQueryStoreSource();
        await QueryStoreDerivedFiles.ReconcileAsync(_archiveDir, logger: null, TestContext.Current.CancellationToken);
        var current = Path.Combine(QueryStoreDerivedFiles.FolderFor(_archiveDir), QueryStoreDerivedFiles.DerivedNameFor(source)!);
        var writtenBefore = File.GetLastWriteTimeUtc(current);
        /* An orphan a pass would sweep: the startup step leaves it for the hourly pass, so it shows no pass ran. */
        var orphan = WriteOlderFormatFile(source);
        var (step, log) = NewStep();

        await step.Run(TestContext.Current.CancellationToken);

        Assert.True(File.Exists(orphan), "no pass ran, so nothing was swept");
        Assert.Equal(writtenBefore, File.GetLastWriteTimeUtc(current));
        Assert.Empty(log.Messages(LogLevel.Information));
        Assert.Empty(log.Messages(LogLevel.Warning));
        Assert.Empty(log.Messages(LogLevel.Error));
    }

    /// <summary>#11245: a start finds the derived files current and the process has kept no bounds for them, so the step reads the bounds, and the first read runs no bounds aggregate.</summary>
    [Fact]
    public async Task AStoreWithCurrentFiles_HasTheirBoundsKept_ByTheStartupStep()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var source = WriteQueryStoreSource();
        await QueryStoreDerivedFiles.ReconcileAsync(_archiveDir, logger: null, TestContext.Current.CancellationToken);
        var current = Path.Combine(QueryStoreDerivedFiles.FolderFor(_archiveDir), QueryStoreDerivedFiles.DerivedNameFor(source)!);
        /* A write time the process has not kept bounds for, as a file built by an earlier process has. */
        File.SetLastWriteTimeUtc(current, File.GetLastWriteTimeUtc(current).AddSeconds(2));
        Assert.False(QueryStoreReducedSource.BoundsAreKept(current));
        var (step, _) = NewStep();

        await step.Run(TestContext.Current.CancellationToken);

        Assert.True(QueryStoreReducedSource.BoundsAreKept(current));
    }

    [Fact]
    public async Task TheStartupStep_RunsOncePerStart()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var source = WriteQueryStoreSource();
        var (step, log) = NewStep();
        await step.Run(TestContext.Current.CancellationToken);
        var current = Path.Combine(QueryStoreDerivedFiles.FolderFor(_archiveDir), QueryStoreDerivedFiles.DerivedNameFor(source)!);
        Assert.True(File.Exists(current));

        /* The next tick finds the file gone and leaves it for the hourly pass. */
        File.Delete(current);
        await step.Run(TestContext.Current.CancellationToken);

        Assert.False(File.Exists(current));
        /* The first run's two lines (the derived files and the day files) and nothing from the second. */
        Assert.Equal(2, log.Messages(LogLevel.Information).Count());
    }

    [Fact]
    public async Task AStopDuringTheStartupStep_EndsQuietly_AndTheNextTickStillRunsIt()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var source = WriteQueryStoreSource();
        var (step, log) = NewStep();
        using var stopped = new CancellationTokenSource();
        await stopped.CancelAsync();

        await step.Run(stopped.Token);

        var current = Path.Combine(QueryStoreDerivedFiles.FolderFor(_archiveDir), QueryStoreDerivedFiles.DerivedNameFor(source)!);
        Assert.False(File.Exists(current));
        Assert.Empty(log.Messages(LogLevel.Warning));
        Assert.Empty(log.Messages(LogLevel.Error));

        await step.Run(TestContext.Current.CancellationToken);
        Assert.True(File.Exists(current));
    }

    private sealed class CapturedLog : ILogger<ArchiveService>
    {
        private readonly List<(LogLevel Level, string Text)> _lines = [];

        public IReadOnlyList<string> Messages(LogLevel level)
        {
            lock (_lines)
            {
                return _lines.Where(l => l.Level == level).Select(l => l.Text).ToList();
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_lines)
            {
                _lines.Add((logLevel, formatter(state, exception)));
            }
        }
    }
}
