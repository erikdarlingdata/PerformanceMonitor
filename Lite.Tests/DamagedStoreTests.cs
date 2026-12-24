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
using System.IO.Pipelines;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12042: a store cut short (#12041) is found, collection stops, and every surface says so. The files are real DuckDB files: one made short
/// the way the field one was (whole blocks, too few), so the error text is DuckDB's own.
/// </summary>
[Collection("CollectionResetGate")]
public class DamagedStoreTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly string _configDir;
    private readonly List<DuckDbInitializer> _initializers = [];

    public DamagedStoreTests()
    {
        CollectionResetGate.ResetForTests();
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(_configDir);
        _dbPath = Path.Combine(_tempDir, "monitor.duckdb");
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

        CollectionResetGate.ResetForTests();

        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch (IOException)
        {
            /* Best-effort cleanup */
        }
    }

    private async Task<DuckDbInitializer> OpenStoreWithRowsAsync()
    {
        var duckDb = new DuckDbInitializer(_dbPath);
        _initializers.Add(duckDb);
        await duckDb.InitializeAsync();
        using var connection = duckDb.CreateConnection();
        connection.Open();
        Execute(connection, "CREATE TABLE damaged_probe AS SELECT i, CAST(random() AS VARCHAR) AS s FROM range(400000) r(i)");
        Execute(connection, "CHECKPOINT");
        return duckDb;
    }

    /* The same text a cut store gives (the first test reads it from a real file). DuckDBException has no public constructor, and the other
       tests need one to throw, so the message is the real shape and the object is made through its own constructor. */
    private static DuckDBException DamagedRead(string message)
    {
        foreach (var constructor in typeof(DuckDBException).GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic))
        {
            var parameters = constructor.GetParameters();
            if (parameters.Length > 0 && parameters[0].ParameterType == typeof(string))
            {
                var arguments = parameters.Select((p, i) => i == 0
                    ? message
                    : p.HasDefaultValue ? p.DefaultValue : p.ParameterType.IsValueType ? Activator.CreateInstance(p.ParameterType) : null).ToArray();
                return (DuckDBException)constructor.Invoke(arguments);
            }
        }

        throw new InvalidOperationException("DuckDBException has no constructor that takes a message");
    }

    private static void Execute(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static (long TotalBlocks, long BlockSize) Blocks(DuckDbInitializer duckDb)
    {
        using var connection = duckDb.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT total_blocks::BIGINT, block_size::BIGINT FROM pragma_database_size()";
        using var reader = command.ExecuteReader();
        Assert.True(reader.Read());
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    /* Cuts a store that nothing holds open to whole blocks, like the field file: the header and the first half of the data blocks. */
    private static void CutToHalfTheBlocks(string path, long totalBlocks, long blockSize)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None);
        stream.SetLength(DuckDbInitializer.StoreHeaderBytes + (totalBlocks / 2) * blockSize);
    }

    [Fact]
    public async Task AFreshCheckpointedStore_IsTheHeaderPlusItsBlocks_SoTheLengthCheckPassesIt()
    {
        var duckDb = await OpenStoreWithRowsAsync();
        var (totalBlocks, blockSize) = Blocks(duckDb);

        Assert.True(totalBlocks > 4, "the probe table must span several blocks");
        Assert.Equal(DuckDbInitializer.StoreHeaderBytes + totalBlocks * blockSize, new FileInfo(_dbPath).Length);
        Assert.False(duckDb.CheckStoreLengthAfterCheckpoint());
        Assert.Equal(LocalDatabaseState.Healthy, duckDb.LocalDatabaseHealth.State);
    }

    [Fact]
    public async Task AReadOfACutStore_FailsWithTheErrorTheClassifierRecognises_AndAnotherFileOrAnotherErrorIsNotOne()
    {
        var duckDb = await OpenStoreWithRowsAsync();
        var (totalBlocks, blockSize) = Blocks(duckDb);
        duckDb.Dispose();

        var cutPath = Path.Combine(_tempDir, "cut", "monitor.duckdb");
        Directory.CreateDirectory(Path.GetDirectoryName(cutPath)!);
        File.Copy(_dbPath, cutPath);
        CutToHalfTheBlocks(cutPath, totalBlocks, blockSize);

        var error = Assert.ThrowsAny<DuckDBException>(() =>
        {
            using var connection = new DuckDBConnection($"Data Source={cutPath}");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT count(*), max(s) FROM damaged_probe";
            command.ExecuteScalar();
        });

        Assert.Contains("Reached the end of the file", error.Message, StringComparison.Ordinal);
        Assert.True(DuckDbInitializer.IsDamagedStore(error, cutPath));
        Assert.True(DuckDbInitializer.IsDamagedStore(new AggregateException(new InvalidOperationException("x", error)), cutPath));
        Assert.False(DuckDbInitializer.IsDamagedStore(error, Path.Combine(_tempDir, "other.duckdb")));
        Assert.False(DuckDbInitializer.IsDamagedStore(new InvalidOperationException(error.Message), cutPath));
    }

    /* DuckDB holds an open store's file, so the cut is made on a copy while nothing has the store open. The store is then opened again, and a
       test points the length check at the copy: its length is compared with the size DuckDB reports for the live store. */
    private async Task<(DuckDbInitializer Store, string CutPath)> OpenStoreWithACutCopyAsync()
    {
        var first = await OpenStoreWithRowsAsync();
        var (totalBlocks, blockSize) = Blocks(first);
        first.Dispose();

        var cutPath = Path.Combine(_tempDir, "cut.duckdb");
        File.Copy(_dbPath, cutPath);
        CutToHalfTheBlocks(cutPath, totalBlocks, blockSize);
        var duckDb = new DuckDbInitializer(_dbPath);
        _initializers.Add(duckDb);
        await duckDb.InitializeAsync();
        return (duckDb, cutPath);
    }

    private string DamagedMessage() =>
        $"IO Error: Could not read file \"{Path.GetFileName(_dbPath)}\" (error in ReadFile(location: 129249280, nr_bytes: 262144)): Reached the end of the file";

    [Fact]
    public async Task AFileShorterThanDuckDbReports_IsADamagedStore_ThatStopsCollectionAndSaysWhere()
    {
        var (duckDb, cutPath) = await OpenStoreWithACutCopyAsync();
        Assert.False(duckDb.CheckStoreLengthAfterCheckpoint());

        var raised = new List<LocalDatabaseHealth>();
        duckDb.StoreDamaged += raised.Add;
        var service = new RemoteCollectorService(duckDb, new ServerManager(_configDir), new ScheduleManager(_configDir));
        Assert.False(service.LocalDatabaseIsDown());
        duckDb.StoreFileForLengthCheckForTests = cutPath;

        Assert.True(duckDb.CheckStoreLengthAfterCheckpoint());

        var health = duckDb.LocalDatabaseHealth;
        Assert.Equal(LocalDatabaseState.Damaged, health.State);
        Assert.True(health.CollectionStopped);
        Assert.Equal(_dbPath, health.DamagedPath);
        Assert.Contains(_dbPath, health.StatusLine, StringComparison.Ordinal);
        Assert.Contains("Close Lite", health.StatusLine, StringComparison.Ordinal);
        Assert.Single(raised);

        /* The existing gate: runs and the housekeeping skip, and a later failure neither reopens nor raises again. */
        Assert.True(service.LocalDatabaseIsDown());
        duckDb.ReportFailure(new InvalidOperationException("later"));
        Assert.Single(raised);
        Assert.Equal(0, duckDb.ReopenAttemptsForTests);
        Assert.False(duckDb.CheckStoreLengthAfterCheckpoint());
    }

    [Fact]
    public async Task ADamagedStoreErrorOnAHealthyStore_DoesNotMarkItDamaged()
    {
        /* Another file named monitor.duckdb (an import folder's, the old-path store the legacy migration reads) fails with the same text. */
        var duckDb = await OpenStoreWithRowsAsync();
        var raised = 0;
        duckDb.StoreDamaged += _ => raised++;

        duckDb.ReportFailure(DamagedRead(DamagedMessage()));
        await duckDb.QueuedLengthCheckForTests!;

        Assert.Equal(LocalDatabaseState.Healthy, duckDb.LocalDatabaseHealth.State);
        Assert.Equal(0, raised);
    }

    [Fact]
    public async Task ADamagedStoreErrorOnAShortFile_StopsCollectionOnce_AndNeverReopens()
    {
        var (duckDb, cutPath) = await OpenStoreWithACutCopyAsync();
        duckDb.StoreFileForLengthCheckForTests = cutPath;
        var raised = 0;
        duckDb.StoreDamaged += _ => raised++;
        var damaged = DamagedRead(DamagedMessage());

        duckDb.ReportFailure(damaged);
        await duckDb.QueuedLengthCheckForTests!;
        duckDb.ReportFailure(damaged);
        await duckDb.QueuedLengthCheckForTests!;

        Assert.Equal(LocalDatabaseState.Damaged, duckDb.LocalDatabaseHealth.State);
        Assert.Equal(1, raised);
        Assert.Equal(0, duckDb.ReopenAttemptsForTests);
    }

    [Fact]
    public async Task TheFirstChanceHook_SeesAReadFailureNoCatchReports()
    {
        var (duckDb, cutPath) = await OpenStoreWithACutCopyAsync();
        duckDb.StoreFileForLengthCheckForTests = cutPath;
        AppDomain.CurrentDomain.FirstChanceException += duckDb.OnFirstChanceException;
        try
        {
            /* A read that fails and is swallowed by its own caller never reaches ReportFailure. */
            try
            {
                throw DamagedRead(DamagedMessage());
            }
            catch (DuckDBException)
            {
                /* the UI's read handler */
            }
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= duckDb.OnFirstChanceException;
        }

        await duckDb.QueuedLengthCheckForTests!;
        Assert.Equal(LocalDatabaseState.Damaged, duckDb.LocalDatabaseHealth.State);
    }

    [Fact]
    public async Task AFileThatADatabaseCheckpointShrankBetweenTheReads_IsNotShort()
    {
        /* A second table grows the store, so the size DuckDB reports is larger than the file the check is pointed at (one block short of it). While
           the check runs, the table is dropped and a checkpoint truncates the store, as DuckDB's own WAL-threshold checkpoint can. */
        var duckDb = await OpenStoreWithRowsAsync();
        using (var connection = duckDb.CreateConnection())
        {
            connection.Open();
            Execute(connection, "CREATE TABLE grown AS SELECT i, CAST(random() AS VARCHAR) AS s FROM range(400000) r(i)");
            Execute(connection, "CHECKPOINT");
        }

        var (grownBlocks, blockSize) = Blocks(duckDb);
        var copyPath = Path.Combine(_tempDir, "one-block-short.duckdb");
        using (var stream = new FileStream(copyPath, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            stream.SetLength(DuckDbInitializer.StoreHeaderBytes + (grownBlocks - 1) * blockSize);
        }

        duckDb.StoreFileForLengthCheckForTests = copyPath;
        duckDb.AfterStoreLengthReadForTests = () =>
        {
            using var connection = duckDb.CreateConnection();
            connection.Open();
            Execute(connection, "DROP TABLE grown");
            Execute(connection, "CHECKPOINT");
        };

        Assert.False(duckDb.CheckStoreLengthAfterCheckpoint());
        Assert.Equal(LocalDatabaseState.Healthy, duckDb.LocalDatabaseHealth.State);
    }

    [Fact]
    public async Task TheLengthCheck_DoesNotRunWhileAnotherThreadHoldsTheStoreReadLock()
    {
        /* A writer at the read level (an optimistic write of a large insert, DuckDB's own checkpoint) can have blocks counted that are not yet
           in the file, so both size reads exceed the length of a healthy file (#12042). The file here is short against what DuckDB reports,
           which is how that moment looks. While another thread holds the read lock the check must not run, and when the lock is free it does. */
        var (duckDb, cutPath) = await OpenStoreWithACutCopyAsync();
        duckDb.StoreFileForLengthCheckForTests = cutPath;
        duckDb.LengthCheckLockWait = TimeSpan.FromMilliseconds(200);

        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var reader = Task.Run(() =>
        {
            using var readLock = duckDb.AcquireReadLock();
            held.Set();
            release.Wait(TimeSpan.FromSeconds(30));
        });

        try
        {
            Assert.True(held.Wait(TimeSpan.FromSeconds(30)));
            Assert.False(duckDb.CheckStoreLengthAfterCheckpoint());
            Assert.Equal(LocalDatabaseState.Healthy, duckDb.LocalDatabaseHealth.State);
        }
        finally
        {
            release.Set();
            await reader;
        }

        Assert.True(duckDb.CheckStoreLengthAfterCheckpoint());
        Assert.Equal(LocalDatabaseState.Damaged, duckDb.LocalDatabaseHealth.State);
    }

    [Fact]
    public async Task AToolThatFailsWhileTheStoreIsDamaged_AnswersWithTheDamagedStore_NotTheRawIoError()
    {
        var (duckDb, cutPath) = await OpenStoreWithACutCopyAsync();
        var data = new LocalDataService(duckDb);
        await using var host = await ToolHost.StartAsync(data, new ServerManager(_configDir));

        var raw = DamagedRead(DamagedMessage());
        ProbeTools.Failure = raw;

        var beforeDamage = await host.CallAsync();
        Assert.Contains("Reached the end of the file", beforeDamage, StringComparison.Ordinal);

        duckDb.StoreFileForLengthCheckForTests = cutPath;
        duckDb.ReportFailure(raw);
        await duckDb.QueuedLengthCheckForTests!;
        var afterDamage = await host.CallAsync();

        Assert.DoesNotContain("Reached the end of the file", afterDamage, StringComparison.Ordinal);
        Assert.Contains("\"status\":\"error\"", afterDamage, StringComparison.Ordinal);
        Assert.Contains("damaged", afterDamage, StringComparison.Ordinal);
        Assert.Contains(_dbPath.Replace("\\", "\\\\", StringComparison.Ordinal), afterDamage, StringComparison.Ordinal);
    }

    [McpServerToolType]
    private sealed class ProbeTools
    {
        internal static Exception Failure { get; set; } = new InvalidOperationException();

        [McpServerTool(Name = "damaged_store_probe"), System.ComponentModel.Description("Test-only: fails the way a tool's catch does.")]
        public static string Probe() => McpHelpers.FormatError("damaged_store_probe", Failure);
    }

    private sealed class ToolHost : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly CancellationTokenSource _stop;
        private readonly Task _run;
        private readonly McpClient _client;

        private ToolHost(ServiceProvider provider, CancellationTokenSource stop, Task run, McpClient client)
        {
            _provider = provider;
            _stop = stop;
            _run = run;
            _client = client;
        }

        public static async Task<ToolHost> StartAsync(LocalDataService data, ServerManager servers)
        {
            var c2s = new Pipe();
            var s2c = new Pipe();
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton(data);
            services.AddSingleton(servers);
            services.AddMcpServer()
                .WithStreamServerTransport(c2s.Reader.AsStream(), s2c.Writer.AsStream())
                .WithTools<ProbeTools>()
                .WithRequestFilters(McpHostService.AddCallToolFilters);

            var provider = services.BuildServiceProvider();
            var stop = new CancellationTokenSource();
            var run = provider.GetRequiredService<McpServer>().RunAsync(stop.Token);
            /* #8134: a discover probe that times out on a busy machine leaves this stream session refusing initialize. */
            var client = await McpClient.CreateAsync(
                new StreamClientTransport(c2s.Writer.AsStream(), s2c.Reader.AsStream()),
                new McpClientOptions { DiscoverProbeTimeout = Timeout.InfiniteTimeSpan });
            return new ToolHost(provider, stop, run, client);
        }

        public async Task<string> CallAsync()
        {
            var result = await _client.CallToolAsync("damaged_store_probe", new Dictionary<string, object?>());
            return string.Concat(result.Content.OfType<TextContentBlock>().Select(b => b.Text));
        }

        public async ValueTask DisposeAsync()
        {
            await _client.DisposeAsync();
            _stop.Cancel();
            await _provider.DisposeAsync();
            try { await _run; } catch (Exception) { /* shutdown */ }
        }
    }
}
