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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The record of the Query Store runs writing to a store (#12648): a run is listed under its stamp from the moment it has one until its
/// method ends, on every exit, and no other collector is listed. The object usage read leaves the oldest listed stamp's rows out.
/// </summary>
public sealed class QueryStoreRunsInFlightTests : IDisposable
{
    private readonly List<DuckDbInitializer> _initializers = [];
    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly string _configDir;

    public QueryStoreRunsInFlightTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(_configDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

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

    [Fact]
    public void TheOldestStamp_IsThatOfTheOldestRunOfTheServerNotYetEnded()
    {
        var runs = new QueryStoreRunsInFlight();
        var stamp = new DateTime(2026, 12, 22, 3, 0, 0, DateTimeKind.Utc);
        Assert.Null(runs.Oldest(1));

        var newer = runs.Enter(1, stamp.AddMinutes(5));
        var older = runs.Enter(1, stamp);
        var anotherServer = runs.Enter(2, stamp.AddMinutes(-9));
        Assert.Equal(stamp, runs.Oldest(1));

        older.Dispose();
        Assert.Equal(stamp.AddMinutes(5), runs.Oldest(1));
        Assert.Equal(stamp.AddMinutes(-9), runs.Oldest(2));

        newer.Dispose();
        Assert.Null(runs.Oldest(1));
        anotherServer.Dispose();
        Assert.Null(runs.Oldest(2));
    }

    [Fact]
    public void ARunEndedTwice_DoesNotEndAnotherRunOfTheSameStamp()
    {
        var runs = new QueryStoreRunsInFlight();
        var stamp = new DateTime(2026, 12, 22, 3, 0, 0, DateTimeKind.Utc);
        var first = runs.Enter(1, stamp);
        var second = runs.Enter(1, stamp);

        first.Dispose();
        first.Dispose();
        Assert.Equal(stamp, runs.Oldest(1));

        second.Dispose();
        Assert.Null(runs.Oldest(1));
    }

    [Fact]
    public void TheWriteCount_MovesForTheServerOfEveryKindOfWrite_AndForNoOtherServer()
    {
        var runs = new QueryStoreRunsInFlight();
        var stamp = new DateTime(2026, 12, 22, 3, 0, 0, DateTimeKind.Utc);
        var first = runs.Mark(1);
        var second = runs.Mark(2);
        Assert.False(first.Writing);
        Assert.True(runs.NoWriteSince(1, first));

        runs.BeginWrite(2).Dispose();
        Assert.True(runs.NoWriteSince(1, first));
        Assert.False(runs.NoWriteSince(2, second));

        var enteredAt = runs.Mark(1);
        using var run = runs.Enter(1, stamp);
        Assert.False(runs.NoWriteSince(1, enteredAt));

        var allFirst = runs.Mark(1);
        var allSecond = runs.Mark(2);
        runs.NoteWriteToAllServers();
        Assert.False(runs.NoWriteSince(1, allFirst));
        Assert.False(runs.NoWriteSince(2, allSecond));
    }

    [Fact]
    public void AWriteUnderWay_IsMarkedWriting_AndOnlyForItsServer()
    {
        var runs = new QueryStoreRunsInFlight();
        var idle = runs.Mark(1);

        var write = runs.BeginWrite(1);
        var during = runs.Mark(1);
        Assert.True(during.Writing);
        Assert.False(runs.Mark(2).Writing);
        Assert.False(runs.NoWriteSince(1, idle));
        Assert.False(runs.NoWriteSince(1, during));

        write.Dispose();
        write.Dispose();
        var ended = runs.Mark(1);
        Assert.False(ended.Writing);
        Assert.True(ended.Count > during.Count);
        Assert.True(runs.NoWriteSince(1, ended));
    }

    /// <summary>A backfill slice's write marks its server as writing while it runs, even when it throws, and moves the server's write count (#12715).</summary>
    [Fact]
    public async Task ABackfillSliceWrite_MarksItsServerWritingWhileItRuns_AndMovesTheCount()
    {
        var fixture = await BuildFixtureAsync();
        var runs = fixture.DuckDb.QueryStoreRuns;
        var before = runs.Mark(fixture.ServerId);
        var anotherServerWritingDuring = true;
        var writingDuring = false;

        var written = await fixture.Service.WriteBackfillSliceAsync(fixture.ServerId, _ =>
        {
            writingDuring = runs.Mark(fixture.ServerId).Writing;
            anotherServerWritingDuring = runs.Mark(fixture.ServerId + 1).Writing;
            return 7;
        }, TestContext.Current.CancellationToken);

        Assert.Equal(7, written);
        Assert.True(writingDuring);
        Assert.False(anotherServerWritingDuring);
        Assert.False(runs.Mark(fixture.ServerId).Writing);
        Assert.False(runs.NoWriteSince(fixture.ServerId, before));

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => fixture.Service.WriteBackfillSliceAsync(fixture.ServerId, _ => throw new InvalidOperationException("the write failed"), TestContext.Current.CancellationToken));
        Assert.False(runs.Mark(fixture.ServerId).Writing);
    }

    [Fact]
    public async Task AQueryStoreRun_IsListedWhileItReads_AndEndsWhenItFinishes()
    {
        var fixture = await BuildFixtureAsync();
        DateTime? whileReading = null;
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) =>
        {
            whileReading = fixture.DuckDb.QueryStoreRuns.Oldest(fixture.ServerId);
            return Task.FromResult(new List<string>());
        };

        await fixture.Service.RunCollectorDefinitionAsync(QueryStoreCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.NotNull(whileReading);
        Assert.Null(fixture.DuckDb.QueryStoreRuns.Oldest(fixture.ServerId));
    }

    [Fact]
    public async Task AQueryStoreRunThatFailsHalfWay_EndsItsRecord()
    {
        var fixture = await BuildFixtureAsync();
        DateTime? whileReading = null;
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) =>
        {
            whileReading = fixture.DuckDb.QueryStoreRuns.Oldest(fixture.ServerId);
            throw new InvalidOperationException("the database list failed");
        };

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => fixture.Service.RunCollectorDefinitionAsync(QueryStoreCollector.Instance, fixture.Server, CancellationToken.None));

        Assert.NotNull(whileReading);
        Assert.Null(fixture.DuckDb.QueryStoreRuns.Oldest(fixture.ServerId));
    }

    [Fact]
    public async Task ARunOfAnotherCollector_IsNotListed()
    {
        var fixture = await BuildFixtureAsync();
        var listed = true;
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) =>
        {
            listed = fixture.DuckDb.QueryStoreRuns.Oldest(fixture.ServerId) is not null;
            return Task.FromResult(new List<string>());
        };

        await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.False(listed);
    }

    private sealed record Fixture(RemoteCollectorService Service, ServerConnection Server, int ServerId, DuckDbInitializer DuckDb);

    /// <summary>A logical-server registration on the Azure SQL Database engine edition, so a collector takes the per-database loop.</summary>
    private async Task<Fixture> BuildFixtureAsync()
    {
        var duckDb = new DuckDbInitializer(_dbPath);
        _initializers.Add(duckDb);
        await duckDb.InitializeFromTemplateAsync();

        var serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { ServerName = "azure-test", DisplayName = "azure-test" };
        serverManager.AddServer(server);
        serverManager.GetConnectionStatus(server.Id).SqlEngineEdition = 5;

        var service = new RemoteCollectorService(
            duckDb, serverManager, new ScheduleManager(_configDir),
            installIdStore: new InstallIdStore(_configDir, "test-machine", null));
        return new Fixture(service, server, RemoteCollectorService.GetServerId(server), duckDb);
    }
}
