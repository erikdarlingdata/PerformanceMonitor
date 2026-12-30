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
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #14064: the runs a server tab starts stop with the app, and the close waits for them. The first collector's read is replaced by one
/// the test holds; the second has a name the dispatch does not know, so it needs no server and still writes a
/// <c>collection_log</c> row whenever it is started.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class TabRunsAtCloseTests : IDisposable
{
    private const string Held = "tempdb_stats";
    private const string Next = "no_such_next";
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    private readonly string _dir = Directory.CreateTempSubdirectory("LiteTests_").FullName;
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private async Task<(RemoteCollectorService Service, ServerConnection[] Servers)> BuildAsync(int frequencyMinutes, params string[] names)
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        var manager = new ServerManager(_dir);
        var schedules = new ScheduleManager(_dir);
        var servers = names.Select(name => new ServerConnection { ServerName = name, DisplayName = name }).ToArray();
        foreach (var server in servers)
        {
            manager.AddServer(server);
            schedules.SetScheduleForServer(server.Id, new[] { Held, Next }.Select(name => new CollectorSchedule
            {
                Name = name,
                Enabled = true,
                FrequencyMinutes = frequencyMinutes,
                RetentionDays = 30,
            }).ToList());
        }

        return (new RemoteCollectorService(_duckDb, manager, schedules), servers);
    }

    private string[] Logged(ServerConnection server)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT collector_name || ' ' || status FROM collection_log WHERE server_id = {RemoteCollectorService.GetServerId(server)} ORDER BY collector_name";
        var rows = new List<string>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            rows.Add(reader.GetString(0));
        }

        return rows.ToArray();
    }

    /// <summary>A read that is in flight until the test lets it go, and then fails as a stopped read does.</summary>
    private sealed class HeldRead : IDisposable
    {
        private readonly ManualResetEventSlim _release = new(false);

        public TaskCompletionSource InFlight { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public System.Data.Common.DbDataReader Read()
        {
            InFlight.TrySetResult();
            _release.Wait(HangGuard);
            throw new InvalidOperationException("Operation cancelled by user.");
        }

        public void Release() => _release.Set();

        public void Dispose() => _release.Set();
    }

    [Fact]
    public async Task TheClose_WaitsForEveryTabOpenRunInFlight_AndNoCollectorStartsAfterIt()
    {
        var (service, servers) = await BuildAsync(1, "first-tab", "second-tab");
        using var first = new HeldRead();
        using var second = new HeldRead();
        var reads = new Queue<HeldRead>([first, second]);
        service.ServerReaderOverrideForTests = _ => reads.Dequeue().Read();
        using var closing = new CancellationTokenSource();

        var firstRun = service.StartTabOpenRunAsync(servers[0], closing.Token);
        await first.InFlight.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        var secondRun = service.StartTabOpenRunAsync(servers[1], closing.Token);
        await second.InFlight.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);

        closing.Cancel();
        var wait = service.WaitForTabRunsAsync(CancellationToken.None);
        Assert.False(wait.IsCompleted, "both runs are still in flight");
        first.Release();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => firstRun.WaitAsync(HangGuard));
        Assert.False(wait.IsCompleted, "the second run is still in flight");
        second.Release();
        Assert.True(await wait.WaitAsync(HangGuard, TestContext.Current.CancellationToken));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => secondRun);
        Assert.Equal([Held + " CANCELLED"], Logged(servers[0]));
        Assert.Equal([Held + " CANCELLED"], Logged(servers[1]));
    }

    [Fact]
    public async Task ARunThatHangs_DoesNotHoldTheClosePastItsLimit()
    {
        var (service, servers) = await BuildAsync(1, "hanging-tab");
        using var held = new HeldRead();
        service.ServerReaderOverrideForTests = _ => held.Read();
        using var closing = new CancellationTokenSource();
        using var limit = new CancellationTokenSource();

        var run = service.StartTabOpenRunAsync(servers[0], closing.Token);
        await held.InFlight.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        closing.Cancel();
        var wait = service.WaitForTabRunsAsync(limit.Token);
        limit.Cancel();

        Assert.False(await wait.WaitAsync(HangGuard, TestContext.Current.CancellationToken));
        Assert.False(run.IsCompleted);

        held.Release();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run.WaitAsync(HangGuard));
    }

    /// <summary>The three loops that run a server's collectors: a stop during one collector starts no other.</summary>
    [Theory]
    [InlineData("tab open")]
    [InlineData("refresh button")]
    [InlineData("sweep")]
    public async Task AStopDuringOneCollector_WritesNoRowForTheNext(string loop)
    {
        var (service, servers) = await BuildAsync(loop == "refresh button" ? 0 : 1, "stopping-host");
        using var stop = new CancellationTokenSource();
        service.ServerReaderOverrideForTests = _ =>
        {
            stop.Cancel();
            throw new InvalidOperationException("Operation cancelled by user.");
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => loop switch
        {
            "tab open" => service.RunAllCollectorsForServerAsync(servers[0], stop.Token),
            "refresh button" => service.RunOnLoadCollectorsForServerAsync(servers[0], stop.Token),
            _ => service.RunDueCollectorsAsync(DateTime.UtcNow, stop.Token),
        });

        Assert.Equal([Held + " CANCELLED"], Logged(servers[0]));
    }
}
