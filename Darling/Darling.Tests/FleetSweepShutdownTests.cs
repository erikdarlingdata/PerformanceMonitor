/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live test here mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #10981: a service stop that lands during a fleet sweep ended with a false Error, "Fleet sweep failed ... Cannot access a disposed
/// object", because the store's data source was disposed under the sweep. The engine treats an exception that arrives after its token is
/// cancelled as the shutdown it is. It needs no store: the sweep's first use of a disposed data source is the failure under test.
/// </summary>
public sealed class FleetSweepShutdownTests
{
    private static NpgsqlDataSource DisposedDataSource()
    {
        var source = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=u;Database=d;Timeout=1");
        source.Dispose();
        return source;
    }

    [Fact]
    public async Task ASweepWhoseDataSourceIsDisposedAfterTheStop_LogsNothingAtWarningOrAbove()
    {
        var logger = new CapturingLogger();
        using var stop = new CancellationTokenSource();
        await stop.CancelAsync();

        await FleetSweepEngine.RunAsync(
            DisposedDataSource(), new (int, string)[] { (1, "one") }, TimeSpan.FromMinutes(15), alertsEnabled: true, logger, stop.Token);

        Assert.True(
            !logger.Entries.Any(e => e.Level >= LogLevel.Warning),
            "a sweep ended by a stop logs no fault: " + string.Join(" || ", logger.Entries.Select(e => e.Level + " " + e.Message)));
    }

    [Fact]
    public async Task ASweepWhoseDataSourceIsDisposedWithNoStop_StillLogsTheError()
    {
        var logger = new CapturingLogger();

        await FleetSweepEngine.RunAsync(
            DisposedDataSource(), new (int, string)[] { (1, "one") }, TimeSpan.FromMinutes(15), alertsEnabled: true, logger, CancellationToken.None);

        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Error && e.Message.Contains("Fleet sweep failed", StringComparison.Ordinal));
    }

    /// <summary>
    /// #10996: the stop's Debug line is for what a stop leaves behind (#9392), not for every exception that lands after the token is
    /// cancelled. The stop lands when the server list is first enumerated, which is the database-state read
    /// (DarlingFleetReader.ReadDatabaseStatesAsync) after the sweep's first store reads have succeeded, and that enumeration then
    /// fails: a disposed object is the stop's residue (Debug), any other exception is a real fault and stays an Error. The fault
    /// reaches the sweep's catch unchanged. If that read ever catches its own faults, this test stops reaching the catch filter.
    /// Needs a store, because the sweep reads one before it reaches the list.
    /// </summary>
    [Theory]
    [InlineData(false, LogLevel.Error)]
    [InlineData(true, LogLevel.Debug)]
    public async Task AFaultAfterTheStop_IsDebugOnlyWhenItIsWhatAStopLeavesBehind(bool disposedObject, LogLevel expected)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live fleet sweep stop test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            var logger = new CapturingLogger();
            using var stop = new CancellationTokenSource();
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            await FleetSweepEngine.RunAsync(
                source, new StopThenFailList(stop, disposedObject), TimeSpan.FromMinutes(15), alertsEnabled: true, logger, stop.Token);

            Assert.True(stop.IsCancellationRequested, "the stop landed inside the sweep");
            var sweep = logger.Entries.Where(e => e.Message.Contains("Fleet sweep", StringComparison.Ordinal)).ToList();
            Assert.True(
                sweep.Count == 1 && sweep[0].Level == expected,
                "expected one " + expected + " line: " + string.Join(" || ", logger.Entries.Select(e => e.Level + " " + e.Message)));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private sealed class StopThenFailList(CancellationTokenSource stop, bool disposedObject) : IReadOnlyList<(int ServerId, string ServerName)>
    {
        public int Count => 1;

        public (int ServerId, string ServerName) this[int index] => (1, "one");

        public IEnumerator<(int ServerId, string ServerName)> GetEnumerator()
        {
            stop.Cancel();
            throw disposedObject ? new ObjectDisposedException("store") : new InvalidOperationException("a bug that is not the stop");
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private sealed class CapturingLogger : ILogger
    {
        private readonly List<(LogLevel Level, string Message)> _entries = new();

        public IReadOnlyList<(LogLevel Level, string Message)> Entries
        {
            get
            {
                lock (_entries)
                {
                    return _entries.ToList();
                }
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_entries)
            {
                _entries.Add((logLevel, formatter(state, exception)));
            }
        }
    }
}
