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
