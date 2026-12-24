/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#9994: the once-a-minute process memory line keeps its three figures and their names, and names no plan regression bucket cache (there is none).</summary>
public sealed class ProcessMemoryLineTests
{
    [Fact]
    public void TheLine_KeepsItsThreeFigures_AndTheirNames()
    {
        var logger = new CapturingLogger();

        CollectionBackgroundService.WriteProcessMemoryLine(logger, 410, 520, 130);

        var line = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Information, line.Level);
        Assert.Equal("Process memory: WS=410 MiB, Private=520 MiB, GC heap=130 MiB", line.Message);
        Assert.Equal(new[] { "WorkingSetMiB", "PrivateMiB", "GcMiB" }, line.Names);
    }

    private sealed class CapturingLogger : ILogger
    {
        public List<(LogLevel Level, string Message, string[] Names)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var names = state is IEnumerable<KeyValuePair<string, object?>> pairs
                ? pairs.Select(p => p.Key).Where(k => k != "{OriginalFormat}").ToArray()
                : Array.Empty<string>();
            Entries.Add((logLevel, formatter(state, exception), names));
        }
    }
}
