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

/// <summary>
/// #9994: the once-a-minute process memory line keeps its three figures and their names, and names the plan regression bucket cache
/// (kept partial rows, the cap and the rows priced at the measured bytes a row) when the store's figures were read.
/// </summary>
public sealed class ProcessMemoryLineTests
{
    [Fact]
    public void TheLine_KeepsItsThreeFigures_NamesTheBucketCacheWhenItsFiguresWereRead_AndIsTodaysLineWhenTheyWereNot()
    {
        var withoutFigures = new CapturingLogger();
        var withFigures = new CapturingLogger();

        CollectionBackgroundService.WriteProcessMemoryLine(withoutFigures, 410, 520, 130, null);
        CollectionBackgroundService.WriteProcessMemoryLine(withFigures, 410, 520, 130, (1_310_720, 2_621_440));

        var today = Assert.Single(withoutFigures.Entries);
        Assert.Equal(LogLevel.Information, today.Level);
        Assert.Equal("Process memory: WS=410 MiB, Private=520 MiB, GC heap=130 MiB", today.Message);
        Assert.Equal(new[] { "WorkingSetMiB", "PrivateMiB", "GcMiB" }, today.Names);

        var named = Assert.Single(withFigures.Entries);
        Assert.Equal(LogLevel.Information, named.Level);
        Assert.Equal("Process memory: WS=410 MiB, Private=520 MiB, GC heap=130 MiB, plan regression bucket cache 1310720 of 2621440 rows (about 250 MiB)", named.Message);
        Assert.Equal(new[] { "WorkingSetMiB", "PrivateMiB", "GcMiB", "BucketKeptRows", "BucketMaxRows", "BucketMiB" }, named.Names);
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
