/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The interval a two-counter delta row stores is the least of the two counters' own (the V127 rule): one counter that went
/// backwards leaves the row with no measured interval, so no reader divides the other counter's delta by it. The seven-counter
/// form is in <see cref="ProcedureStatsIdleSkipTests"/>.
/// </summary>
public sealed class DeltaIntervalMinimumTests
{
    private static readonly DateTime s_t0 = new(2026, 10, 7, 12, 0, 0, DateTimeKind.Utc);

    private static CollectorContext Context(CollectorDeltaCalculator deltas, DateTime time) => new()
    {
        ServerId = 7,
        ServerName = "example-sql-01",
        CollectionTime = time,
        Deltas = deltas,
        Target = new CollectorTargetInfo(),
    };

    /// <summary>The interval is the last value both collectors write.</summary>
    private static object? MemoryGrantsInterval(CollectorDeltaCalculator deltas, DateTime time, long timeouts, long forced)
    {
        var writer = new RecordingRowWriter();
        var row = new MemoryGrantsCollector.Row(0, 1, 0m, null, 0m, 0m, 0m, 0m, 0, 0, timeouts, forced);
        MemoryGrantsCollector.Instance.WritePayload(row, writer, Context(deltas, time));
        return writer.Values[^1];
    }

    private static async Task<object?> WaitStatsIntervalAsync(CollectorDeltaCalculator deltas, DateTime time, long waits, long waitTime)
    {
        using var table = new DataTable();
        foreach (var type in new[] { typeof(int), typeof(long), typeof(string), typeof(string), typeof(long), typeof(long), typeof(DateTime) })
        {
            table.Columns.Add("c" + table.Columns.Count, type);
        }

        table.Rows.Add(10, 167772161L, "IO", "DataFileRead", waits, waitTime, s_t0.AddDays(-1));
        await using var reader = table.CreateDataReader();
        var rows = await PgWaitStatsCollector.Instance.ReadAsync(reader, Context(deltas, time), CancellationToken.None);
        var writer = new RecordingRowWriter();
        PgWaitStatsCollector.Instance.WritePayload(Assert.Single(rows), writer, Context(deltas, time));
        return writer.Values[^1];
    }

    [Theory]
    [InlineData(20, 20, 60)]
    [InlineData(5, 20, 0)]
    [InlineData(20, 5, 0)]
    public void MemoryGrants_StoresTheLeastInterval(long timeouts, long forced, int expected)
    {
        var deltas = new CollectorDeltaCalculator();
        MemoryGrantsInterval(deltas, s_t0, 10, 10);

        Assert.Equal(expected, MemoryGrantsInterval(deltas, s_t0.AddSeconds(60), timeouts, forced));
    }

    [Theory]
    [InlineData(20, 20, 60)]
    [InlineData(5, 20, 0)]
    [InlineData(20, 5, 0)]
    public async Task PgWaitStats_StoresTheLeastInterval(long waits, long waitTime, int expected)
    {
        var deltas = new CollectorDeltaCalculator();
        await WaitStatsIntervalAsync(deltas, s_t0, 10, 10);

        Assert.Equal(expected, await WaitStatsIntervalAsync(deltas, s_t0.AddSeconds(60), waits, waitTime));
    }
}
