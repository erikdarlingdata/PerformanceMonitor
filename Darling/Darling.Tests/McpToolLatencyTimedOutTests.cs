/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using ModelContextProtocol.Protocol;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11776: a lone status answer whose status is <c>timed_out</c> (the word a read answers with when its deadline stopped it) counts as a
/// timeout in the read-latency record and in the slow-read record's error class. An answer that carries rows stays ok.
/// </summary>
public sealed class McpToolLatencyTimedOutTests
{
    private static CallToolResult ResultOf(string text) => new() { Content = [new TextContentBlock { Text = text }] };

    [Fact]
    public void ATimedOutStatusAnswer_IsATimeout_AndAnAnswerWithRowsStaysOk()
    {
        var timedOut = DarlingMcpPgWaitSamplingTools.TimedOutAnswer("Sales01", 24, new DateTime(2026, 3, 5, 11, 0, 0, DateTimeKind.Utc));
        var withRows = DarlingMcpPgWaitSamplingTools.BuildWaitSamplingJson(
            "Sales01", 24,
            new DarlingPgWaitSamplingReader.PgWaitSamplingPage(
                [new DarlingPgWaitSamplingReader.PgWaitSamplingRow("IO", "DataFileRead", 1, 60, 600, 3, false, new DateTime(2026, 3, 5, 10, 20, 0, DateTimeKind.Utc))], 60),
            20);

        var none = System.Threading.CancellationToken.None;
        Assert.Equal(ReadOutcome.Timeout, McpToolLatencyFilter.ClassifyResult(ResultOf(timedOut), none));
        Assert.Equal(ReadOutcome.Ok, McpToolLatencyFilter.ClassifyResult(ResultOf(withRows), none));

        /* The GCF wire of the same answer reads as the same envelope. */
        Assert.Equal(ReadOutcome.Timeout, McpToolLatencyFilter.ClassifyResult(ResultOf(GcfOutput.TryEncode(timedOut) ?? timedOut), none));

        /* The slow-read record keeps the timeout class for the timed_out answer, and no class for the answer with rows. */
        Assert.Equal(SlowReadLog.ClientTimeoutClass, McpToolLatencyFilter.SlowErrorClassOf(ResultOf(timedOut), ReadOutcome.Timeout));
        Assert.Null(McpToolLatencyFilter.SlowErrorClassOf(ResultOf(withRows), ReadOutcome.Ok));
    }
}
