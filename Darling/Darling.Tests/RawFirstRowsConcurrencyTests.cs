/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11406: the query and procedure families stamp <see cref="AnalysisContext.RawFirstRows"/> from reads that run side by side, so two writers
/// meet on one context. Both stamps land, and the clips come out in the table list's order whichever family wrote first.
/// </summary>
public sealed class RawFirstRowsConcurrencyTests
{
    [Fact]
    public async Task TwoFamiliesStampingAtOnce_BothLand_AndTheClipsKeepTheTableOrder()
    {
        var start = new DateTime(2026, 9, 8, 0, 0, 0, DateTimeKind.Unspecified);
        var end = start.AddHours(168);
        var queryFirst = start.AddHours(100);
        var procedureFirst = start.AddHours(110);

        for (var round = 0; round < 500; round++)
        {
            var context = new AnalysisContext { TimeRangeStart = start, TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero };
            using var gate = new Barrier(2);
            var writers = new[]
            {
                Task.Run(() => { gate.SignalAndWait(); context.RawFirstRows[RawDataClips.QueryStatsTable] = queryFirst; }, TestContext.Current.CancellationToken),
                Task.Run(() => { gate.SignalAndWait(); context.RawFirstRows[RawDataClips.ProcedureStatsTable] = procedureFirst; }, TestContext.Current.CancellationToken),
            };
            // The reader's order is the table list's, so reverse the writers on odd rounds to show it does not follow them.
            await Task.WhenAll(round % 2 == 0 ? writers : writers.Reverse());

            Assert.Equal(2, context.RawFirstRows.Count);
            var clips = RawDataClips.For(context);
            Assert.Equal([RawDataClips.QueryStatsTable, RawDataClips.ProcedureStatsTable], clips.Select(c => c.Table).ToArray());
            Assert.Equal(queryFirst, clips[0].FirstRow);
            Assert.Equal(procedureFirst, clips[1].FirstRow);
        }
    }
}
