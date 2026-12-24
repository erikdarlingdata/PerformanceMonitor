/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using static Darling.Tests.RdsCsvlogDiscardSupport;

namespace Darling.Tests;

/// <summary>A pass that throws does not lose the counts of the passes before it (#12851).</summary>
public sealed class RdsCsvlogPassCountTests
{
    [Fact]
    public async Task ADamagedLine_ReadBeforeAFailedStoreWrite_IsCountedByTheNextCycle()
    {
        var client = new ScriptedRds(
            (string.Empty, false, "0"),
            ("not a csvlog record\n", true, "A-1"),
            (Failed(1), false, "A-2"),
            (Failed(1), false, "A-2"),
            (string.Empty, false, "B-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var fail = true;
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, new RdsLogSource(_ => client))
        {
            RowWriter = (rows, _) =>
            {
                if (fail)
                {
                    fail = false;
                    throw new InvalidOperationException("The store write failed.");
                }

                return Task.FromResult(rows.Count);
            },
        };
        Task<RdsIngestOutcome> Cycle() => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        await Cycle();
        client.Files = Listing(FileA, FileB);
        await Assert.ThrowsAsync<InvalidOperationException>(Cycle);

        var next = await Cycle();

        Assert.Equal((1, 1), (next.Rows, next.CsvRecordsDiscarded));
    }

    [Fact]
    public async Task HeldCounts_GoOnlyToTheCallerThatReadThem()
    {
        var source = new RdsLogSource(_ => new ScriptedRds());
        await Assert.ThrowsAsync<InvalidOperationException>(() => FailAfter(source, "first", 3));

        Assert.Equal(1, (await Succeed(source, "second", 1)).Rows);
        Assert.Equal(4, (await Succeed(source, "first", 1)).Rows);
    }

    [Fact]
    public async Task HeldCounts_SurviveASecondFailedCycle_AndAreUsedOnce()
    {
        var source = new RdsLogSource(_ => new ScriptedRds());
        await Assert.ThrowsAsync<InvalidOperationException>(() => FailAfter(source, "first", 3));
        await Assert.ThrowsAsync<InvalidOperationException>(() => FailAfter(source, "first", 2));

        Assert.Equal(6, (await Succeed(source, "first", 1)).Rows);
        Assert.Equal(1, (await Succeed(source, "first", 1)).Rows);
    }

    private static Task<RdsIngestOutcome> Succeed(RdsLogSource source, string caller, int rows)
        => source.RunPassesAsync(caller, 1, Host, () => Task.FromResult((RdsIngestOutcome.Read(rows), false)));

    /* One finished pass of rows, then a pass that throws. */
    private static Task<RdsIngestOutcome> FailAfter(RdsLogSource source, string caller, int rows)
    {
        var passes = 0;
        return source.RunPassesAsync(caller, 1, Host, () => ++passes == 1
            ? Task.FromResult((RdsIngestOutcome.Read(rows), true))
            : throw new InvalidOperationException("The store write failed."));
    }
}
