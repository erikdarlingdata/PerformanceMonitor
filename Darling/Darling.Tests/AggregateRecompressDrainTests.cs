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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10007: how the hourly start joins the perfmon job and the aggregate job, with the candidate reads stubbed. The drain's connection is never
/// opened here, so a chunk the stub hands it fails at once (a closed connection cannot begin a transaction), which is what these facts need:
/// an aggregate job that runs after a perfmon job with nothing left, one that is never reached after the perfmon job hit its failure limit, and
/// the pause the last perfmon chunk owes, which the first aggregate chunk waits out.
/// </summary>
public sealed class AggregateRecompressDrainTests
{
    private static PerfmonRegroupDrain NewDrain(
        CapturingTestLogger logger, List<TimeSpan> pauses,
        Func<NpgsqlConnection, Microsoft.Extensions.Logging.ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>> perfmon,
        Func<NpgsqlConnection, Microsoft.Extensions.Logging.ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>> aggregate)
        => new(
            _ => new ValueTask<NpgsqlConnection>(new NpgsqlConnection()), logger, TimescaleSupport.PerfmonRegroupReachDays, TimeSpan.FromSeconds(5),
            (pause, _) =>
            {
                pauses.Add(pause);
                return Task.CompletedTask;
            },
            readCandidates: perfmon, readAggregateCandidates: aggregate);

    private static TimescaleSupport.PerfmonRegroupRead Candidates(params string[] chunks)
        => new(
            TimescaleSupport.PerfmonRegroupReadStatus.Candidates,
            chunks.Select(chunk => new TimescaleSupport.PerfmonRegroupCandidate(chunk, "server_id")).ToList(), null);

    [Fact]
    public async Task TheAggregateJobRuns_AfterAPerfmonJobWithNothingLeft()
    {
        var ct = TestContext.Current.CancellationToken;
        var aggregateReads = 0;
        var drain = NewDrain(
            new CapturingTestLogger(), new List<TimeSpan>(),
            (_, _, _, _) => Task.FromResult(Candidates()),
            (_, _, _, _) =>
            {
                Interlocked.Increment(ref aggregateReads);
                return Task.FromResult(Candidates());
            });

        Assert.Equal(0, await drain.RunAllAsync(ct));
        Assert.Equal(1, aggregateReads);
    }

    [Fact]
    public async Task TheAggregateJobIsNeverReached_AfterAPerfmonJobHitItsFailureLimit_AndTheLogSaysSo()
    {
        var ct = TestContext.Current.CancellationToken;
        var logger = new CapturingTestLogger();
        var aggregateReads = 0;
        var drain = NewDrain(
            logger, new List<TimeSpan>(),
            (_, _, _, _) => Task.FromResult(Candidates("c1", "c2", "c3", "c4")),
            (_, _, _, _) =>
            {
                Interlocked.Increment(ref aggregateReads);
                return Task.FromResult(Candidates());
            });

        Assert.Equal(0, await drain.RunAllAsync(ct));
        Assert.Equal(0, aggregateReads);
        Assert.Single(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains("recompress does not run this time", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ThePauseTheLastPerfmonChunkOwes_IsWaitedOutBeforeTheFirstAggregateChunk()
    {
        var ct = TestContext.Current.CancellationToken;
        var pauses = new List<TimeSpan>();
        var drain = NewDrain(
            new CapturingTestLogger(), pauses,
            (_, _, _, _) => Task.FromResult(Candidates("perfmon-chunk")),
            (_, _, _, _) => Task.FromResult(Candidates("aggregate-chunk")));

        await drain.RunAllAsync(ct);

        /* The perfmon chunk fails and is skipped, so its job ends with the pause it owes unspent; the aggregate chunk then waits it out once.
           The aggregate chunk's own pause is never spent (nothing is left after it). */
        Assert.Equal(new[] { TimeSpan.FromSeconds(5) }, pauses);
    }
}
