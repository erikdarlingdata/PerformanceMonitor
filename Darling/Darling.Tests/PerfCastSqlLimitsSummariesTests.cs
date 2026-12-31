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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>How each SQL Server and edition limit finding maps to a PerfCast summary (#10526).</summary>
public sealed class PerfCastSqlLimitsSummariesTests
{
    private static readonly DateTime T0 = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);

    private static readonly SqlServerEditionInfo Standard2022 = new(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)");

    private static SqlLimitsRequest Request(
        double multiplier = 1, double? coresNeeded = null, int? cpuCount = null, int? sockets = null, int? coresPerSocket = null,
        IReadOnlyList<WorkerThreadSample>? workers = null, IReadOnlyList<DatabaseFileSize>? files = null,
        IReadOnlyList<IdentityCapacityLink>? identity = null, int? databases = null) =>
        new(Standard2022, cpuCount, multiplier, true, coresNeeded, null, databases, workers ?? [], files ?? [], identity ?? [], sockets, coresPerSocket);

    private static SqlLimitSummary Only(IReadOnlyList<SqlLimitSummary> summaries, SqlLimitKind kind) =>
        Assert.Single(summaries, s => s.Finding.Kind == kind);

    [Fact]
    public void ACrossingAtTodaysQueriesIsReachedAtToday()
    {
        // A sample at the max with a task waiting crosses at 1x.
        var result = SqlLimitsEngine.Evaluate(Request(workers: [new WorkerThreadSample(T0, 600, 512, WorkQueueCount: 5)]));
        var summaries = SqlLimitsSummaries.Map(result, multiplierApplied: 1, highestMultiplierOffered: 2.5, growthHolds: true);

        Assert.Equal(result.Findings.Count, summaries.Count);
        var workers = Only(summaries, SqlLimitKind.WorkerThreads);
        Assert.True(workers.Finding.Crossed);
        Assert.Equal(new PerfCastSubject("server", "worker threads"), workers.Summary.Subject);
        Assert.Equal(600d, workers.Summary.TodayUse);
        Assert.Equal(new PerfCastLimit("worker threads", 512, "threads", "the instance's max worker threads"), workers.Summary.Limit);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, workers.Summary.Headroom.State);
        Assert.Equal(1d, workers.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(SqlLimitsSummaries.QueriesUnit, workers.Summary.Headroom.GrowthUnit);
        Assert.Equal(2.5, workers.Summary.Headroom.HighestMultiplierOffered);
        Assert.Equal(workers.Finding.Sentence, workers.Summary.Headroom.Sentence);
        // Untested rides beside the state, never as it.
        Assert.True(workers.Untested);
        Assert.Equal(result.Assumptions.Select(a => a.Key), workers.Summary.Assumptions.Select(a => a.Key));
        Assert.False(workers.Summary.LowConfidence);
        Assert.Null(workers.Summary.QuietSentence);
    }

    [Fact]
    public void ACrossingAtGrowthIsReachedWithGrowthAtTheMultiplierApplied()
    {
        // 2 sockets of 8 cores and 16 logical CPUs: at 1.6x queries CPU needs 30 cores, and SQL Server 2022 Standard can use 24.
        var growth = SqlLimitsEngine.Evaluate(Request(multiplier: 1.6, coresNeeded: 29.2, cpuCount: 16, sockets: 2, coresPerSocket: 8));
        var today = SqlLimitsEngine.Evaluate(Request(multiplier: 1, coresNeeded: 12, cpuCount: 16, sockets: 2, coresPerSocket: 8));
        var cores = Assert.Single(SqlLimitsSummaries.Map(growth, 1.6, 2, growthHolds: true, today), s => s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject);

        Assert.True(cores.Finding.Crossed);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, cores.Summary.Headroom.State);
        Assert.Equal(1.6, cores.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(2d, cores.Summary.Headroom.HighestMultiplierOffered);
        Assert.Equal(SqlLimitsSummaries.QueriesUnit, cores.Summary.Headroom.GrowthUnit);
        Assert.Equal(30d, cores.Summary.TodayUse);
        Assert.False(cores.Untested);

        // The same crossing while the CPU slice's growth does not hold is labeled untested, its state unchanged.
        var unheld = Assert.Single(SqlLimitsSummaries.Map(growth, 1.6, 2, growthHolds: false, today), s => s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, unheld.Summary.Headroom.State);
        Assert.True(unheld.Untested);

        // Crossed at today's queries too, it is reached today, not with growth.
        var crossedToday = SqlLimitsEngine.Evaluate(Request(multiplier: 1, coresNeeded: 25, cpuCount: 16, sockets: 2, coresPerSocket: 8));
        var already = Assert.Single(SqlLimitsSummaries.Map(growth, 1.6, 2, growthHolds: true, crossedToday), s => s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, already.Summary.Headroom.State);
        Assert.Equal(1d, already.Summary.Headroom.ReachedAtMultiplier);
    }

    [Fact]
    public void ACrossingAtTodaysQueriesUnderGrowthStatesTodaysUseAndSaysSo()
    {
        // SQL Server 2022 Standard can use 24 cores. At 1.6x queries CPU needs 29.2 cores (30), and at today's queries 25, so it is crossed today.
        var growth = SqlLimitsEngine.Evaluate(Request(multiplier: 1.6, coresNeeded: 29.2, cpuCount: 16, sockets: 2, coresPerSocket: 8));
        var today = SqlLimitsEngine.Evaluate(Request(multiplier: 1, coresNeeded: 25, cpuCount: 16, sockets: 2, coresPerSocket: 8));
        var cores = Assert.Single(SqlLimitsSummaries.Map(growth, 1.6, 2, growthHolds: true, today), s => s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject);

        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, cores.Summary.Headroom.State);
        Assert.Equal(1d, cores.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(
            "At today's queries, CPU needs 25 cores, and this edition can use 24. Today's queries already reach this limit. At 1.6x queries, CPU needs 30 cores, and this edition can use 24.",
            cores.Finding.Sentence);
        Assert.Equal(25d, cores.Finding.Used);
        Assert.Equal(25d, cores.Summary.TodayUse);
        Assert.Equal(cores.Finding.Sentence, cores.Summary.Headroom.Sentence);
        Assert.True(cores.Finding.Crossed);

        // Crossed only with growth, the finding keeps the use and sentence at the multiplier applied.
        var notToday = SqlLimitsEngine.Evaluate(Request(multiplier: 1, coresNeeded: 12, cpuCount: 16, sockets: 2, coresPerSocket: 8));
        var withGrowth = Assert.Single(SqlLimitsSummaries.Map(growth, 1.6, 2, growthHolds: true, notToday), s => s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, withGrowth.Summary.Headroom.State);
        Assert.Equal("At 1.6x queries, CPU needs 30 cores, and this edition can use 24.", withGrowth.Finding.Sentence);
        Assert.Equal(30d, withGrowth.Finding.Used);
    }

    [Fact]
    public void ALimitNoMultiplierMovesIsJudgedAtTodaysUse()
    {
        // 6 sockets cross the 4 SQL Server 2022 Standard can use, whatever multiplier the CPU slice applied: reached today, no growth offered.
        var result = SqlLimitsEngine.Evaluate(Request(multiplier: 1.6, coresNeeded: 10, cpuCount: 24, sockets: 6, coresPerSocket: 4));
        var sockets = Only(SqlLimitsSummaries.Map(result, 1.6, 2, growthHolds: true), SqlLimitKind.EditionSockets);

        Assert.True(sockets.Finding.Crossed);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, sockets.Summary.Headroom.State);
        Assert.Equal(1d, sockets.Summary.Headroom.HighestMultiplierOffered);
        Assert.Equal(new PerfCastSubject("server", "sockets"), sockets.Summary.Subject);
    }

    [Fact]
    public void ALimitNotCrossedIsNotReached()
    {
        var result = SqlLimitsEngine.Evaluate(Request(
            files: [new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 500, MaxSizeMb: 1000)],
            identity: [new IdentityCapacityLink("db1", "dbo", "orders", "order_id", 40, false, T0, T0.AddDays(90))]));
        var summaries = SqlLimitsSummaries.Map(result, 1.6, 2, growthHolds: true);

        var file = Only(summaries, SqlLimitKind.FileSize);
        Assert.False(file.Finding.Crossed);
        Assert.Equal(PerfCastHeadroomState.NotReached, file.Summary.Headroom.State);
        Assert.Null(file.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(new PerfCastSubject("file", "db1 db1_data"), file.Summary.Subject);
        Assert.Equal(SqlLimitsSummaries.DataUnit, file.Summary.Headroom.GrowthUnit);
        Assert.Equal(1d, file.Summary.Headroom.HighestMultiplierOffered);
        Assert.False(file.Untested);

        // An identity column keeps its own projected run-out date beside a not reached state.
        var column = Only(summaries, SqlLimitKind.IdentityColumn);
        Assert.Equal(PerfCastHeadroomState.NotReached, column.Summary.Headroom.State);
        Assert.Equal(new PerfCastSubject("column", "db1.dbo.orders.order_id"), column.Summary.Subject);
        Assert.Equal(T0.AddDays(90), column.Summary.Headroom.ReachedAtUtc);
        Assert.Equal(SqlLimitsSummaries.DataUnit, column.Summary.Headroom.GrowthUnit);
    }

    [Fact]
    public void AnUntestedLimitKeepsItsStateAndCarriesTheLabelBesideIt()
    {
        // Worker threads are untested by the engine. At 2x a sample at 300 of 512 projects to 600 and crosses with growth, untested.
        var result = SqlLimitsEngine.Evaluate(Request(multiplier: 2, workers: [new WorkerThreadSample(T0, 300, 512, WorkQueueCount: 0)]));
        var today = SqlLimitsEngine.Evaluate(Request(multiplier: 1, workers: [new WorkerThreadSample(T0, 300, 512, WorkQueueCount: 0)]));
        var workers = Only(SqlLimitsSummaries.Map(result, 2, 2, growthHolds: true, today), SqlLimitKind.WorkerThreads);

        Assert.True(workers.Finding.Untested);
        Assert.True(workers.Untested);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, workers.Summary.Headroom.State);
        Assert.NotEqual(PerfCastHeadroomState.Untested, workers.Summary.Headroom.State);
        Assert.Equal(2d, workers.Summary.Headroom.ReachedAtMultiplier);
    }

    [Fact]
    public void ADatabaseSizeMapsToTheDatabaseSubject()
    {
        // SQL Server 2022 Express caps a database at 10,240 MB: a 12,000 MB database crosses it today.
        var express = new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Express Edition (64-bit)");
        var result = SqlLimitsEngine.Evaluate(new SqlLimitsRequest(express, 4, 1, true, null, null, 1, [],
            [new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 12000, MaxSizeMb: -1)], []));
        var database = Only(SqlLimitsSummaries.Map(result, 1, 1, growthHolds: false), SqlLimitKind.DatabaseSize);

        Assert.True(database.Finding.Crossed);
        Assert.Equal(new PerfCastSubject("database", "db1"), database.Summary.Subject);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, database.Summary.Headroom.State);
        Assert.Equal(SqlLimitsSummaries.DataUnit, database.Summary.Headroom.GrowthUnit);
        Assert.False(database.Untested);
    }
}
