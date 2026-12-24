/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: the I/O read latency and write latency baselines were two statements over the same 30 days of <c>file_io_stats</c>, so a first
/// anomaly pass over an archived store read every file twice. Both baselines now come out of one statement, whichever is asked for first.
/// </summary>
public sealed class IoLatencyBaselineScanTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = TestDataSeeder.TestServerId;
    private const string ServerName = TestDataSeeder.TestServerName;

    /* DuckDB sums doubles in no fixed order across threads (#11246), so the same rows give a mean that differs in the last bits from one read to the next.
       The seeded read series sits near 5.2 and the write series at 2.0, so 1e-9 hides the rounding and still tells the two series apart. A median is a
       quantile over the same rows and stays exact. */
    private const double MeanTolerance = 1e-9;

    private readonly DuckDbInitializer _duckDb;

    public IoLatencyBaselineScanTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private (BaselineProvider Provider, List<string> Scans) ProviderThatCountsScans()
    {
        var scans = new List<string>();
        var provider = new BaselineProvider(_duckDb)
        {
            StatementObserver = (metric, sql) =>
            {
                if (sql.Contains("v_file_io_stats", System.StringComparison.Ordinal))
                    lock (scans) scans.Add(metric);
            }
        };
        return (provider, scans);
    }

    [Fact]
    public async Task TheReadAndWriteLatencyBaselines_RunOneStatementPerCall_WhicheverIsAskedFirst()
    {
        await AnalyzeServerAsOfPhaseTests.SeedHistoryAsync(_duckDb, ServerId, ServerName, TestDataSeeder.TestPeriodEnd, 10, 0);
        var at = TestDataSeeder.TestPeriodStart;

        var (readFirst, readFirstScans) = ProviderThatCountsScans();
        var read = await readFirst.GetBaselineAsync(ServerId, MetricNames.IoLatency, at);
        var write = await readFirst.GetBaselineAsync(ServerId, MetricNames.IoWriteLatency, at);
        Assert.Equal([MetricNames.IoLatency], readFirstScans);

        var (writeFirst, writeFirstScans) = ProviderThatCountsScans();
        var writeAgain = await writeFirst.GetBaselineAsync(ServerId, MetricNames.IoWriteLatency, at);
        var readAgain = await writeFirst.GetBaselineAsync(ServerId, MetricNames.IoLatency, at);
        Assert.Equal([MetricNames.IoWriteLatency], writeFirstScans);

        /* One statement still answers each metric with its own rows: the write series counts only the LOG and tempdb rows
           (a different mean than the read series), and neither answer depends on which metric was asked for first. */
        Assert.True(read.SampleCount > 0);
        Assert.True(write.SampleCount > 0);
        Assert.Equal(read.SampleCount, readAgain.SampleCount);
        Assert.Equal(read.Mean, readAgain.Mean, MeanTolerance);
        Assert.Equal(read.Median, readAgain.Median);
        Assert.Equal(write.SampleCount, writeAgain.SampleCount);
        Assert.Equal(write.Mean, writeAgain.Mean, MeanTolerance);
        Assert.Equal(write.Median, writeAgain.Median);
        Assert.NotEqual(read.Mean, write.Mean);
    }
}
