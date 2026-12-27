/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins the parity contract of the extracted running_jobs definition — notably the ONLY collector
/// without a collection_id prefix column, plus the p95/HHMMSS-decode query and 10-column payload.
/// </summary>
public sealed class RunningJobsCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    [Fact]
    public void NoCollectionId_IsThePinnedException()
    {
        Assert.False(RunningJobsCollector.Instance.IncludesCollectionId);
        /* Every other definition keeps the standard 4-column prefix. */
        Assert.True(WaitStatsCollector.Instance.IncludesCollectionId);
        Assert.True(SessionStatsCollector.Instance.IncludesCollectionId);
    }

    [Fact]
    public void AppliesTo_SkipsAzureSqlDbRdsAndNoMsdb_ButCollectsOnPremAndManagedInstance()
    {
        /* Azure SQL DB has no SQL Agent (msdb unreachable) — skip rather than log a per-cycle ERROR. */
        Assert.False(RunningJobsCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAzureSqlDb = true }));
        /* AWS RDS blocks msdb.dbo.syssessions (the join needs sysadmin, which RDS never grants) — it would
           raise "SELECT permission was denied" every cycle, so skip it there. */
        Assert.False(RunningJobsCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAwsRds = true }));
        /* NOT gated on msdb access (#2559). It is a GRANT rather than an engine capability, and it was
           probed once and cached for the connection's life - so running the GRANT we advise did nothing
           until a restart. This now attempts and fails into PERMISSIONS, which error 916 already maps to,
           and CollectorHealthClassifier bands a never-permitted collector as NO_PERMISSIONS ahead of
           FAILING, so it does not read as broken. */
        Assert.True(RunningJobsCollector.Instance.AppliesTo(new CollectorTargetInfo { HasMsdbAccess = false }));
        /* Managed Instance has Agent; on-prem collects too. */
        Assert.True(RunningJobsCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAzureManagedInstance = true }));
        Assert.True(RunningJobsCollector.Instance.AppliesTo(new CollectorTargetInfo()));
    }

    [Fact]
    public void NamesColumnsAndQuery_MatchSchema()
    {
        Assert.Equal("running_jobs", RunningJobsCollector.Instance.Name);
        var query = RunningJobsCollector.Instance.BuildQuery(CollectorTestContext.Make(s_deltas)).Text;
        Assert.Contains("msdb.dbo.sysjobactivity", query, StringComparison.Ordinal);
        Assert.Contains("PERCENTILE_CONT(0.95)", query, StringComparison.Ordinal);
        Assert.Contains("(jh.run_duration / 10000) * 3600", query, StringComparison.Ordinal);
        Assert.Equal(
            new[]
            {
                "job_name", "job_id", "job_enabled", "start_time", "current_duration_seconds",
                "avg_duration_seconds", "p95_duration_seconds", "successful_run_count",
                "is_running_long", "percent_of_average",
            },
            RunningJobsCollector.Instance.PayloadColumns.Select(c => c.Name).ToArray());
    }

    [Fact]
    public async Task ReadAndWrite_RoundTrip_WithNullPercentOfAverage()
    {
        var start = new DateTime(2026, 7, 2, 1, 0, 0, DateTimeKind.Utc);
        using var reader = new FakeCollectorDataReader(
            new object[] { "Nightly ETL", "9F0C", true, start, 4200L, 3600L, 4000L, 30L, true, 116.7m, 0, DBNull.Value },
            new object[] { "New Job", "AB12", true, start, 60L, 0L, 0L, 0L, false, DBNull.Value, 0, DBNull.Value });

        var rows = await RunningJobsCollector.Instance.ReadAsync(reader, CollectorTestContext.Make(s_deltas), CancellationToken.None);

        Assert.Equal(2, rows.Count);
        Assert.Null(rows[1].PercentOfAverage);

        var writer = new RecordingCollectorRowWriter();
        RunningJobsCollector.Instance.WritePayload(rows[0], writer, CollectorTestContext.Make(s_deltas));
        Assert.Equal(new object?[] { "Nightly ETL", "9F0C", true, start, 4200L, 3600L, 4000L, 30L, true, 116.7m }, writer.Values);
    }

    /// <summary>#13489: one job read before and after a clock change, each time with the seconds between the two local clocks.
    /// The job really ran one hour, its average. The zone's offset at the start is used where the engine gives it, else the one
    /// the first run saw.</summary>
    [Theory]
    [InlineData(-300, -240, 7200L, false)]
    /* A first-pass start of the repeated hour: after the change the engine reads it on the new offset, the kept one stands. */
    [InlineData(-240, -300, 0L, true, true)]
    [InlineData(-240, -300, 0L, false)]
    [InlineData(-300, -240, 7200L, true)]
    [InlineData(-240, -300, 0L, true)]
    public async Task ARunningJobsDuration_IsTheRealTimePassed_AcrossAClockChange(int offsetBefore, int offsetAfter, long localSeconds, bool zoneKnown, bool zoneMovesToNow = false)
    {
        var start = new DateTime(2026, 3, 8, 1, 30, 0);
        object atStart = zoneKnown ? offsetBefore : DBNull.Value;

        object[] Read(long seconds, int offsetNow, object zoneAnswer) =>
            new object[] { "Nightly ETL", "9F0C", true, start, seconds, 3600L, 3600L, 30L, seconds > 3600, 0m, offsetNow, zoneAnswer };

        var before = CollectorTestContext.Make(s_deltas);
        using (var reader = new FakeCollectorDataReader(Read(600L, offsetBefore, atStart)))
        {
            await RunningJobsCollector.Instance.ReadAsync(reader, before, CancellationToken.None);
        }

        var after = CollectorTestContext.Make(s_deltas, state: zoneKnown && !zoneMovesToNow ? null : before.PendingState);
        using var second = new FakeCollectorDataReader(Read(localSeconds, offsetAfter, zoneMovesToNow ? offsetAfter : atStart));
        var row = Assert.Single(await RunningJobsCollector.Instance.ReadAsync(second, after, CancellationToken.None));

        Assert.Equal(3600L, row.CurrentDurationSeconds);
        Assert.False(row.IsRunningLong);
        Assert.Equal(100.0m, row.PercentOfAverage);
    }
}
