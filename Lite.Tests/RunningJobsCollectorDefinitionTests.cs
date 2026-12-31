/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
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

    /// <summary>#13489: a job that no run saw before the clock change. The last run, which saw another job, bounds its start. All times
    /// are UTC: the change is at 07:00 in spring, 06:00 in autumn and 15:00 in the half-hour zone.</summary>
    [Theory]
    /* Started before the change, seen after it. */
    [InlineData("2026-03-08 06:58", -300, "2026-03-08 06:57", -300, "2026-03-08 07:03", -240, null, 300L)]
    [InlineData("2026-11-01 05:58", -240, "2026-11-01 05:57", -240, "2026-11-01 06:03", -300, null, 300L)]
    [InlineData("2026-04-04 14:58", 660, "2026-04-04 14:55", 660, "2026-04-04 15:03", 630, null, 300L)]
    /* The kept run may be 15 minutes older than the one before this. */
    [InlineData("2026-04-04 15:01", 630, "2026-04-04 14:43", 660, "2026-04-04 15:03", 630, 660, 120L)]
    /* Started after the change, in autumn in the second pass of the repeated hour, where the zone names the first. */
    [InlineData("2026-03-08 07:01", -240, "2026-03-08 06:57", -300, "2026-03-08 07:03", -240, null, 120L)]
    [InlineData("2026-11-01 06:01", -300, "2026-11-01 05:57", -240, "2026-11-01 06:03", -300, null, 120L)]
    [InlineData("2026-11-01 06:01", -300, "2026-11-01 05:57", -240, "2026-11-01 06:03", -300, -240, 120L)]
    /* The server moved to another zone, whose answer is not for the clock the job started on. */
    [InlineData("2026-05-05 12:00", -300, "2026-05-05 11:58", -300, "2026-05-05 12:05", 60, 60, 300L)]
    /* The collector was down over the change: both offsets fit, so the zone answers, and without one the job is an hour off. */
    [InlineData("2026-11-01 05:00", -240, "2026-11-01 04:00", -240, "2026-11-01 09:00", -300, -240, 14400L)]
    [InlineData("2026-11-01 05:00", -240, "2026-11-01 04:00", -240, "2026-11-01 09:00", -300, null, 10800L)]
    /* Such a gap, and a job that has run for less than the hour the clock moved: today's offset puts its start in the future. */
    [InlineData("2026-11-01 05:58", -240, "2026-11-01 04:00", -240, "2026-11-01 06:30", -300, null, 1920L)]
    /* The host's clock is 4 minutes ahead of the server's, then 20: too far to say anything, so today's offset stands. */
    [InlineData("2026-03-08 06:58", -300, "2026-03-08 07:01", -300, "2026-03-08 07:03", -240, null, 300L)]
    [InlineData("2026-03-08 06:58", -300, "2026-03-08 07:17", -300, "2026-03-08 07:03", -240, null, 3900L)]
    /* The offset of the last run is already the one of today, so nothing tells the start: 0 seconds, never a negative time. */
    [InlineData("2026-11-01 05:58", -240, "2026-11-01 05:57", -300, "2026-11-01 06:03", -300, null, 0L)]
    public async Task AJobFirstSeenAfterAClockChange_IsMeasuredFromTheStartTheLastRunAllows(
        string startUtc, int offsetAtStart, string lastRunUtc, int offsetAtLastRun, string seenUtc, int offsetNow, int? zoneAnswer, long expectedSeconds)
    {
        var last = await RunAsync(Utc(lastRunUtc), null, Job("OTHER", Utc(lastRunUtc).AddMinutes(-1), offsetAtLastRun, Utc(lastRunUtc), offsetAtLastRun));

        var run = await RunAsync(Utc(seenUtc), last.State, Job("9F0C", Utc(startUtc), offsetAtStart, Utc(seenUtc), offsetNow, zoneAnswer));

        Assert.Equal(expectedSeconds, Assert.Single(run.Rows).CurrentDurationSeconds);
    }

    /// <summary>#13489: runs without a job know no offset, but they move the time a new job must have started after. They write it
    /// once per quarter hour, and a server that never ran a job writes nothing.</summary>
    [Fact]
    public async Task RunsWithoutAJob_KeepTheLastOffset_AndWriteTheTimeOnceAQuarterHour()
    {
        var noon = Utc("2026-10-31 12:00");
        Assert.Null((await RunAsync(noon, null)).Written);

        var state = (await RunAsync(noon, null, Job("OTHER", noon.AddMinutes(-1), -240, noon, -240))).State;
        var change = Utc("2026-11-01 06:00");
        var writes = 0;
        for (var at = noon.AddMinutes(5); at < change; at = at.AddMinutes(5))
        {
            var idle = await RunAsync(at, state);
            writes += idle.Written is null ? 0 : 1;
            state = idle.State;
        }

        Assert.InRange(writes, 60, 72);
        var run = await RunAsync(change.AddMinutes(3), state, Job("9F0C", change.AddMinutes(-2), -240, change.AddMinutes(3), -300));
        Assert.Equal(300L, Assert.Single(run.Rows).CurrentDurationSeconds);
    }

    /// <summary>#13489: the state text of a build that kept job entries only is read as before, and what this build writes is
    /// name=minutes entries throughout, which that build reads.</summary>
    [Fact]
    public async Task TheStateTextOfJobEntriesOnly_IsStillRead_AndTheNewOneKeepsItsForm()
    {
        var start = Utc("2026-11-01 05:30");
        var seen = Utc("2026-11-01 07:30");
        var kept = new Dictionary<string, string>
        {
            [RunningJobsCollector.StartOffsetsStateKey] = $"9F0C@{start.AddMinutes(-240).Ticks.ToString(CultureInfo.InvariantCulture)}=-240;",
        };

        var run = await RunAsync(seen, kept, Job("9F0C", start, -240, seen, -300), Job("NEW", start, -240, seen, -300));

        Assert.Equal(new[] { 7200L, 3600L }, run.Rows.Select(r => r.CurrentDurationSeconds));
        var entries = run.Written!.Split(';', StringSplitOptions.RemoveEmptyEntries);
        Assert.Equal(3, entries.Length);
        Assert.All(entries, e => Assert.True(int.TryParse(e[(e.LastIndexOf('=') + 1)..], NumberStyles.Integer, CultureInfo.InvariantCulture, out _), e));
    }

    private static DateTime Utc(string text) =>
        DateTime.SpecifyKind(DateTime.Parse(text, CultureInfo.InvariantCulture), DateTimeKind.Utc);

    /// <summary>The row the statement gives for a job: its start on the server's clock then, and the seconds to the server's clock now.</summary>
    private static object[] Job(string id, DateTime startUtc, int offsetAtStart, DateTime nowUtc, int offsetNow, int? zoneAnswer = null)
    {
        var start = DateTime.SpecifyKind(startUtc.AddMinutes(offsetAtStart), DateTimeKind.Unspecified);
        var seconds = (long)(nowUtc.AddMinutes(offsetNow) - startUtc.AddMinutes(offsetAtStart)).TotalSeconds;
        return [id, id, true, start, seconds, 0L, 0L, 0L, false, DBNull.Value, offsetNow, zoneAnswer is { } zone ? zone : DBNull.Value];
    }

    /// <summary>One run at a time, with the state of the run before it: its rows, what it wrote, and the state after it.</summary>
    private static async Task<(List<RunningJobsCollector.Row> Rows, string? Written, IReadOnlyDictionary<string, string>? State)> RunAsync(
        DateTime atUtc, IReadOnlyDictionary<string, string>? state, params object[][] jobs)
    {
        var context = CollectorTestContext.Make(s_deltas, state: state, collectionTime: atUtc);
        using var reader = new FakeCollectorDataReader(jobs);
        var rows = await RunningJobsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        var written = context.PendingState.GetValueOrDefault(RunningJobsCollector.StartOffsetsStateKey);
        return (rows, written, written is null ? state : context.PendingState);
    }
}
