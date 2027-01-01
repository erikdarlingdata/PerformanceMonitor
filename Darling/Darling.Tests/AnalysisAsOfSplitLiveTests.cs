/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: reads only the scratch database each test mints. */
/// <summary>
/// #11347: an analysis pass anchored at an instant answers the same from the interval tables as from raw Query Store. An interval
/// collected once before the end and again after it holds only its later snapshot in the table, and the table's row is read as
/// raw's newest snapshot at or before the end. The rows are written through the collector's own write path (raw rows, then the
/// interval tables), and raw is forced as the source by moving the table's coverage past the read's collection bound.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalysisAsOfSplitLiveTests
{
    private const int ServerId = -11347001;
    private const string Db = "asofsplit";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }
        public required DarlingCollectorRunner Runner { get; init; }
        public required CollectorContext Context { get; init; }
        public required ServerRuntime Server { get; init; }
        public DateTime End { get; init; }

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }

        /// <summary>One snapshot of an interval, written through the collector's write path and stamped <paramref name="collectedAt"/>.</summary>
        public async Task WriteAsync(
            string type, long queryId, long planId, DateTime first, DateTime last, long executions, long cpuUs, DateTime collectedAt, CancellationToken ct)
        {
            var row = new QueryStoreCollector.Row
            {
                DatabaseName = Db,
                QueryId = queryId,
                PlanId = planId,
                ExecutionTypeDesc = type,
                FirstExecutionTime = first,
                LastExecutionTime = last,
                QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
                QueryPlanHash = "0x" + planId.ToString("X8", CultureInfo.InvariantCulture),
                QueryText = "SELECT " + queryId.ToString(CultureInfo.InvariantCulture),
                ExecutionCount = executions,
                AvgCpuTimeUs = cpuUs,
                AvgDurationUs = cpuUs * 3,
                IsForcedPlan = false,
                ForceFailureCount = 0,
                RuntimeStatsIntervalId = planId,
                IntervalStartTimeUtc = first,
            };
            await Runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, [row], Server, collectedAt, Context, ct);
        }

        public async Task ExecAsync(string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
        {
            await using var command = new NpgsqlCommand(sql, Connection);
            command.Parameters.AddRange(parameters);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    /// <param name="ct">The test's token.</param>
    /// <param name="endAgo">How far before now the pass's end is, three hours unless a test needs an end the wide table's horizon has passed.</param>
    private static async Task<Rig> SeedAsync(CancellationToken ct, TimeSpan? endAgo = null)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11347 as_of split live tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var insert = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, 'asofsplit', 'asofsplit', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", connection))
        {
            insert.Parameters.AddWithValue(ServerId);
            await insert.ExecuteNonQueryAsync(ct);
        }

        var now = LiveClock.Now();
        var end = now.AddTicks(-(now.Ticks % TimeSpan.TicksPerSecond)) - (endAgo ?? TimeSpan.FromHours(3));
        return new Rig
        {
            Scratch = scratch,
            Connection = connection,
            Postgres = postgres,
            Runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator()),
            Context = new CollectorContext { ServerId = ServerId, ServerName = "asofsplit-host", CollectionTime = DateTime.SpecifyKind(now, DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() },
            Server = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "asofsplit", Host = "asofsplit-host" },
                ConnectionString = "Server=asofsplit-host",
                Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
                StorageName = "asofsplit-host",
                ServerId = ServerId,
                EngineEdition = 3,
            },
            End = end,
        };
    }

    /// <summary>The table is the source when its coverage starts before the read's collection bound, raw when it starts after it.</summary>
    private static Task SetCoverageAsync(Rig rig, DateTime filledSince, CancellationToken ct) =>
        rig.ExecAsync(
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = $1 WHERE server_id = $2", ct,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = filledSince }, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });

    private static AnalysisContext AnchoredAt(DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = "asofsplit",
        TimeRangeStart = end.AddHours(-4),
        TimeRangeEnd = end,
        ServerUtcOffset = TimeSpan.Zero,
        AsOfUtc = end,
    };

    /// <summary>
    /// Builds every day of the anchored pass's comparison window up to three days before <paramref name="end"/>, starting from the product's own
    /// window floor (#11401): the floor is the day of the pass's start less the window, which is the day before end's date when end is under
    /// four hours past midnight UTC, so a loop from end's date left that day unbuilt and the live half read the whole window.
    /// </summary>
    private static async Task BuildWindowDaysAsync(Rig rig, DateTime end, CancellationToken ct)
    {
        var first = DateOnly.FromDateTime(PgFactCollector.PlanRegressionWindowFloor(AnchoredAt(end).TimeRangeStart.AddDays(-PgFactCollector.PlanRegressionWindowDays)));
        var last = DateOnly.FromDateTime(end.Date.AddDays(-3));
        for (var day = first; day <= last; day = day.AddDays(1))
        {
            await PlanRegressionDaily.BuildDayAsync(rig.Connection, ServerId, day, DateTime.UtcNow, ct);
        }
    }

    /// <summary>The fact, and the drill-down a caller runs for that pass, of a pass anchored at <paramref name="end"/>.</summary>
    private static async Task<(Fact? Fact, string DrillDown, AnalysisContext Pass)> ReadAsync(Rig rig, DateTime end)
    {
        var pass = AnchoredAt(end);
        var fact = (await new PgFactCollector(rig.Postgres).CollectFactsAsync(pass)).SingleOrDefault(f => f.Key == "PLAN_REGRESSION");
        var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
        await new PgDrillDownCollector(rig.Postgres).EnrichFindingsAsync([finding], pass);
        var listed = finding.DrillDown is not null && finding.DrillDown.TryGetValue("regressed_queries", out var rows)
            ? JsonSerializer.Serialize(rows)
            : "none";
        return (fact, listed, pass);
    }

    /// <summary>
    /// Query 1 ran a cheap plan five days before the end and a costly plan (ten times the CPU) in an interval that opened two hours
    /// before it. The costly interval was collected at the end's half hour before, and again half an hour after the end with more
    /// runs at twice the CPU, so the table holds the later snapshot. A pass anchored at the end counts the earlier one, from the
    /// table as it does from raw. Where raw no longer reaches the end the table's later snapshot stands, with a caveat.
    /// </summary>
    private static async Task SeedRegressionAsync(Rig rig, CancellationToken ct)
    {
        var end = rig.End;
        await rig.WriteAsync("Regular", 1, 11, end.AddDays(-5), end.AddDays(-5).AddMinutes(30), 100, 20_000, end.AddDays(-5).AddMinutes(40), ct);
        await rig.WriteAsync("Regular", 1, 12, end.AddHours(-2), end.AddHours(-1), 100, 200_000, end.AddMinutes(-30), ct);
        await rig.WriteAsync("Regular", 1, 12, end.AddHours(-2), end.AddMinutes(20), 140, 400_000, end.AddMinutes(30), ct);
        /* The table's floor: an old steady query. */
        await rig.WriteAsync("Regular", 2, 21, end.AddDays(-16), end.AddDays(-16).AddMinutes(30), 100, 2000, end.AddDays(-16).AddMinutes(40), ct);
    }

    [Theory]
    [InlineData("table")]
    [InlineData("days")]
    public async Task ThePlanRegressionFactAndItsDrillDown_OfAnAnchoredPass_AreTheSameFromTheTableAsFromRaw_ForAnIntervalCollectedAgainAfterTheEnd(string route)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        await SeedRegressionAsync(rig, ct);
        var end = rig.End;

        if (route == "days")
        {
            await BuildWindowDaysAsync(rig, end, ct);
        }

        /* Raw: the table's coverage starts after the read's collection bound. */
        await SetCoverageAsync(rig, end.AddDays(1), ct);
        var fromRaw = await ReadAsync(rig, end);
        Assert.False(fromRaw.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromRaw.Fact);
        Assert.Equal(1, fromRaw.Fact!.Metadata["offender_count"]);

        await SetCoverageAsync(rig, end.AddDays(-40), ct);
        var fromTable = await ReadAsync(rig, end);
        Assert.True(fromTable.Pass.PlanRegressionReadsIntervalTable);
        Assert.Equal(route == "days", fromTable.Pass.PlanRegressionWindowStart is not null);

        Assert.NotNull(fromTable.Fact);
        Assert.Equal(fromRaw.Fact.Value, fromTable.Fact!.Value);
        Assert.Equal(fromRaw.Fact.Metadata["offender_count"], fromTable.Fact.Metadata["offender_count"]);
        Assert.Equal(fromRaw.DrillDown, fromTable.DrillDown);
        Assert.NotEqual("none", fromTable.DrillDown);
        /* Raw reaches the end, so no interval is counted from a snapshot stored after it. */
        Assert.DoesNotContain(fromTable.Pass.CollectionFailures, f => f.Message.Contains("stored after the window's end", StringComparison.Ordinal));
    }

    /// <summary>
    /// The clock slack of the probe (#11347): a snapshot is stamped by the service's clock when its cycle starts, and the interval's
    /// <c>first_execution_time</c> is the monitored server's. A monitored clock running ahead of the service's, or a cycle that
    /// reads a database minutes after it stamped the cycle, puts <c>first_execution_time</c> after the snapshot's <c>collection_time</c>,
    /// and past the end when the snapshot was stamped just before it. The interval is then raw's newest snapshot at the end, and the
    /// table's later snapshot must be read as it, not dropped for having begun after the end.
    /// </summary>
    [Theory]
    [InlineData(-20, 30, "the monitored clock 30 minutes ahead of the service's")]
    [InlineData(-5, 10, "a same-clock cycle stamped 10 minutes before its first execution")]
    public async Task ThePlanRegressionFactAndItsDrillDown_OfAnAnchoredPass_AreTheSameFromTheTableAsFromRaw_ForAnIntervalStampedBeforeItsFirstExecution(
        int collectedMinutesFromEnd, int skewMinutes, string why)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        var end = rig.End;
        var collected = end.AddMinutes(collectedMinutesFromEnd);
        var first = collected.AddMinutes(skewMinutes);
        Assert.True(first > end, why);

        await rig.WriteAsync("Regular", 1, 11, end.AddDays(-5), end.AddDays(-5).AddMinutes(30), 100, 20_000, end.AddDays(-5).AddMinutes(40), ct);
        await rig.WriteAsync("Regular", 1, 12, first, first.AddMinutes(5), 100, 200_000, collected, ct);
        await rig.WriteAsync("Regular", 1, 12, first, first.AddMinutes(30), 140, 400_000, end.AddMinutes(40), ct);
        await rig.WriteAsync("Regular", 2, 21, end.AddDays(-16), end.AddDays(-16).AddMinutes(30), 100, 2000, end.AddDays(-16).AddMinutes(40), ct);

        await SetCoverageAsync(rig, end.AddDays(1), ct);
        var fromRaw = await ReadAsync(rig, end);
        Assert.False(fromRaw.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromRaw.Fact);
        Assert.Equal(1, fromRaw.Fact!.Metadata["offender_count"]);

        await SetCoverageAsync(rig, end.AddDays(-40), ct);
        var fromTable = await ReadAsync(rig, end);
        Assert.True(fromTable.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromTable.Fact);
        Assert.Equal(fromRaw.Fact.Value, fromTable.Fact!.Value);
        Assert.Equal(fromRaw.Fact.Metadata["offender_count"], fromTable.Fact.Metadata["offender_count"]);
        Assert.Equal(fromRaw.DrillDown, fromTable.DrillDown);
        Assert.NotEqual("none", fromTable.DrillDown);
        Assert.DoesNotContain(fromTable.Pass.CollectionFailures, f => f.Message.Contains("stored after the window's end", StringComparison.Ordinal));
    }

    /// <summary>
    /// #11358: Query Store's capture of the server's interval length, twice a day from four days before the end to the end, so the edge
    /// margin's trust test vouches for it (it needs a capture a day before the read starts and one for every database with wide rows).
    /// </summary>
    private static async Task SeedIntervalLengthAsync(Rig rig, int minutes, CancellationToken ct)
    {
        var configId = 1L;
        for (var at = rig.End.AddDays(-4); at <= rig.End; at = at.AddHours(12))
        {
            await rig.ExecAsync(
                "INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes) VALUES ($1, $2, $3, 'asofsplit', $4, $5)", ct,
                new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = configId++ },
                new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = at },
                new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId },
                new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Db },
                new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (long)minutes });
        }
    }

    /// <summary>The margin the late set's floor uses for the seeded server, as the read resolves it.</summary>
    private static Task<TimeSpan> LateFloorMarginAsync(Rig rig, CancellationToken ct) =>
        QueryStoreIntervalWide.ResolveEdgeMarginAsync(
            rig.Connection, ServerId, rig.End - QueryStoreIntervalWide.PurgeEdgeMargin, rig.End, 30, ct);

    /// <summary>
    /// #11358: a database with day-long intervals (1440 minutes) keeps a late row whose interval began 25 hours before the end, near the start of
    /// the span the table half is floored over, and the answer is the one raw gives, with no caveat. The floor is the measured margin, which is
    /// the full one for a day-long interval.
    /// </summary>
    [Fact]
    public async Task ThePlanRegressionFactAndItsDrillDown_OfAnAnchoredPass_KeepALateRowOfADayLongInterval_ThatBeganNearTheStartOfTheSpan()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        var end = rig.End;
        await SeedIntervalLengthAsync(rig, 1440, ct);

        await rig.WriteAsync("Regular", 1, 11, end.AddDays(-5), end.AddDays(-5).AddMinutes(30), 100, 20_000, end.AddDays(-5).AddMinutes(40), ct);
        await rig.WriteAsync("Regular", 1, 12, end.AddHours(-25), end.AddHours(-1), 100, 200_000, end.AddMinutes(-30), ct);
        await rig.WriteAsync("Regular", 1, 12, end.AddHours(-25), end.AddMinutes(20), 140, 400_000, end.AddMinutes(30), ct);
        await rig.WriteAsync("Regular", 2, 21, end.AddDays(-16), end.AddDays(-16).AddMinutes(30), 100, 2000, end.AddDays(-16).AddMinutes(40), ct);

        Assert.Equal(QueryStoreIntervalWide.PurgeEdgeMargin, await LateFloorMarginAsync(rig, ct));
        await SetCoverageAsync(rig, end.AddDays(1), ct);
        var fromRaw = await ReadAsync(rig, end);
        Assert.False(fromRaw.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromRaw.Fact);
        Assert.Equal(1, fromRaw.Fact!.Metadata["offender_count"]);

        await SetCoverageAsync(rig, end.AddDays(-40), ct);
        var fromTable = await ReadAsync(rig, end);
        Assert.True(fromTable.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromTable.Fact);
        Assert.Equal(fromRaw.Fact.Value, fromTable.Fact!.Value);
        Assert.Equal(fromRaw.Fact.Metadata["offender_count"], fromTable.Fact.Metadata["offender_count"]);
        Assert.Equal(fromRaw.DrillDown, fromTable.DrillDown);
        Assert.NotEqual("none", fromTable.DrillDown);
        Assert.DoesNotContain(fromTable.Pass.CollectionFailures, f => f.Message.Contains("stored after the window's end", StringComparison.Ordinal));
    }

    /// <summary>
    /// Query 1's costly interval opened two hours before the end and query 4's twelve hours before it, each collected before the end and again after it. Raw counts
    /// both. For a server of hourly intervals the late set's measured floor keeps the first and leaves out the second, which hourly intervals never store.
    /// </summary>
    private static async Task SeedHourlyRegressionsAsync(Rig rig, CancellationToken ct)
    {
        var end = rig.End;
        var below = end.AddHours(-12);
        await SeedRegressionAsync(rig, ct);
        await rig.WriteAsync("Regular", 4, 41, end.AddDays(-5), end.AddDays(-5).AddMinutes(30), 100, 20_000, end.AddDays(-5).AddMinutes(40), ct);
        await rig.WriteAsync("Regular", 4, 42, below, end.AddHours(-1), 100, 200_000, end.AddMinutes(-30), ct);
        await rig.WriteAsync("Regular", 4, 42, below, end.AddMinutes(20), 140, 400_000, end.AddMinutes(30), ct);
    }

    /// <summary>
    /// #11358: a server with hourly intervals floors the late set at the measured margin, which is shorter than the full one. A late row inside
    /// the margin is read as raw reads it, and a late row below the floor is left out. Query 1 holds the first, query 4 the second: a row whose
    /// interval began 12 hours before the end and was collected again after it, which hourly intervals never store (the store keeps
    /// <c>first_execution_time &gt; collection_time - margin</c>), so it stands for the rows the floor is allowed to leave out.
    /// </summary>
    [Fact]
    public async Task ThePlanRegressionFact_OfAnAnchoredPass_FloorsTheLateSetAtTheMeasuredMargin_OfAServerWithHourlyIntervals()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        var end = rig.End;
        await SeedIntervalLengthAsync(rig, 60, ct);

        var margin = await LateFloorMarginAsync(rig, ct);
        Assert.True(margin < QueryStoreIntervalWide.PurgeEdgeMargin, "the trust test must vouch for the seeded interval length, or this test reads the fallback margin");
        Assert.True(end.AddHours(-12) < end - margin - QueryStoreIntervalWide.AsOfProbeClockSlack);

        await SeedHourlyRegressionsAsync(rig, ct);

        await SetCoverageAsync(rig, end.AddDays(1), ct);
        var fromRaw = await ReadAsync(rig, end);
        Assert.False(fromRaw.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromRaw.Fact);
        Assert.Equal(2, fromRaw.Fact!.Metadata["offender_count"]);

        await SetCoverageAsync(rig, end.AddDays(-40), ct);
        var fromTable = await ReadAsync(rig, end);
        Assert.True(fromTable.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromTable.Fact);
        /* Query 1's late row is inside the margin: counted from the table as raw counts it. Query 4's is below the floor: left out. */
        Assert.Equal(1, fromTable.Fact!.Metadata["offender_count"]);
        Assert.Contains("\"query_id\":1,", fromTable.DrillDown, StringComparison.Ordinal);
        Assert.DoesNotContain("\"query_id\":4,", fromTable.DrillDown, StringComparison.Ordinal);
    }

    /// <summary>
    /// #11358: an end past the wide table's horizon (the days it reaches into are older than <see cref="QueryStoreIntervalPartitions.WideHorizonDays"/>) takes the
    /// full margin, not a measured one: the trust test lists databases from the wide table, which no longer holds those days, so it cannot vouch. The seeded server
    /// has hourly intervals and the trust test would vouch for them here (the first assert), so a late row of an interval that began twelve hours before the end is
    /// left out by a measured floor and kept by the full one. The answer is raw's.
    /// </summary>
    [Fact]
    public async Task ThePlanRegressionFact_OfAnAnchoredPass_EndingPastTheWideTablesHorizon_TakesTheFullMargin_AndAnswersAsRawDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct, TimeSpan.FromDays(QueryStoreIntervalPartitions.WideHorizonDays + 2));
        var end = rig.End;
        Assert.True(end - QueryStoreIntervalWide.PurgeEdgeMargin < DateTime.UtcNow.AddDays(-QueryStoreIntervalPartitions.WideHorizonDays), "the end must be past the horizon");
        await SeedIntervalLengthAsync(rig, 60, ct);
        Assert.True(
            await LateFloorMarginAsync(rig, ct) < QueryStoreIntervalWide.PurgeEdgeMargin,
            "the trust test must vouch for the seeded interval length, or the guard is not what keeps the full margin");

        await SeedHourlyRegressionsAsync(rig, ct);

        await SetCoverageAsync(rig, end.AddDays(1), ct);
        var fromRaw = await ReadAsync(rig, end);
        Assert.False(fromRaw.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromRaw.Fact);
        Assert.Equal(2, fromRaw.Fact!.Metadata["offender_count"]);

        await SetCoverageAsync(rig, end.AddDays(-40), ct);
        var fromTable = await ReadAsync(rig, end);
        Assert.True(fromTable.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(fromTable.Fact);
        Assert.Equal(2, fromTable.Fact!.Metadata["offender_count"]);
        Assert.Equal(fromRaw.DrillDown, fromTable.DrillDown);
        Assert.Contains("\"query_id\":4,", fromTable.DrillDown, StringComparison.Ordinal);
    }

    /// <summary>
    /// #11358: the failure read floors the late set at the measured margin too. Query 20 timed out five times in an interval that opened two hours before the end
    /// and query 21 five times in one that opened twelve hours before it, each collected before the end and again after it. Raw flags both. For a server of hourly
    /// intervals the table read keeps query 20, whose interval is inside the margin, and leaves out query 21, which hourly intervals never store.
    /// </summary>
    [Fact]
    public async Task TheFailureRead_OfAnAnchoredPass_FloorsTheLateSetAtTheMeasuredMargin_OfAServerWithHourlyIntervals()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        var end = rig.End;
        await SeedIntervalLengthAsync(rig, 60, ct);
        var margin = await LateFloorMarginAsync(rig, ct);
        Assert.True(margin < QueryStoreIntervalWide.PurgeEdgeMargin, "the trust test must vouch for the seeded interval length, or this test reads the fallback margin");
        Assert.True(end.AddHours(-12) < end - margin - QueryStoreIntervalWide.AsOfProbeClockSlack);

        await rig.WriteAsync("Aborted", 20, 201, end.AddHours(-2), end.AddHours(-1), 5, 1000, end.AddMinutes(-30), ct);
        await rig.WriteAsync("Aborted", 20, 201, end.AddHours(-2), end.AddMinutes(10), 9, 1000, end.AddMinutes(30), ct);
        await rig.WriteAsync("Aborted", 21, 211, end.AddHours(-12), end.AddHours(-11), 5, 1000, end.AddHours(-11).AddMinutes(5), ct);
        await rig.WriteAsync("Aborted", 21, 211, end.AddHours(-12), end.AddMinutes(10), 9, 1000, end.AddMinutes(30), ct);
        await rig.WriteAsync("Regular", 2, 21, end.AddDays(-16), end.AddDays(-16).AddMinutes(30), 100, 2000, end.AddDays(-16).AddMinutes(40), ct);

        /* The failure read's own gate asks the wide table's coverage, not the latest table's. */
        async Task CoverFromAsync(DateTime filledSince)
        {
            await SetCoverageAsync(rig, filledSince, ct);
            await rig.ExecAsync(
                "UPDATE collect.query_store_interval_wide_coverage SET filled_since = $1 WHERE server_id = $2", ct,
                new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = filledSince }, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        }

        await CoverFromAsync(end.AddDays(1));
        var fromRaw = await ReadAsync(rig, end);
        Assert.NotNull(fromRaw.Fact);
        Assert.Equal(2, fromRaw.Fact!.Metadata["failure_offender_count"]);

        await CoverFromAsync(end.AddDays(-40));
        var fromTable = await ReadAsync(rig, end);
        Assert.NotNull(fromTable.Fact);
        Assert.Equal(1, fromTable.Fact!.Metadata["failure_offender_count"]);
        Assert.Equal(20L, Convert.ToInt64(fromTable.Fact.Metadata["worst_timeout_query_id"], CultureInfo.InvariantCulture));
        Assert.Equal(5L, Convert.ToInt64(fromTable.Fact.Metadata["worst_timeout_recent_runs"], CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task ThePlanRegressionFact_OfAnAnchoredPass_CountsTheTableRowStoredAfterTheEnd_AndSaysSo_WhereRawNoLongerReachesTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        await SeedRegressionAsync(rig, ct);
        var end = rig.End;

        /* Raw has aged past the end: nothing of it is left at or before the end, the table's rows are untouched. */
        await rig.ExecAsync("DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time <= $2", ct,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        await SetCoverageAsync(rig, end.AddDays(-40), ct);

        var read = await ReadAsync(rig, end);
        Assert.True(read.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(read.Fact);
        Assert.Equal(1, read.Fact!.Metadata["offender_count"]);
        Assert.Contains(read.Pass.CollectionFailures, f => f.Message.Contains("stored after the window's end", StringComparison.Ordinal));

        /* The caveat is a family that answered, so no surface reads it as an unread family: the sentence carries its message and not
           "could not be read", and the payload counts no failed family and keeps the entry. */
        var sentence = CollectionCaveats.Describe(read.Pass.CollectionFailures, 16);
        Assert.NotNull(sentence);
        Assert.Contains("stored after the window's end", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("could not be read", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("nothing from those families was scored", sentence, StringComparison.Ordinal);
        var block = JsonSerializer.SerializeToNode(CollectionCaveats.ToPayload(read.Pass.CollectionFailures, 16))!.AsObject();
        Assert.Equal(0, block["families_failed"]!.GetValue<int>());
        Assert.Contains(block["entries"]!.AsArray(), e => e!["message"]!.GetValue<string>().Contains("stored after the window's end", StringComparison.Ordinal));
    }

    /// <summary>#13588: the pass leaves out a database that the server holds only as a secondary, so that database's late row is no caveat.
    /// <paramref name="rawNearEnd"/> picks between the two caveat reads: raw that starts just before the end, and raw that does not reach it.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheLateRowCaveat_OfAnAnchoredPass_LeavesASecondaryDatabaseOut(bool rawNearEnd)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        await SeedRegressionAsync(rig, ct);
        var end = rig.End;
        await rig.WriteAsync("Aborted", 1, 12, end.AddHours(-2), end.AddMinutes(20), 5, 400_000, end.AddMinutes(30), ct);
        await rig.ExecAsync("DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time <= $2", ct,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        if (rawNearEnd)
            await rig.WriteAsync("Regular", 3, 31, end.AddMinutes(-10), end.AddMinutes(-5), 100, 5000, end.AddMinutes(-2), ct);
        await SetCoverageAsync(rig, end.AddDays(-40), ct);

        /* The control: as a primary the row counts and the pass says so. */
        Assert.Contains((await ReadAsync(rig, end)).Pass.CollectionFailures, f => f.Message.Contains("stored after the window's end", StringComparison.Ordinal));

        var pass = AnchoredAt(end);
        pass.SecondaryReplicaDatabases = new HashSet<string>(StringComparer.Ordinal) { Db };
        var facts = await new PgFactCollector(rig.Postgres).CollectFactsAsync(pass);

        Assert.DoesNotContain(facts, f => f.Key == "PLAN_REGRESSION");
        Assert.DoesNotContain(pass.CollectionFailures, f => f.Message.Contains("stored after the window's end", StringComparison.Ordinal));
    }

    /// <summary>#13435: raw reaches the end but starts two minutes before it, so the interval's own snapshot is gone and its table row counts.</summary>
    [Fact]
    public async Task ThePlanRegressionFact_OfAnAnchoredPass_CountsTheTableRow_AndSaysSo_WhereRawStartsJustBeforeTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        await SeedRegressionAsync(rig, ct);
        var end = rig.End;
        await rig.ExecAsync("DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time <= $2", ct,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        await rig.WriteAsync("Regular", 3, 31, end.AddMinutes(-10), end.AddMinutes(-5), 100, 5000, end.AddMinutes(-2), ct);
        await SetCoverageAsync(rig, end.AddDays(-40), ct);

        var read = await ReadAsync(rig, end);
        Assert.True(read.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(read.Fact);
        Assert.Equal(1, read.Fact!.Metadata["offender_count"]);
        Assert.Contains(read.Pass.CollectionFailures, f => f.Family == CollectionFailure.FamilyOf("CollectPlanRegressionFactsAsync"));
    }

    [Fact]
    public async Task ThePlanRegressionCaveat_OfAnAnchoredDailyRead_CountsOnlyTheRowsTheLiveHalfCarries()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        var end = rig.End;

        /* A row stored after the end for an interval of ten days before it: the built days answer for that day, and the live half reads from
           the live floor, so the row is not one the read counts from a snapshot stored after the end. */
        await rig.WriteAsync("Regular", 3, 31, end.AddDays(-10), end.AddDays(-10).AddMinutes(30), 100, 5000, end.AddMinutes(30), ct);
        await rig.WriteAsync("Regular", 2, 21, end.AddDays(-16), end.AddDays(-16).AddMinutes(30), 100, 2000, end.AddDays(-16).AddMinutes(40), ct);
        await BuildWindowDaysAsync(rig, end, ct);

        await rig.ExecAsync("DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time <= $2", ct,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        await SetCoverageAsync(rig, end.AddDays(-40), ct);

        var read = await ReadAsync(rig, end);
        Assert.True(read.Pass.PlanRegressionReadsIntervalTable);
        Assert.NotNull(read.Pass.PlanRegressionWindowStart);
        Assert.DoesNotContain(read.Pass.CollectionFailures, f => f.Message.Contains("stored after the window's end", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TheFailureRead_OfAnAnchoredPass_IsTheSameFromTheWideTableAsFromRaw_ForAnIntervalCollectedAgainAfterTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await SeedAsync(ct);
        var end = rig.End;

        /* Query 20 timed out five times in an interval collected before the end, and nine times (cumulative) when it was collected again after it. */
        await rig.WriteAsync("Aborted", 20, 201, end.AddHours(-3), end.AddHours(-2).AddMinutes(-30), 5, 1000, end.AddHours(-1), ct);
        await rig.WriteAsync("Aborted", 20, 201, end.AddHours(-3), end.AddMinutes(10), 9, 1000, end.AddMinutes(30), ct);
        await rig.WriteAsync("Regular", 2, 21, end.AddDays(-16), end.AddDays(-16).AddMinutes(30), 100, 2000, end.AddDays(-16).AddMinutes(40), ct);

        var windowStart = end.AddDays(-14);
        var recentStart = end.AddHours(-PlanRegressionFailureRule.RecentHours);
        var baselineHours = Math.Max(1.0, (recentStart - windowStart).TotalHours);
        async Task<List<(string, long, long, long, long, long, bool, bool, bool, bool)>> RunAsync(string sql, bool raw)
        {
            await using var command = new NpgsqlCommand(sql.Replace(PgSecondaryReplicaScope.Marker, string.Empty, StringComparison.Ordinal), rig.Connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, windowStart);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, recentStart);
            command.Parameters.AddWithValue(NpgsqlDbType.Double, (double)PlanRegressionFailureRule.RecentHours);
            command.Parameters.AddWithValue(NpgsqlDbType.Double, baselineHours);
            if (raw)
            {
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, windowStart.AddDays(-1));
            }

            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            var rows = new List<(string, long, long, long, long, long, bool, bool, bool, bool)>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5),
                    reader.GetBoolean(6), reader.GetBoolean(7), reader.GetBoolean(8), reader.GetBoolean(9)));
            }

            return rows;
        }

        var rawRows = await RunAsync(PgFactCollector.PlanRegressionFailureRawAsOfSql, raw: true);
        var wideRows = await RunAsync(PgFactCollector.PlanRegressionFailureWideAsOfSql, raw: false);
        Assert.Single(rawRows);
        Assert.Equal(5, rawRows[0].Item3);
        Assert.Equal(rawRows, wideRows);
    }
}
