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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8575: the Query Store interval still open is rated over the time it has covered, not over its whole length. A server with
/// two closed hourly intervals and an open one last captured 23.5 minutes in reads the open point as its executions over 1,410
/// seconds and marks it partial; the closed points keep their whole hour. An open interval last captured 30 seconds in is
/// unrated (a rate over a few seconds is noise) and counted in <c>unrated_points</c>. Both routes run: the raw read the MCP tool
/// uses where the corrected rollup is absent, and the rollup route's builder, which the viewer shares.
/// </summary>
/* #1776 own-store: not [Collection("live-postgres")]. The rollup route needs the continuous aggregates, so the test works entirely
   inside its own ScratchPostgres-created database. */
public sealed class QueryStoreOpenIntervalTrendLiveTests
{
    private const int ServerId = -958201;
    private const string ServerName = "qs-open-interval-trend";
    private const string Db = "AppDb";
    private const long OpenExecutions = 2_020_046;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheOpenInterval_IsRatedOverTheTimeItHasCovered_AndIsMarkedPartial_WhileClosedIntervalsKeepTheirHour()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live open-interval trend test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        /* The open interval began 40 minutes ago and ends 20 minutes from now. Two closed hourly intervals precede it. */
        var openStart = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-40));
        var closedA = openStart.AddHours(-2);
        var closedB = openStart.AddHours(-1);
        await SeedAsync(connection, ct, closedA.AddHours(1).AddMinutes(5), 41, closedA, 4_412_812, 1000);
        await SeedAsync(connection, ct, closedB.AddHours(1).AddMinutes(5), 42, closedB, 4_955_449, 1000);

        /* Captured 23.5 minutes into the interval, so 1,410 seconds covered. */
        await SeedAsync(connection, ct, openStart.AddSeconds(1410), 43, openStart, OpenExecutions, 1000);

        var rollupRoute = new QueryStoreTrendRouting.QueryStoreTrendRoute(UseRollup: true, RawStartUtc: closedA.AddHours(-1), RollupFloorUtc: null);

        AssertPartialPoint(await ReadToolAsync(postgres, ct));
        await AssertRollupRouteAsync(postgres, rollupRoute, ct);

        /* The viewer's own raw read rates the same way: its chart shows the open interval at its covered rate. */
        var viewerRaw = await ReadViewerRawAsync(postgres, ct);
        Assert.Equal(3, viewerRaw.Count);
        Assert.Equal(4_412_812d / 3600d, viewerRaw[0]!.Value, 6);
        Assert.Equal(OpenExecutions / 1410d, viewerRaw[2]!.Value, 6);

        /* The same interval last captured 30 seconds in: under a minute, so the point is unrated and counted. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_store_stats WHERE server_id = $1 AND runtime_stats_interval_id = 43", ServerId);
        await SeedAsync(connection, ct, openStart.AddSeconds(30), 43, openStart, 4_000, 1000);

        var brief = await ReadToolAsync(postgres, ct);
        var trend = brief.GetProperty("trend");
        Assert.Equal(3, trend.GetArrayLength());
        var open = trend[2];
        Assert.Equal(JsonValueKind.Null, open.GetProperty("executions_per_second").ValueKind);
        Assert.Equal(JsonValueKind.Null, open.GetProperty("elapsed_ms_per_second").ValueKind);
        Assert.Equal(4_000, open.GetProperty("execution_count").GetInt64());
        Assert.True(open.GetProperty("partial").GetBoolean());
        Assert.Equal(30, open.GetProperty("covered_seconds").GetDouble(), 6);
        Assert.Equal(1, brief.GetProperty("unrated_points").GetInt32());
        Assert.Contains("still open", brief.GetProperty("unrated_note").GetString());
        Assert.Equal(4_412_812d / 3600d, trend[0].GetProperty("executions_per_second").GetDouble(), 6);
        Assert.Null((await ReadViewerRawAsync(postgres, ct))[2]);

        var briefRollup = await ReadRollupAsync(postgres, rollupRoute, ct);
        Assert.False(briefRollup[2].HasRate);
        Assert.Equal(30, briefRollup[2].PartialCoveredSeconds!.Value, 6);

    }

    /// <summary>
    /// #13895: an interval that has ended stays open until a good Query Store run began after its end and read its database. Its rate is then over the
    /// 3,064 seconds its last capture covers. A later run closes it, also when that run stored no row and lies outside the range.
    /// </summary>
    [Fact]
    public Task AnEndedInterval_IsRatedOverItsCoveredTime_UntilAGoodRunHasReadItsDatabaseAfterItsEnd() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        var newest = Newest;
        await SeedAsync(connection, ct, newest.AddMinutes(5), 41, newest.AddHours(-1), 27_048, 1000);
        await SeedAsync(connection, ct, newest.AddSeconds(3064), 42, newest, 22_549, 1000);
        await CopyToIntervalTableAsync(connection, ct);

        Task AssertNewestAsync(double seconds) => AssertEveryStatementAsync(postgres, newest.AddHours(-1), newest.AddMinutes(61), ct,
            (27_048 / 3600d, null, 27_048), (22_549 / seconds, seconds < 3600 ? seconds : null, 22_549));

        /* No run in the log: the newest stored collection is the last read that is known. */
        await AssertNewestAsync(3064);

        await LogRunAsync(connection, ct, newest.AddSeconds(3070), "SUCCESS");
        await AssertNewestAsync(3064);

        /* Ends after the interval does, but began before it. */
        await LogRunAsync(connection, ct, newest.AddSeconds(3605), "SUCCESS", durationMs: 20_000);
        await LogRunAsync(connection, ct, newest.AddMinutes(62), "ERROR");
        await AssertNewestAsync(3064);

        await LogRunAsync(connection, ct, newest.AddMinutes(65), "SUCCESS",
            string.Format(System.Globalization.CultureInfo.InvariantCulture, PerformanceMonitor.Common.PartialDatabaseFailureNote.Format, 1, 2, Db, "refused"));
        await AssertNewestAsync(3064);

        await LogRunAsync(connection, ct, newest.AddMinutes(70), "SUCCESS");
        await AssertNewestAsync(3600);
    });

    /// <summary>
    /// #13895: the newest run failed on one of three databases. That one is rated over its own covered time, the others over their own whole intervals,
    /// and the point is the sum. Where the failed one covers 30 seconds the point has no rate, so its work is not left out without a word.
    /// </summary>
    [Fact]
    public Task ADatabaseTheNewestRunFailedToRead_IsRatedOverItsOwnCoveredTime_BesideDatabasesReadToTheEnd() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        var next = Newest.AddHours(1);
        await SeedAsync(connection, ct, Newest.AddMinutes(51), 51, Newest, 2 * 3060, 1000);
        await SeedAsync(connection, ct, next.AddMinutes(1), 52, Newest, 3 * 3600, 1000, "Other");
        await SeedAsync(connection, ct, next.AddMinutes(61), 53, Newest, 7200, 1000, "TwoHours", hours: 2);
        await SeedAsync(connection, ct, next.AddSeconds(30), 54, next, 50, 1000);
        await SeedAsync(connection, ct, next.AddMinutes(61), 55, next, 3600, 1000, "Other");
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, next.AddSeconds(35), "SUCCESS");
        await LogRunAsync(connection, ct, next.AddMinutes(65), "SUCCESS",
            string.Format(System.Globalization.CultureInfo.InvariantCulture, PerformanceMonitor.Common.PartialDatabaseFailureNote.Format, 1, 3, Db, "refused"));

        const long firstTotal = 2 * 3060 + 3 * 3600 + 7200;
        await AssertEveryStatementAsync(postgres, Newest, next.AddHours(1), ct, (2 + 3 + 1, 3060, firstTotal), (null, 30, 3650));

        await LogRunAsync(connection, ct, next.AddMinutes(70), "SUCCESS");
        await AssertEveryStatementAsync(postgres, Newest, next.AddHours(1), ct, (2 * 3060 / 3600d + 3 + 1, null, firstTotal), (3650 / 3600d, null, 3650));
    });

    /// <summary>
    /// #13895: a database with nothing new stores no row, though the runs read it. Without a stamp its covered time goes on to 30 minutes before the last run
    /// began, the longest a run leaves the running interval out, and with one to the stamp. A busy database beside it is covered to its newest row.
    /// </summary>
    [Fact]
    public Task AQuietDatabasesCoveredTime_GoesOnWithTheRunsThatFoundNothingNew() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct, Newest.AddMinutes(5), 61, Newest, 100, 1000);
        await SeedAsync(connection, ct, Newest.AddMinutes(51), 62, Newest, 10 * 3060, 1000, "Other");
        await CopyToIntervalTableAsync(connection, ct);

        /* A one second run, with the minute off that the log's start can be late: read at 55 minutes, so covered to 25. */
        await LogRunAsync(connection, ct, Newest.AddMinutes(56).AddSeconds(1), "SUCCESS");
        await AssertEveryStatementAsync(postgres, Newest, Newest.AddHours(1), ct, (10 + 100 / 1500d, 1500, 30_700));

        await StampAsync(connection, ct, Db, StampOf(Newest.AddMinutes(51)));
        await AssertEveryStatementAsync(postgres, Newest, Newest.AddHours(1), ct, (10 + 100 / 3060d, 3060, 30_700));
    });

    /// <summary>
    /// #13895: a database that worked in the first minute of the hour and is quiet since is rated up to the last run that read the running interval, which its
    /// stamp names, as the busy database beside it is. A stamp that is no time, or of an hour before, leaves the 30 minute rule. One after the interval's end closes it.
    /// </summary>
    [Fact]
    public Task AQuietDatabase_IsRatedUpToTheRunThatReadTheRunningIntervalAgain() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        var reread = Newest.AddSeconds(1870);
        await SeedAsync(connection, ct, Newest.AddSeconds(70), 71, Newest, 6000, 1000);
        await SeedAsync(connection, ct, reread, 72, Newest, 10 * 1870, 1000, "Other");
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, reread.AddSeconds(10), "SUCCESS", durationMs: 10_000);

        foreach (var stamp in new[] { null, "900000:1786449600", "9999999999999999999999", StampOf(Newest.AddMinutes(-20)) })
        {
            await StampAsync(connection, ct, Db, stamp);
            await AssertEveryStatementAsync(postgres, Newest, Newest.AddHours(1), ct, (10 + 6000 / 70d, 70, 24_700));
        }

        await StampAsync(connection, ct, Db, StampOf(reread));
        await AssertEveryStatementAsync(postgres, Newest, Newest.AddHours(1), ct, (10 + 6000 / 1870d, 1870, 24_700));

        /* The log puts this run's start a minute early, before the interval's end. The stamps have it exactly. */
        var next = Newest.AddMinutes(60).AddSeconds(40);
        await LogRunAsync(connection, ct, next.AddSeconds(10), "SUCCESS", durationMs: 10_000);
        await StampAsync(connection, ct, Db, StampOf(next));
        await StampAsync(connection, ct, "Other", StampOf(next));
        await AssertEveryStatementAsync(postgres, Newest, Newest.AddHours(1), ct, (24_700 / 3600d, null, 24_700));
    });

    /// <summary>
    /// #13895: a busy server's open interval with one short query in it. The short row gives the sum 20 decimals, and the scaling to the whole interval
    /// must not add to them: a rate over 792 ms a second with 26 decimals does not fit a .NET decimal, and the read of the whole trend fails.
    /// </summary>
    [Fact]
    public Task ABusyOpenInterval_WithAShortQueryInIt_IsReadByEveryStatement() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct, Newest.AddMinutes(5), 81, Newest, 1, 1000);
        await SeedAsync(connection, ct, Newest.AddSeconds(3067), 82, Newest, 3_000_000, 1000, queryId: 8L);
        await CopyToIntervalTableAsync(connection, ct);
        await AssertEveryStatementAsync(postgres, Newest, Newest.AddHours(1), ct, (3_000_001 / 3067d, 3067, 3_000_001));
    });

    /// <summary>
    /// #13927: collection stopped at 11:10 and began again at 14:00, one hour back. The 11:00 hour is partial while a hole of the database holds its end, whatever
    /// the later runs and the stamp say, and whole once the hole is cut below its end. The hours before and after the hole, and a database without one, are whole.
    /// An hour that holds only a part of the hole that is before its end is partial over its whole length.
    /// </summary>
    [Fact]
    public Task AnIntervalThatEndedInARecordedHole_IsPartial_UntilTheHoleIsCutBelowItsEnd() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        /* A session far from UTC: a time in a hole is UTC with and without a Z. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DO $do$ BEGIN EXECUTE format('ALTER DATABASE %I SET timezone = %L', current_database(), 'Asia/Tokyo'); END $do$");

        var stopped = Newest.AddMinutes(10);
        var end = Newest.AddHours(1);
        var resumed = Newest.AddHours(3);
        await SeedAsync(connection, ct, Newest.AddMinutes(5), 91, Newest.AddHours(-1), 3600, 1000);
        await SeedAsync(connection, ct, stopped, 92, Newest, 600, 1000);
        await SeedAsync(connection, ct, end.AddMinutes(1), 93, Newest, 7200, 1000, "Other");
        await SeedAsync(connection, ct, resumed.AddSeconds(30), 94, resumed.AddHours(-1), 3600, 1000);
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, resumed.AddMinutes(5), "SUCCESS");
        await StampAsync(connection, ct, Db, StampOf(resumed.AddMinutes(4)));

        async Task AssertHourAsync(string? hole, bool partial, bool lastPartial = false, double? wholeCovered = null)
        {
            await HoleAsync(connection, ct, Db, hole);
            await AssertEveryStatementAsync(postgres, Newest.AddHours(-1), resumed, ct,
                (1, null, 3600), (partial ? 1 + 2 : 7800 / 3600d, partial ? 600 : wholeCovered, 7800), (1, lastPartial ? 3600 : null, 3600));
        }

        var to = resumed.AddHours(-1);
        var hole = HoleOf(stopped, to);
        await AssertHourAsync(hole, partial: true);
        await AssertHourAsync(HoleOf(DateTime.SpecifyKind(stopped, DateTimeKind.Utc), DateTime.SpecifyKind(to, DateTimeKind.Utc)), partial: true);
        await AssertHourAsync(HoleOf(resumed.AddHours(2), resumed.AddHours(3)) + "," + hole, partial: true);
        await AssertHourAsync(HoleOf(stopped, end), partial: true);
        await AssertHourAsync(HoleOf(stopped, to.AddMinutes(55)), partial: true, lastPartial: true);
        await AssertHourAsync(HoleOf(to, to.AddMinutes(55)), partial: false, lastPartial: true);
        await AssertHourAsync(HoleOf(to.AddMinutes(1), to.AddMinutes(55)), partial: false, lastPartial: true);
        await AssertHourAsync(HoleOf(stopped, end.AddSeconds(-1)), partial: false, wholeCovered: 3600);

        foreach (var whole in new[] { HoleOf(end, to), hole + ",x", hole + "," + HoleOf(to, stopped), hole.Replace("2026-03-10", "2026-02-30", StringComparison.Ordinal), null })
        {
            await AssertHourAsync(whole, partial: false);
        }

        /* #13932: a range the backfill gave up. */
        await HoleAsync(connection, ct, Db, hole, QueryStoreBackfillState.LostKeyPrefix);
        await AssertHourAsync(null, partial: true);
    });

    /// <summary>
    /// #13927: a database whose last work was at 11:10 was still read by the runs until collection stopped, so the 11:00 hour is covered to half an hour before the
    /// last of them, and whole when that one began after 12:00. A failed run, also one whose note leaves names out, shrinks how far the next good one reads back: 40
    /// minutes after the last work it no longer reaches it, and counts only when another good run came before it.
    /// </summary>
    [Theory]
    [InlineData(Db)]
    [InlineData("A, B, C, and 2 more")]
    public Task AnIntervalThatEndedInAHole_IsCoveredByTheLastRunBeforeThePause(string failed) => WithStoreAsync(async (connection, postgres, ct) =>
    {
        var stopped = Newest.AddMinutes(10);
        var end = Newest.AddHours(1);
        await SeedAsync(connection, ct, stopped, 96, Newest, 600, 1000);
        await SeedAsync(connection, ct, end.AddMinutes(1), 97, Newest, 7200, 1000, "Other");
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, Newest.AddMinutes(185), "SUCCESS");
        await HoleAsync(connection, ct, Db, HoleOf(stopped, end.AddHours(1)));

        Task AssertHourAsync(double perSecond, double? covered) => AssertEveryStatementAsync(postgres, Newest, end, ct, (perSecond, covered, 7800));

        Task LogFailedAsync(DateTime endedAt) => LogRunAsync(connection, ct, endedAt, "SUCCESS",
            string.Format(System.Globalization.CultureInfo.InvariantCulture, PerformanceMonitor.Common.PartialDatabaseFailureNote.Format, 1, 2, failed, "refused"));

        await AssertHourAsync(1 + 2, 600);
        await LogFailedAsync(Newest.AddMinutes(15));
        /* Ended at 11:51:01, so it began at 11:50. */
        await LogRunAsync(connection, ct, Newest.AddMinutes(51).AddSeconds(1), "SUCCESS");
        await AssertHourAsync(1 + 2, 600);
        await LogRunAsync(connection, ct, Newest.AddMinutes(20), "SUCCESS");
        await AssertHourAsync(0.5 + 2, 1200);
        await LogRunAsync(connection, ct, end.AddMinutes(6), "SUCCESS");
        await AssertHourAsync(7800 / 3600d, null);
        await LogFailedAsync(Newest.AddMinutes(55));
        await AssertHourAsync(0.5 + 2, 1200);
    });

    /// <summary>
    /// #13927: a run that failed as a whole, as with the server down, does not make the next one read less far back. Its row does not say whether it tried the
    /// database, so the hour that the next run read is rated whole and stays partial. A row that counts the databases it read does say it.
    /// </summary>
    [Fact]
    public Task ARunThatFailedAsAWhole_LeavesTheHourAtItsWholeRate_AndPartial() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        var stopped = Newest.AddMinutes(10);
        var end = Newest.AddHours(1);
        await SeedAsync(connection, ct, stopped, 100, Newest, 600, 1000);
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, Newest.AddMinutes(185), "SUCCESS");
        await HoleAsync(connection, ct, Db, HoleOf(stopped, end.AddHours(1)));
        await LogRunAsync(connection, ct, Newest.AddMinutes(15), "ERROR");
        await LogRunAsync(connection, ct, end.AddMinutes(6), "SUCCESS");
        await AssertEveryStatementAsync(postgres, Newest, end, ct, (600 / 3600d, 3600, 600));

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collection_log SET fanout_item_count = 1 WHERE status = 'ERROR'");
        await AssertEveryStatementAsync(postgres, Newest, end, ct, (1, 600, 600));

        /* The first good run after the failure skipped five minutes. The run after that one did not read them either. */
        await HoleAsync(connection, ct, Db, HoleOf(stopped, stopped.AddMinutes(5)));
        await LogRunAsync(connection, ct, Newest.AddMinutes(46), "SUCCESS");
        await LogRunAsync(connection, ct, Newest.AddMinutes(51), "SUCCESS");
        await AssertEveryStatementAsync(postgres, Newest, end, ct, (600 / 3600d, 3600, 600));
    });

    /// <summary>
    /// #13997: runs an hour apart, and a database idle since just after 11:00. The 12:00 run began within an hour of its last work and read the 11:00 hour, also when
    /// it ended later or waited for a connection, so the range that the 13:00 run recorded up to 12:00 leaves the hour whole. A longer gap still marks it, and so
    /// does a failed run before the 12:00 run.
    /// </summary>
    [Theory]
    [InlineData(10, 20)]
    [InlineData(10, 50)]
    [InlineData(120, 20)]
    public Task ARunThatBeganInReach_ReadTheHour_WheneverItEnded(int lastWorkSecond, int endedSecond) => WithStoreAsync(async (connection, postgres, ct) =>
    {
        var lastWork = Newest.AddSeconds(lastWorkSecond);
        var end = Newest.AddHours(1);
        await SeedAsync(connection, ct, Newest.AddMinutes(3), 105, Newest, 3600, 1000);
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, end.AddSeconds(endedSecond), "SUCCESS", durationMs: 20_000);
        await LogRunAsync(connection, ct, end.AddHours(1).AddSeconds(5), "SUCCESS", durationMs: 5_000);

        async Task AssertHourAsync(DateTime holeEnd, double perSecond, double? covered)
        {
            await HoleAsync(connection, ct, Db, HoleOf(lastWork, holeEnd));
            await AssertEveryStatementAsync(postgres, Newest, end, ct, (perSecond, covered, 3600));
        }

        await AssertHourAsync(end, 1, null);

        /* Two minutes and a second between the two runs' reads. The hour is covered to half an hour before the start the log gives, less a minute. */
        var readTo = (29 * 60) + endedSecond - 20;
        await AssertHourAsync(end.AddSeconds(121), 3600d / readTo, readTo);

        await LogRunAsync(connection, ct, Newest.AddMinutes(20), "ERROR");
        await AssertHourAsync(end, 1, 3600);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collection_log SET fanout_item_count = 1 WHERE status = 'ERROR'");
        await AssertHourAsync(end, 20, 180);
    });

    /// <summary>
    /// #13927: a database with a skipped range over 11:00 to 12:00 has no row in that hour. The total of the hour is partial over its whole length while the range is
    /// there, at an unchanged rate, and another database read alone is whole. The small range of a database that went idle marks nothing, because a run read it later.
    /// </summary>
    [Fact]
    public Task ASkippedRangeOfADatabaseWithNoRowInTheHour_MarksTheTotal_AndNoOtherDatabaseReadAlone() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        var last = Newest.AddMinutes(2);
        await SeedAsync(connection, ct, Newest.AddMinutes(5), 98, Newest.AddHours(-1), 3600, 1000);
        await SeedAsync(connection, ct, Newest.AddMinutes(61), 99, Newest, 7200, 1000, "Other");
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, Newest.AddMinutes(10), "SUCCESS");
        await LogRunAsync(connection, ct, Newest.AddMinutes(185), "SUCCESS");

        Task AssertAsync(string[]? databases, params (double? Rate, double? Covered, long Executions)[] expected) =>
            AssertEveryStatementAsync(postgres, Newest.AddHours(-1), Newest.AddHours(1), databases, ct, expected);

        await HoleAsync(connection, ct, Db, HoleOf(last, Newest.AddHours(2)));
        await AssertAsync(null, (1, null, 3600), (2, 3600, 7200));
        await AssertAsync(["Other"], (2, null, 7200));
        await AssertAsync([Db, "Other"], (1, null, 3600), (2, 3600, 7200));

        foreach (var none in new[] { HoleOf(last, last.AddMinutes(2)), null })
        {
            await HoleAsync(connection, ct, Db, none);
            await AssertAsync(null, (1, null, 3600), (2, null, 7200));
        }
    });

    /// <summary>#13927: a stamp later than now is no read, as for the collector, so it does not close the interval that the last run left open.</summary>
    [Fact]
    public Task AStampInTheFuture_DoesNotCloseAnOpenInterval() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct, Newest.AddMinutes(10), 95, Newest, 600, 1000);
        await CopyToIntervalTableAsync(connection, ct);
        await LogRunAsync(connection, ct, Newest.AddMinutes(11), "SUCCESS");
        await StampAsync(connection, ct, Db, StampOf(new DateTime(2200, 1, 1)));
        await AssertEveryStatementAsync(postgres, Newest, Newest.AddHours(1), ct, (1, 600, 600));
    });

    /// <summary>
    /// #13950: the web answer and the Viewer's chart count an hour that no run read after its end, then none once a run did, then the hours that a pause
    /// left partial, one of them without a rate. The MCP answer never carries the words.
    /// #13975: the marked points are the counted ones that have a rate.
    /// </summary>
    [Fact]
    public Task TheChartNote_CountsTheHoursThatWereReadOnlyInPart() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        var asOf = Newest.AddHours(3);
        await SeedAsync(connection, ct, Newest.AddMinutes(5), 101, Newest.AddHours(-1), 3600, 1000);
        await SeedAsync(connection, ct, Newest.AddSeconds(30), 102, Newest, 60, 1000);
        await SeedAsync(connection, ct, Newest.AddMinutes(125), 103, Newest.AddHours(1), 3600, 1000);
        await SeedAsync(connection, ct, Newest.AddMinutes(150), 104, Newest.AddHours(2), 1800, 1000);
        await LogRunAsync(connection, ct, Newest.AddMinutes(151), "SUCCESS");
        await using var viewer = new ViewerDataService(new NpgsqlConnectionStringBuilder(ConnectionString) { Database = connection.Database }.ConnectionString);

        async Task AssertNoteAsync(int counted, params DateTime[] marked)
        {
            var series = await viewer.GetQueryStoreDurationTrendAsync(ServerId, asOf.AddHours(-6), asOf, cancellationToken: ct);
            Assert.Equal(counted, series.PartialPoints);
            Assert.Equal(marked, series.Points.Where(p => p.Partial).Select(p => p.CollectionTime));
            var shown = Math.Max(counted, 1);
            Assert.Equal(counted > 0, ViewerServerTab.DescribeQueryStoreTrendCoverage(series).EndsWith(PerformanceMonitor.Common.QueryStorePartialPoints.Note(shown, marked.Length > 0), StringComparison.Ordinal));
            Assert.Equal(counted > 0, ViewerServerTab.ShortTrendCoverage(series, null).EndsWith(PerformanceMonitor.Common.QueryStorePartialPoints.ShortNote(shown, marked.Length > 0), StringComparison.Ordinal));

            var web = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, ServerName, 6, asOf.ToString("s") + "Z", DatabaseFilter.All, ct)).RootElement;
            Assert.Equal(counted, web.GetProperty("trend").EnumerateArray().Count(p => p.TryGetProperty("partial", out var partial) && partial.GetBoolean()));
            Assert.Equal(counted > 0, web.TryGetProperty("partial_note", out _));
            var mcp = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, ServerName, 6, asOf.ToString("s") + "Z", cancellationToken: ct)).RootElement;
            Assert.False(mcp.TryGetProperty("partial_note", out _));
        }

        await AssertNoteAsync(1, Newest.AddHours(2));
        await LogRunAsync(connection, ct, Newest.AddMinutes(185), "SUCCESS");
        await AssertNoteAsync(0);
        await HoleAsync(connection, ct, Db, HoleOf(Newest.AddSeconds(30), Newest.AddMinutes(90)));
        await AssertNoteAsync(2, Newest.AddHours(1));
    });

    private static string HoleOf(DateTime from, DateTime to) => PerformanceMonitor.Collectors.QueryStoreBackfillState.EncodeHole(from, to);

    /// <summary>Stores the ranges a run skipped for a database, or removes them for null.</summary>
    private static async Task HoleAsync(NpgsqlConnection connection, CancellationToken ct, string database, string? value, string prefix = QueryStoreBackfillState.HoleKeyPrefix)
    {
        var key = prefix + database;
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3",
            ServerId, QueryStoreBackfillState.StateCollectorName, key);
        if (value is not null)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5)",
                ServerId, QueryStoreBackfillState.StateCollectorName, key, value, DarlingMcpTestData.Naive(Newest));
        }
    }

    private static string StampOf(DateTime utc) => PerformanceMonitor.Collectors.QueryStoreOpenIntervalState.Format(utc);

    /// <summary>Stores a database's stamp of the last read of its running interval. Nothing for null.</summary>
    private static async Task StampAsync(NpgsqlConnection connection, CancellationToken ct, string database, string? value)
    {
        if (value is not null)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = excluded.state_value",
                ServerId, PerformanceMonitor.Collectors.QueryStoreOpenIntervalState.StateCollectorName,
                PerformanceMonitor.Collectors.QueryStoreOpenIntervalState.KeyFor(database), value, DarlingMcpTestData.Naive(Newest));
        }
    }

    private static readonly DateTime Newest = new(2026, 3, 10, 11, 0, 0);

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live open-interval trend test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, ct);
    }

    private static Task CopyToIntervalTableAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.query_store_interval_wide
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
SELECT collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, interval_start_time_utc, collection_time,
       'h', execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc
FROM query_store_stats
WHERE server_id = $1
ON CONFLICT DO NOTHING", ServerId);

    /// <summary>All five trend statements give <paramref name="expected"/>. The viewer's own two return no count. Every seed runs for 1 ms, so the milliseconds
    /// per second are the executions per second.</summary>
    private static Task AssertEveryStatementAsync(
        NpgsqlDataSource postgres, DateTime start, DateTime end, CancellationToken ct, params (double? Rate, double? Covered, long Executions)[] expected) =>
        AssertEveryStatementAsync(postgres, start, end, null, ct, expected);

    private static async Task AssertEveryStatementAsync(
        NpgsqlDataSource postgres, DateTime start, DateTime end, string[]? databases, CancellationToken ct, params (double? Rate, double? Covered, long Executions)[] expected)
    {
        var rollup = new QueryStoreTrendRouting.QueryStoreTrendRoute(UseRollup: true, RawStartUtc: start.AddHours(-1), RollupFloorUtc: null);
        foreach (var route in new[] { QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly, rollup })
        {
            var points = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, ServerId, start, end, route, DatabaseFilter.Of(databases), ct);
            Check(points.Select(p => (p.ExecutionsPerSecond, p.PartialCoveredSeconds, p.ExecutionCount)));
            CheckDuration(points.Select(p => p.Value));
        }

        await using (var hourly = postgres.CreateCommand(QueryStoreTrendHourlyRead.PointsSql([])))
        {
            ViewerDataService.AddServerWindowParameters(hourly, ServerId, start, end);
            hourly.Parameters.Add(ViewerDataService.DatabaseFilterParameter(databases));
            hourly.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = [] });
            hourly.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = Enumerable.Range(0, 5).Select(h => start.AddHours(h)).ToArray() });
            var points = new List<(double?, double?, long?)>();
            var durations = new List<double?>();
            await using var reader = await hourly.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                points.Add((reader.IsDBNull(2) ? null : reader.GetDouble(2), reader.IsDBNull(4) ? null : reader.GetDouble(4), reader.GetInt64(3)));
                durations.Add(reader.IsDBNull(1) ? null : reader.GetDouble(1));
            }

            Check(points);
            CheckDuration(durations);
        }

        foreach (var table in new[] { false, true })
        {
            await using var command = postgres.CreateCommand(table ? ViewerDataService.QueryStoreDurationTrendTableSql : ViewerDataService.QueryStoreDurationTrendSql);
            ViewerDataService.AddServerWindowParameters(command, ServerId, start, end);
            if (table)
            {
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end });
            }

            command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(databases));
            var rates = new List<double?>();
            var durations = new List<double?>();
            var covered = new List<double?>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rates.Add(reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)));
                durations.Add(reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1)));
                var ordinal = reader.GetOrdinal("covered_seconds");
                covered.Add(reader.IsDBNull(ordinal) ? null : Convert.ToDouble(reader.GetValue(ordinal)));
                Assert.True(reader.GetDateTime(reader.GetOrdinal("interval_end")) > reader.GetDateTime(0));
            }

            Assert.Equal(expected.Select(e => Rounded(e.Rate)), rates.Select(Rounded));
            Assert.Equal(expected.Select(e => e.Covered), covered);
            CheckDuration(durations);
        }

        void CheckDuration(IEnumerable<double?> durations) => Assert.Equal(expected.Select(e => Rounded(e.Rate)), durations.Select(Rounded));

        void Check(IEnumerable<(double? Rate, double? Covered, long? Executions)> points) =>
            Assert.Equal(expected.Select(e => (Rounded(e.Rate), e.Covered, (long?)e.Executions)), points.Select(p => (Rounded(p.Rate), p.Covered, p.Executions)));

        static double? Rounded(double? rate) => rate is { } value ? Math.Round(value, 6) : null;
    }

    private static Task LogRunAsync(NpgsqlConnection connection, CancellationToken ct, DateTime endedAt, string status, string? note = null, int durationMs = 1000) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'query_store', $4, $5, $6, 0, $7)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(endedAt), durationMs, status, (object?)note ?? DBNull.Value);

    private static async Task<JsonElement> ReadToolAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, ServerName, hours_back: 6, cancellationToken: ct)).RootElement;

    private static Task<List<DarlingTrendReader.QueryDurationTrendPoint>> ReadRollupAsync(
        NpgsqlDataSource postgres, QueryStoreTrendRouting.QueryStoreTrendRoute route, CancellationToken ct) =>
        DarlingTrendReader.GetQueryStoreDurationTrendAsync(
            postgres, ServerId, DateTime.UtcNow.AddHours(-6), DateTime.UtcNow, route, DatabaseFilter.All, ct);

    /// <summary>The viewer's raw statement's executions per second for each point, null where the point is unrated.</summary>
    private static async Task<List<double?>> ReadViewerRawAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var items = new List<double?>();
        await using var command = postgres.CreateCommand(ViewerDataService.QueryStoreDurationTrendSql);
        ViewerDataService.AddServerWindowParameters(command, ServerId, DateTime.UtcNow.AddHours(-6), DateTime.UtcNow);
        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)));
        }

        return items;
    }

    private static void AssertPartialPoint(JsonElement answer)
    {
        var trend = answer.GetProperty("trend");
        Assert.Equal(3, trend.GetArrayLength());
        Assert.Equal(0, answer.GetProperty("unrated_points").GetInt32());

        /* The closed points are rated over their own stored hour and carry no partial marker. */
        Assert.Equal(4_412_812d / 3600d, trend[0].GetProperty("executions_per_second").GetDouble(), 6);
        Assert.Equal(4_955_449d / 3600d, trend[1].GetProperty("executions_per_second").GetDouble(), 6);
        Assert.False(trend[0].TryGetProperty("partial", out _));
        Assert.False(trend[1].TryGetProperty("partial", out _));

        /* #11187: every point, the open one included, carries its interval's stored end (each was seeded an hour long). */
        foreach (var point in trend.EnumerateArray())
        {
            var start = DateTime.Parse(point.GetProperty("time").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
            Assert.Equal(start.AddHours(1).ToString("o"), point.GetProperty("interval_end").GetString());
        }

        var open = trend[2];
        Assert.Equal(OpenExecutions, open.GetProperty("execution_count").GetInt64());
        Assert.Equal(OpenExecutions / 1410d, open.GetProperty("executions_per_second").GetDouble(), 6);
        Assert.True(open.GetProperty("partial").GetBoolean());
        Assert.Equal(1410, open.GetProperty("covered_seconds").GetDouble(), 6);
    }

    private static async Task AssertRollupRouteAsync(
        NpgsqlDataSource postgres, QueryStoreTrendRouting.QueryStoreTrendRoute route, CancellationToken ct)
    {
        var points = await ReadRollupAsync(postgres, route, ct);
        Assert.Equal(3, points.Count);
        Assert.Equal(4_412_812d / 3600d, points[0].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(4_955_449d / 3600d, points[1].ExecutionsPerSecond!.Value, 6);
        Assert.Null(points[0].PartialCoveredSeconds);
        Assert.Null(points[1].PartialCoveredSeconds);
        /* #11187: the raw points of the rollup route carry the stored end too. */
        Assert.True(points.All(p => p.IntervalEnd == p.CollectionTime.AddHours(1)));
        Assert.Equal(OpenExecutions / 1410d, points[2].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(1410, points[2].PartialCoveredSeconds!.Value, 6);
        Assert.True(points.All(p => p.HasRate));
    }

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, long intervalId,
        DateTime intervalStart, long executions, long avgDurationUs, string database = Db, int hours = 1, long queryId = 7L) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTime), ServerId, ServerName,
            database, queryId, 9L, "Regular", executions, avgDurationUs, intervalId,
            DarlingMcpTestData.Naive(intervalStart), DarlingMcpTestData.Naive(intervalStart.AddHours(hours)));
}
